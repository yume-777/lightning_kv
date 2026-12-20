#include "lightning/sharded_store.hpp"

#include <functional>
#include <utility>

namespace lightning {

// 初始化 num_shards_ 个独立对齐的 KvShard 与 ZSetShard，并将总 KV 容量向上取整均分至各分片
ShardedStore::ShardedStore(std::size_t total_kv_capacity, std::size_t num_shards)
    : num_shards_(num_shards == 0 ? 1 : num_shards) {
    std::size_t store = 0;
    if(total_kv_capacity != 0)
    {
        store = (total_kv_capacity-1)/num_shards_+1;
    }
    kv_shards_.reserve(num_shards_);
    zset_shards_.reserve(num_shards_);
    for(std::size_t i=0;i<num_shards_;i++)
    {
        kv_shards_.push_back(std::make_unique<KvShard>(store));
        zset_shards_.push_back(std::make_unique<ZSetShard>());
    }
}

// 计算 key 对应的分片下标（落在 [0, num_shards_) 内）
std::size_t ShardedStore::shard_index(std::string_view key) const noexcept {
    return std::hash<std::string_view>{}(key) % num_shards_;
}

// 对目标 KvShard 加独占锁，写入或覆盖键值对
void ShardedStore::kv_set(std::string key, std::string val, std::optional<std::uint64_t> ttl_ms) {
    std::size_t idx = shard_index(key);
    std::lock_guard<std::mutex> kv_lk(kv_shards_[idx]->mtx);
    kv_shards_[idx]->store.set(std::move(key),std::move(val),ttl_ms);
}

// 对目标 KvShard 加独占锁查询键值（查询会刷新 LRU 链表）
std::optional<std::string> ShardedStore::kv_get(const std::string& key) {
    std::size_t idx = shard_index(key);
    std::lock_guard<std::mutex> kv_lk(kv_shards_[idx]->mtx);
    return kv_shards_[idx]->store.get(key);
}

// 对目标 KvShard 加独占锁删除键并返回旧值
std::optional<std::string> ShardedStore::kv_del(const std::string& key) {
    std::size_t idx = shard_index(key);
    std::lock_guard<std::mutex> kv_lk(kv_shards_[idx]->mtx);
    return kv_shards_[idx]->store.del(key);
}

// 对目标 KvShard 加独占锁，为已存在键设置毫秒级 TTL
bool ShardedStore::kv_expire(const std::string& key, std::uint64_t ttl_ms) {
    std::size_t idx = shard_index(key);
    std::lock_guard<std::mutex> kv_lk(kv_shards_[idx]->mtx);
    return kv_shards_[idx]->store.expire(key,ttl_ms);
}

// 逐片独立加锁清理各 KvShard 中的过期键，累加并返回总清理数
std::size_t ShardedStore::purge_expired() {
    std::size_t count = 0;
    for(std::size_t i=0;i<num_shards_;i++)
    {
        std::lock_guard<std::mutex> kv_lk(kv_shards_[i]->mtx);
        count += kv_shards_[i]->store.purge_expired();
    }
    return count;
}

// 逐片独立加锁统计全部 KvShard 的当前键总数
std::size_t ShardedStore::kv_size() const {
    std::size_t count = 0;
    for(std::size_t i=0;i<num_shards_;i++)
    {
        std::lock_guard<std::mutex> kv_lk(kv_shards_[i]->mtx);
        count += kv_shards_[i]->store.size();
    }
    return count;
}

// 对目标 ZSetShard 加独占写锁，按需创建排行榜并新增或更新成员分数
bool ShardedStore::zset_add(const std::string& key, std::string member, double score) {
    std::size_t idx = shard_index(key);
    std::unique_lock<std::shared_mutex> zset_lk(zset_shards_[idx]->mtx);
    return zset_shards_[idx]->zsets[key].add(std::move(member),score);
}

// 对目标 ZSetShard 加独占写锁删除成员；排行榜删空后自动回收空表
bool ShardedStore::zset_remove(const std::string& key, const std::string& member) {
    std::size_t idx = shard_index(key);
    std::unique_lock<std::shared_mutex> zset_lk(zset_shards_[idx]->mtx);
    auto it = zset_shards_[idx]->zsets.find(key);
    if(it == zset_shards_[idx]->zsets.end())return false;
    bool result = it->second.remove(member);
    if(result && it->second.size() == 0)
    {
        zset_shards_[idx]->zsets.erase(key);
    }
    return result;
}

// 对目标 ZSetShard 加共享读锁查询成员分数
std::optional<double> ShardedStore::zset_score(const std::string& key, const std::string& member) const {
    std::size_t idx = shard_index(key);
    const ZSetShard& shard = *zset_shards_[idx];
    std::shared_lock<std::shared_mutex> zset_lk(shard.mtx);
    auto it = shard.zsets.find(key);
    if(it == shard.zsets.end())return std::nullopt;
    return it->second.score(member);
}

// 对目标 ZSetShard 加共享读锁查询成员 0-based 排名
std::optional<std::size_t> ShardedStore::zset_rank(const std::string& key, const std::string& member) const {
    std::size_t idx = shard_index(key);
    const ZSetShard& shard = *zset_shards_[idx];
    std::shared_lock<std::shared_mutex> zset_lk(shard.mtx);
    auto it = shard.zsets.find(key);
    if(it == shard.zsets.end())return std::nullopt;
    return it->second.rank(member);
}

// 对目标 ZSetShard 加共享读锁按闭区间 [start, stop] 查询成员与分数；
// 先按 Redis 约定将负数下标换算并夹紧为合法非负区间，再调用跳表范围遍历
std::vector<std::pair<std::string, double>> ShardedStore::zset_range(
    const std::string& key, std::int64_t start, std::int64_t stop) const {
    std::size_t idx = shard_index(key);
    const ZSetShard& shard = *zset_shards_[idx];
    std::shared_lock<std::shared_mutex> zset_lk(shard.mtx);
    auto it = shard.zsets.find(key);
    if(it == shard.zsets.end())return std::vector<std::pair<std::string, double>>{};
    std::int64_t n = static_cast<std::int64_t>(it->second.size());
    if(n == 0)return std::vector<std::pair<std::string, double>>{};
    if(start<0)
    {
        start += n;
        if(start<0)start = 0;
    }
    if(stop<0)stop += n;
    if(stop<0||stop<start||start>=n)
    {
        return std::vector<std::pair<std::string, double>>{};
    }
    return it->second.range(static_cast<std::size_t>(start),static_cast<std::size_t>(stop));
}

} // namespace lightning
