#pragma once

#include "lightning/kv_store.hpp"
#include "lightning/zset.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace lightning {

class ShardedStore {
public:
    // 在 key 对应 KvShard 的独占锁内执行回调 f，并将返回值原样透传
    // 用法：f 的签名为 R(KvStore& kv)；回调内直接操作 kv，切勿反调 ShardedStore 公开方法以防自死锁
    template <typename F>
    auto with_kv_shard(std::string_view key,F&& f)
    {
        auto idx = shard_index(key);
        std::lock_guard<std::mutex>lock(kv_shards_[idx]->mtx);
        return std::forward<F>(f)(kv_shards_[idx]->store);
    }

    // 在排行榜 key 对应 ZSetShard 的独占写锁内执行回调 f，并将返回值原样透传
    // 用法：f 的签名为 R(std::unordered_map<std::string, ZSet>& zsets)；回调内直接操作 zsets
    template <typename F>
    auto with_zset_shard_write(std::string_view key,F&& f)
    {
        auto idx = shard_index(key);
        std::lock_guard<std::shared_mutex>ck(zset_shards_[idx]->mtx);
        return std::forward<F>(f)(zset_shards_[idx]->zsets);
    }
    // 构造可配置分片数的线程安全存储引擎（num_shards 默认 64、最小为 1；total_kv_capacity 均分给各 KvShard）
    explicit ShardedStore(std::size_t total_kv_capacity = 100000, std::size_t num_shards = 64);
    ~ShardedStore() = default;

    ShardedStore(const ShardedStore&) = delete;
    ShardedStore& operator=(const ShardedStore&) = delete;

    // ---------- 线程安全 KV 接口（按 key 路由至对应 KvShard，独占锁保护） ----------

    // 写入或覆盖键值（ttl_ms 为相对毫秒过期时间，std::nullopt 表示永久有效）
    void kv_set(std::string key, std::string val, std::optional<std::uint64_t> ttl_ms = std::nullopt);
    // 查询键值并刷新 LRU（不存在或已过期返回 std::nullopt）
    std::optional<std::string> kv_get(const std::string& key);
    // 删除指定键并返回旧值（不存在或已过期返回 std::nullopt）
    std::optional<std::string> kv_del(const std::string& key);
    // 为已存在键设置相对毫秒 TTL（成功返回 true，键不存在或已过期返回 false）
    bool kv_expire(const std::string& key, std::uint64_t ttl_ms);

    // 逐片独立加锁清理所有 KvShard 中的过期键，返回总清理条数
    std::size_t purge_expired();

    // 返回所有 KvShard 当前键数量之和（逐片独立加锁）
    std::size_t kv_size() const;

    // ---------- 线程安全 ZSet 接口（按排行榜名 key 路由至对应 ZSetShard） ----------

    // 独占写锁：新增成员返回 true，更新已有成员分数返回 false
    bool zset_add(const std::string& key, std::string member, double score);

    // 独占写锁：存在并删除返回 true，否则返回 false；排行榜删空后自动从分片 map 中回收
    bool zset_remove(const std::string& key, const std::string& member);

    // 共享读锁（允许多个线程同时并发查同一张排行榜）：
    std::optional<double> zset_score(const std::string& key, const std::string& member) const;
    std::optional<std::size_t> zset_rank(const std::string& key, const std::string& member) const;

    // 共享读锁：按 0-based 闭区间 [start, stop] 返回 (member, score)；
    // 支持 Redis 负数下标约定（如 -1 表示末尾元素），不存在、空榜或非法区间返回空 vector
    std::vector<std::pair<std::string, double>> zset_range(
        const std::string& key, std::int64_t start, std::int64_t stop) const;

    std::size_t num_shards() const noexcept { return num_shards_; }

private:
    struct alignas(64) KvShard {
        mutable std::mutex mtx;
        KvStore store;

        explicit KvShard(std::size_t cap) : store(cap) {}
    };

    struct alignas(64) ZSetShard {
        mutable std::shared_mutex mtx;
        std::unordered_map<std::string, ZSet> zsets;
    };

    // 将任意 key 映射到 [0, num_shards_) 范围内的稳定分片下标
    std::size_t shard_index(std::string_view key) const noexcept;

    std::size_t num_shards_;
    std::vector<std::unique_ptr<KvShard>> kv_shards_;
    std::vector<std::unique_ptr<ZSetShard>> zset_shards_;
};

} // namespace lightning
