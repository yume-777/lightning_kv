#pragma once

#include <cstddef>
#include <list>
#include <optional>
#include <string>
#include <unordered_map>
#include <chrono>
#include <cstdint>
#include <functional>
#include <queue>
#include <vector>

namespace lightning {

// 内存键值存储引擎：结合双向链表与哈希表实现 O(1) LRU，配合版本化小根堆支持惰性/主动 TTL 过期
class KvStore {
public:
    // 构造容量上限为 cap 的 KV 存储（cap == 0 时不缓存任何键）
    explicit KvStore(std::size_t cap);

    // 写入或覆盖键值对（ttl_ms 为相对毫秒过期时间，std::nullopt 表示永久不过期）；满容量时按 LRU 淘汰最久未访问键
    void set(std::string key,std::string val,std::optional<uint64_t> ttl_ms = std::nullopt);
    // 查询键值并刷新 LRU 热度；不存在或已过期（惰性删除）时返回 nullopt
    std::optional<std::string> get(const std::string& key);
    // 删除指定键并返回旧值（不存在或已过期时返回 nullopt）
    std::optional<std::string> del(const std::string& key);
    // 返回当前存储的键数量
    std::size_t size() const;
    // 为已存在且未过期的键设置毫秒级过期时间，成功返回 true
    bool expire(const std::string& key, uint64_t ttl_ms);
    // 主动清理到期堆顶节点（通过版本号跳过已覆盖或已删除的旧记录），返回清理条数
    std::size_t purge_expired();
private:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;
    struct Entry
    {
        std::list<std::string>::iterator lru_it;
        std::string value;
        std::optional<TimePoint> expire_at;
        uint64_t version;
    };
    bool is_expired(const Entry& e, TimePoint now) const;
    struct ExpireItem
    {
        TimePoint expire_at;
        std::string key;
        uint64_t version;   
        bool operator>(const ExpireItem& other) const
        {
            return expire_at > other.expire_at;
        }
    };
    std::size_t cap_;
    std::list<std::string> lru_list_;
    std::unordered_map<std::string, Entry> table_;
    uint64_t next_version_ = 0;
    std::priority_queue<ExpireItem,std::vector<ExpireItem>,std::greater<ExpireItem>>min_heap;
};

} // namespace lightning