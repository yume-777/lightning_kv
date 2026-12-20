#include"lightning/kv_store.hpp"
#include <utility>

namespace lightning {


    KvStore::KvStore(std::size_t cap): cap_(cap){}
    // 写入或覆盖键值对（可选毫秒级 TTL）：
    // 已有键直接更新值、递增版本号并刷新至 LRU 表头；新键满容量时先清理到期键，仍满则淘汰 LRU 表尾
    void KvStore::set(std::string key,std::string val,std::optional<uint64_t> ttl_ms)
    {
        if(cap_ == 0)return;
        auto it = table_.find(key);
        if(it != table_.end())
        {
            it->second.value = std::move(val);
            it->second.version = ++next_version_;
            auto now = Clock::now();
            if(ttl_ms.has_value())
            {
                it->second.expire_at = std::chrono::milliseconds(ttl_ms.value())+now;
                min_heap.push(ExpireItem{it->second.expire_at.value(),key,it->second.version});
            }
            else 
            {
                it->second.expire_at = std::nullopt;
            }
            lru_list_.splice(lru_list_.begin(),lru_list_,it->second.lru_it);
            return;
        }
        if(cap_==table_.size())purge_expired();
        if(cap_==table_.size())
        {
            const std::string& oldest_key = lru_list_.back();
            table_.erase(oldest_key);
            lru_list_.pop_back();
        }
        lru_list_.push_front(key);
        std::optional<TimePoint> temp_expire_at;
        std::uint64_t now_version = ++next_version_;
        if(ttl_ms==std::nullopt)temp_expire_at = std::nullopt;
        else 
        {
            temp_expire_at = std::chrono::milliseconds(ttl_ms.value())+Clock::now();
            min_heap.push(ExpireItem{temp_expire_at.value(),key,now_version});
        }
        table_.emplace(std::move(key),Entry{lru_list_.begin(),std::move(val),temp_expire_at,now_version});
    }
    // 查询键值：已过期则惰性删除并返回 nullopt，命中时将节点移至 LRU 表头
    std::optional<std::string> KvStore::get(const std::string& key)
    {
        auto it = table_.find(key);
        if(it==table_.end())return std::nullopt;
        if(is_expired(it->second,Clock::now()))
        {
            lru_list_.erase(it->second.lru_it);
            table_.erase(it);
            return std::nullopt;
        }
        lru_list_.splice(lru_list_.begin(),lru_list_,it->second.lru_it);
        return it->second.value;
    }
    // 删除指定键并返回旧值（不存在或已过期时返回 nullopt）
    std::optional<std::string> KvStore::del(const std::string& key)
    {
        auto it = table_.find(key);
        if(it==table_.end())return std::nullopt;
        if(is_expired(it->second,Clock::now()))
        {
            lru_list_.erase(it->second.lru_it);
            table_.erase(it);
            return std::nullopt;
        }
        std::optional<std::string> temp = std::move(it->second.value);
        lru_list_.erase(it->second.lru_it);
        table_.erase(it);
        return temp;
    }
    std::size_t KvStore::size() const{return table_.size();}

    // 为已存在且未过期的键更新毫秒级 TTL 并递增版本号入堆
    bool KvStore::expire(const std::string &key, uint64_t ttl_ms)
    {
        auto it = table_.find(key);
        if(it==table_.end())return false;
        auto now = Clock::now();
        if(is_expired(it->second,now))
        {
            lru_list_.erase(it->second.lru_it);
            table_.erase(it);
            return false;
        }
        it->second.version = ++next_version_;
        it->second.expire_at = std::chrono::milliseconds(ttl_ms)+now;
        min_heap.push(ExpireItem{it->second.expire_at.value(),key,it->second.version});
        return true;
    }

    // 主动清理小根堆中已到期节点：仅删除版本号与当前表项一致的键，自动跳过被覆盖或已删除的旧记录
    std::size_t KvStore::purge_expired()
    {
        size_t count = 0;
        auto now = Clock::now();
        while(!min_heap.empty()&&min_heap.top().expire_at <= now)
        {
            auto cur = min_heap.top();
            min_heap.pop();
            auto it = table_.find(cur.key);
            if(it!=table_.end())
            {
                if(cur.version==it->second.version)
                {
                    ++count;
                    lru_list_.erase(it->second.lru_it);
                    table_.erase(it);
                }
            }
        }
        return count;
    }

    // 判断表项在给定时刻 now 是否已过期
    bool KvStore::is_expired(const Entry &e, TimePoint now) const
    {
        if(e.expire_at==std::nullopt)return false;
        return e.expire_at <= now;
    }

} // namespace lightning