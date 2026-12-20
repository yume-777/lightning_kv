#pragma once

#include "lightning/buffer.hpp"
#include "lightning/kv_store.hpp"
#include "lightning/wal.hpp"
#include "lightning/zset.hpp"
#include "lightning/sharded_store.hpp"

#include <cstddef>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>
#include <mutex>

namespace lightning {

class CommandDispatcher {
public:
    explicit CommandDispatcher(std::size_t kv_capacity = 100000, Wal* wal = nullptr,std::size_t num_shards = 64);

    // 执行一条已由 RESP 解析好的命令，将标准 RESP2 响应追加到 out 中
    void dispatch(const std::vector<std::string_view>& args, Buffer& out);

    // 启动时从 WAL 回放恢复内存数据（若 wal_ == nullptr 返回 {true, 0, 0}）
    ReplayResult recover_from_wal();

    // 定期主动清理过期 KV，返回本次清理的键数量
    std::size_t purge_expired();

private:
    // 将写命令编成 RESP2 追加到 WAL（wal_ == nullptr 或回放期间直接返回 true）
    bool log_wal(const std::vector<std::string_view>& args);

    void handle_ping(const std::vector<std::string_view>& args, Buffer& out);
    void handle_set(const std::vector<std::string_view>& args, Buffer& out);
    void handle_get(const std::vector<std::string_view>& args, Buffer& out);
    void handle_del(const std::vector<std::string_view>& args, Buffer& out);
    void handle_expire(const std::vector<std::string_view>& args, Buffer& out, bool is_ms);
    void handle_pexpireat(const std::vector<std::string_view>& args, Buffer& out);

    void handle_zadd(const std::vector<std::string_view>& args, Buffer& out);
    void handle_zrem(const std::vector<std::string_view>& args, Buffer& out);
    void handle_zscore(const std::vector<std::string_view>& args, Buffer& out);
    void handle_zrank(const std::vector<std::string_view>& args, Buffer& out);
    void handle_zrange(const std::vector<std::string_view>& args, Buffer& out);

    ShardedStore store_;
    Wal* wal_ = nullptr;    // 非拥有借用指针，由外部（如 ReactorServer）管理生命周期
    std::mutex wal_mtx_;
    bool replaying_ = false; // 回放期间置 true，防止把老日志重复写回 WAL
};

} // namespace lightning
