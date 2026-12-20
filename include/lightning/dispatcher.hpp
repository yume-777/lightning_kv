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
    // 构造命令分发器：kv_capacity 为总 KV 容量上限，wal 为可选外部日志指针（nullptr 关闭），num_shards 为并发分片数
    explicit CommandDispatcher(std::size_t kv_capacity = 100000, Wal* wal = nullptr,std::size_t num_shards = 64);

    // 执行一条已解析好的命令并将 RESP2 响应追加到 out 中
    // args 格式：args[0] 为命令名（大小写不敏感），args[1..] 为参数，例如 {"SET", "k", "v", "PX", "1000"}
    void dispatch(const std::vector<std::string_view>& args, Buffer& out);

    // 启动时从 WAL 回放恢复内存数据（若 wal_ == nullptr 返回 {true, 0, 0}）
    ReplayResult recover_from_wal();

    // 定期主动清理过期 KV，返回本次清理的键数量
    std::size_t purge_expired();

private:
    // 将写命令编成 RESP2 数组追加到 WAL（wal_ == nullptr 或回放期间直接返回 true）
    // args 格式：完整写命令参数数组，例如 {"SET", key, val, "PXAT", abs_ms} 或 {"DEL", key}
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
