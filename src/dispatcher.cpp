#include "lightning/dispatcher.hpp"
#include "lightning/resp.hpp"

#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <sstream>
#include <string>
#include <mutex>

namespace lightning {

namespace {

// 将 ASCII 字符串转换为大写，用于命令名与选项的大小写不敏感匹配
std::string to_upper(std::string_view sv) {
    std::string s;
    s.reserve(sv.size());
    for(auto c:sv)
    {
        if(c>='a'&&c<='z')s.push_back(static_cast<char>(c-'a'+'A'));
        else s.push_back(c);
    }
    return s;
}

// 严格将整个字符串视图解析为 64 位有符号整数（用于 ZRANGE 下标，允许负数）
bool parse_int64(std::string_view sv, std::int64_t& out) {
    if(sv.empty())return false;
    std::int64_t val = 0;
    auto [ptr,er] = std::from_chars(sv.data(),sv.data()+sv.size(),val);
    if(er != std::errc{} || ptr != sv.data()+sv.size())return false;
    out = val;
    return true;
}

// 严格将整个字符串视图解析为正 64 位无符号整数（用于 TTL 毫秒/秒与绝对时间戳）
bool parse_pos_u64(std::string_view sv, std::uint64_t& out) {
    if(sv.empty())return false;
    std::uint64_t val = 0;
    auto [ptr,er] = std::from_chars(sv.data(),sv.data()+sv.size(),val);
    if(er != std::errc{} || ptr != sv.data()+sv.size() || val == 0)return false;
    out = val;
    return true;
}

// 严格将整个字符串视图解析为有限浮点数（拒绝 NaN 与 Inf，保证跳表排序有效）
bool parse_double(std::string_view sv, double& out) {
    if(sv.empty())return false;
    double val = 0;
    auto [ptr,er] = std::from_chars(sv.data(),sv.data()+sv.size(),val);
    if(er != std::errc{} || ptr != sv.data()+sv.size() || std::isfinite(val) == false)return false;
    out = val;
    return true;
}

// 将浮点数格式化为紧凑字符串（如 100.0 -> "100"，12.5 -> "12.5"）
std::string format_double(double val) {
    if(val == 0.0)return "0";
    std::ostringstream oss;
    oss << val;
    return oss.str();
}

// 获取当前系统 Unix 毫秒时间戳，用于将相对 TTL 换算为绝对到期时间写入 WAL
std::uint64_t now_unix_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

} // namespace

// 构造命令分发器，初始化分片存储引擎并绑定可选 WAL 借用指针
CommandDispatcher::CommandDispatcher(std::size_t kv_capacity, Wal* wal,std::size_t num_shards)
    :store_(kv_capacity,num_shards),wal_(wal) {
    }

// 启动时从 WAL 逐条回放历史写命令以恢复内存状态：
// 回放期间置 replaying_ = true 避免重复写回日志，每条完整记录经 RESP2 解析后重放至 dispatch()
ReplayResult CommandDispatcher::recover_from_wal() {
    if(wal_ == nullptr)return ReplayResult{true, 0, 0};
    replaying_ = true;
    auto res = wal_->replay([&](std::string_view rec)
    {
        auto parsed = parse_command(rec);
        if (parsed.status == ParseStatus::kOk && !parsed.args.empty()) {
            Buffer dummy_out;
            dispatch(parsed.args, dummy_out);
        }
    }); 
    replaying_ = false;
    return res;
}

// 将写命令编码为标准 RESP2 数组，加锁串行追加写入 WAL（未启用 WAL 或回放期间直接跳过）
bool CommandDispatcher::log_wal(const std::vector<std::string_view>& args) {
    if(wal_ == nullptr || replaying_)return true;
    Buffer buf;
    encode_array_header(buf,args.size());
    for(auto str:args)
    {
        encode_bulk_string(buf,str);
    }
    std::lock_guard<std::mutex> lk(wal_mtx_);
    return wal_->append(buf.readable_view());
}

// 触发全部分片清理已过期 KV，返回本次清理条数
std::size_t CommandDispatcher::purge_expired() {
    return store_.purge_expired();
}

// 命令总入口：按大写命令名路由至对应的 KV / ZSet 处理函数，未知命令返回 RESP2 错误
void CommandDispatcher::dispatch(const std::vector<std::string_view>& args, Buffer& out) {
    if(args.empty())return;
    std::string cmd = to_upper(args[0]);
    if(cmd == "PING")
    {
        handle_ping(args,out);
    }
    else if(cmd == "SET")
    {
        handle_set(args,out);
    }
    else if(cmd == "GET")
    {
        handle_get(args,out);
    }
    else if(cmd == "DEL")
    {
        handle_del(args,out);
    }
    else if(cmd == "EXPIRE")
    {
        handle_expire(args,out,false);
    }
    else if(cmd == "PEXPIRE")
    {
        handle_expire(args,out,true);
    }
    else if(cmd == "PEXPIREAT")
    {
        handle_pexpireat(args,out);
    }
    else if(cmd == "ZADD")
    {
        handle_zadd(args,out);
    }
    else if(cmd == "ZREM")
    {
        handle_zrem(args,out);
    }
    else if(cmd == "ZSCORE")
    {
        handle_zscore(args,out);
    }
    else if(cmd == "ZRANK")
    {
        handle_zrank(args,out);
    }
    else if(cmd == "ZRANGE")
    {
        handle_zrange(args,out);
    }
    else
    {
        encode_error(out, "ERR unknown command");
    }
}

// 处理 PING [msg]：无参数回复 +PONG，带参数原样回显
void CommandDispatcher::handle_ping(const std::vector<std::string_view>& args, Buffer& out) {
    if(args.size() == 1)
    {
        encode_simple_string(out, "PONG");
    }
    else if(args.size() == 2)
    {
        encode_bulk_string(out, args[1]);
    }
    else
    {
        encode_error(out, "ERR wrong number of arguments for 'PING'");
    }
}

// 处理 SET key val [PX ms | PXAT abs_ms]：
// 写操作严格先落 WAL 再更新内存；相对 PX 统一换算为绝对时间戳 PXAT 落盘，
// 若 PXAT 已到期则直接删除键以防崩溃回放时旧值复活
void CommandDispatcher::handle_set(const std::vector<std::string_view>& args, Buffer& out) {
    if(args.size()!=3 && args.size()!=5)
    {
        encode_error(out, "ERR wrong number of arguments for 'SET'");
        return;
    }
    std::optional<std::uint64_t> ttl = std::nullopt;
    auto now_time = now_unix_ms();
    if(args.size()==5)
    {
        if(to_upper(args[3])!="PX" && to_upper(args[3])!="PXAT")
        {
            encode_error(out, "ERR syntax error");
            return;
        }
        if(to_upper(args[3])=="PXAT")
        {
            std::uint64_t abs_ms = 0;
            if(!parse_pos_u64(args[4],abs_ms))
            {
                encode_error(out, "ERR invalid expire time");
                return;
            }
            std::string abs_str = std::to_string(abs_ms);
            if(abs_ms <= now_time)
            {
                if(!log_wal({"SET", args[1], args[2], "PXAT", abs_str}))
                {
                    encode_error(out, "ERR WAL write failed");
                    return;
                }
                store_.kv_del(std::string(args[1]));
                encode_simple_string(out, "OK");
                return;
            }
            else
            {
                ttl = abs_ms - now_time;
                if(!log_wal({"SET", args[1], args[2], "PXAT", abs_str}))
                {
                    encode_error(out, "ERR WAL write failed");
                    return;
                }
            }
        }
        else
        {
            std::uint64_t ttl_ms = 0;
            if(!parse_pos_u64(args[4],ttl_ms))
            {
                encode_error(out, "ERR invalid expire time");
                return;
            }
            ttl = ttl_ms;
            
            std::uint64_t abs_ms = 0;
            abs_ms = now_time + ttl_ms;
            std::string abs_str = std::to_string(abs_ms);
            if(!log_wal({"SET", args[1], args[2], "PXAT", abs_str}))
            {
                encode_error(out, "ERR WAL write failed");
                return;
            }
        }
    }
    else
    {
        if(!log_wal(args))
        {
            encode_error(out, "ERR WAL write failed");
            return;
        }
    }
    
    store_.kv_set(std::string(args[1]),std::string(args[2]),ttl);
    encode_simple_string(out, "OK");
}

// 处理 GET key：命中返回批量字符串，不存在或已过期返回 Null
void CommandDispatcher::handle_get(const std::vector<std::string_view>& args, Buffer& out) {
    if(args.size()!=2)
    {
        encode_error(out, "ERR wrong number of arguments for 'GET'");
        return;
    }
    auto val = store_.kv_get(std::string(args[1]));
    if(val == std::nullopt)
    {
        encode_null(out);
    }
    else
    {
        encode_bulk_string(out, *val);
    }
}

// 处理 DEL key [key2 ...]：先写 WAL 再逐键删除，返回实际删除成功的键个数
void CommandDispatcher::handle_del(const std::vector<std::string_view>& args, Buffer& out) {
    if(args.size()<2)
    {
        encode_error(out, "ERR wrong number of arguments for 'DEL'");
        return;
    }
    if(!log_wal(args))
    {
        encode_error(out, "ERR WAL write failed");
        return;
    }
    std::int64_t removed = 0;
    for(std::size_t i=1;i<args.size();i++)
    {
        auto val = store_.kv_del(std::string(args[i]));
        if(val != std::nullopt)removed++;
    }
    encode_integer(out, removed);
}

// 处理 EXPIRE（秒）与 PEXPIRE（毫秒）：换算为绝对时间戳 PEXPIREAT 写入 WAL 后再更新内存 TTL
void CommandDispatcher::handle_expire(const std::vector<std::string_view>& args, Buffer& out, bool is_ms) {
    if(args.size()!=3)
    {
        encode_error(out, "ERR wrong number of arguments for 'EXPIRE'");
        return;
    }
    std::uint64_t ttl = 0;
    if(!parse_pos_u64(args[2],ttl))
    {
        encode_error(out, "ERR invalid expire time");
        return;
    }
    if(!is_ms)ttl *= 1000;
    std::uint64_t abs_ms = now_unix_ms() + ttl;
    std::string abs_str = std::to_string(abs_ms);
    if(!log_wal({"PEXPIREAT",args[1],abs_str}))
    {
        encode_error(out, "ERR WAL write failed");
        return;
    }
    bool ok = store_.kv_expire(std::string(args[1]),ttl);
    encode_integer(out,ok?1:0);
}

// 处理 PEXPIREAT key abs_ms：先记 WAL；若绝对时间已到期则主动删键防止旧永久值复活，否则设置剩余 TTL
void CommandDispatcher::handle_pexpireat(const std::vector<std::string_view>& args, Buffer& out) {
    if(args.size()!=3)
    {
        encode_error(out, "ERR wrong number of arguments for 'PEXPIREAT'");
        return;
    }
    std::uint64_t abs_ms = 0;
    if(!parse_pos_u64(args[2],abs_ms))
    {
        encode_error(out, "ERR invalid expire time");
        return;
    }
    std::uint64_t now_time = now_unix_ms();
    if(!log_wal(args))
    {
        encode_error(out, "ERR WAL write failed");
        return;
    }
    bool ok = false;
    if(abs_ms <= now_time)
    {
        ok = store_.kv_del(std::string(args[1])) != std::nullopt ? true : false;
    }
    else
    {
        ok = store_.kv_expire(std::string(args[1]),abs_ms - now_time);
    }
    encode_integer(out,ok?1:0);
}

// 处理 ZADD key score member：校验分值并先落 WAL，新增成员返回 :1，更新分值返回 :0
void CommandDispatcher::handle_zadd(const std::vector<std::string_view>& args, Buffer& out) {
    if(args.size()!=4)
    {
        encode_error(out, "ERR wrong number of arguments for 'ZADD'");
        return;
    }
    double score = 0.0;
    if(!parse_double(args[2],score))
    {
        encode_error(out, "ERR value is not a valid float");
        return;
    }
    if(!log_wal(args))
    {
        encode_error(out, "ERR WAL write failed");
        return;
    }
    bool ok = store_.zset_add(std::string(args[1]),std::string(args[3]),score);
    encode_integer(out,ok?1:0);
}

// 处理 ZREM key member：先落 WAL 再从排行榜删除成员，成功返回 :1，不存在返回 :0
void CommandDispatcher::handle_zrem(const std::vector<std::string_view>& args, Buffer& out) {
    if(args.size()!=3)
    {
        encode_error(out, "ERR wrong number of arguments for 'ZREM'");
        return;
    }
    if(!log_wal(args))
    {
        encode_error(out, "ERR WAL write failed");
        return;
    }
    bool ok = store_.zset_remove(std::string(args[1]),std::string(args[2]));
    encode_integer(out,ok?1:0);
}

// 处理 ZSCORE key member：查询成员分数，不存在返回 Null
void CommandDispatcher::handle_zscore(const std::vector<std::string_view>& args, Buffer& out) {
    if(args.size()!=3)
    {
        encode_error(out, "ERR wrong number of arguments for 'ZSCORE'");
        return;
    }
    auto score = store_.zset_score(std::string(args[1]),std::string(args[2]));
    if(score == std::nullopt)
    {
        encode_null(out);
        return;
    }
    encode_bulk_string(out, format_double(*score));
}

// 处理 ZRANK key member：查询成员 0-based 升序排名，不存在返回 Null
void CommandDispatcher::handle_zrank(const std::vector<std::string_view>& args, Buffer& out) {
    if(args.size()!=3)
    {
        encode_error(out, "ERR wrong number of arguments for 'ZRANK'");
        return;
    }
    auto rank = store_.zset_rank(std::string(args[1]),std::string(args[2]));
    if(rank == std::nullopt)
    {
        encode_null(out);
        return;
    }
    encode_integer(out, static_cast<std::int64_t>(*rank));
}

// 处理 ZRANGE key start stop [WITHSCORES]：
// 解析区间下标与可选 WITHSCORES 参数，从分片存储拉取区间结果并编码为 RESP2 数组
void CommandDispatcher::handle_zrange(const std::vector<std::string_view>& args, Buffer& out) {
    if(args.size()!=4 && args.size()!=5)
    {
        encode_error(out, "ERR wrong number of arguments for 'ZRANGE'");
        return;
    }
    bool with_score = false;
    if(args.size() == 5)
    {
        if(to_upper(args[4]) != "WITHSCORES")
        {
            encode_error(out, "ERR syntax error");
            return;
        }
        with_score = true;
    }
    std::int64_t st = 0,ed = 0;
    if(!parse_int64(args[2],st)||!parse_int64(args[3],ed))
    {
        encode_error(out, "ERR value is not an integer");
        return;
    }
    auto items = store_.zset_range(std::string(args[1]),st, ed);
    encode_array_header(out, with_score?items.size()*2:items.size());
    for(auto& [member,score]:items)
    {
        encode_bulk_string(out, member);
        if(with_score)
        {
            encode_bulk_string(out,format_double(score));
        }
    }
}

} // namespace lightning
