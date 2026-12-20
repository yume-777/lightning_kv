#include "lightning/reactor_server.hpp"
#include "lightning/unique_fd.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

using namespace lightning;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::cerr << "CHECK failed at line " << __LINE__ << ": " #cond "\n";  \
            std::exit(1);                                                         \
        }                                                                         \
    } while (0)

namespace {

struct RespReply {
    char kind = 0; // '+', '-', ':', '$', '*'
    std::string str;
    std::int64_t integer = 0;
    bool is_null = false;
    std::vector<RespReply> array;
};

class TestRespClient {
public:
    explicit TestRespClient(std::uint16_t port) {
        UniqueFd s(::socket(AF_INET, SOCK_STREAM, 0));
        CHECK(s.valid());

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = ::htons(port);
        CHECK(::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr) == 1);

        CHECK(::connect(s.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);
        fd_ = std::move(s);
    }

    RespReply cmd(const std::vector<std::string_view>& args) {
        std::string wire = "*" + std::to_string(args.size()) + "\r\n";
        for (std::string_view a : args) {
            wire += "$" + std::to_string(a.size()) + "\r\n";
            wire.append(a.data(), a.size());
            wire += "\r\n";
        }
        send_all(wire);
        return read_reply();
    }

private:
    void send_all(std::string_view data) {
        std::size_t off = 0;
        while (off < data.size()) {
            ssize_t n = ::send(fd_.get(), data.data() + off, data.size() - off, 0);
            if (n < 0) {
                if (errno == EINTR) continue;
                CHECK(false);
            }
            off += static_cast<std::size_t>(n);
        }
    }

    void fill_at_least(std::size_t need) {
        char tmp[4096];
        while (buf_.size() < need) {
            ssize_t n = ::recv(fd_.get(), tmp, sizeof(tmp), 0);
            if (n < 0) {
                if (errno == EINTR) continue;
                CHECK(false);
            }
            CHECK(n > 0);
            buf_.append(tmp, static_cast<std::size_t>(n));
        }
    }

    std::string read_line() {
        while (true) {
            std::size_t pos = buf_.find("\r\n");
            if (pos != std::string::npos) {
                std::string line = buf_.substr(0, pos);
                buf_.erase(0, pos + 2);
                return line;
            }
            fill_at_least(buf_.size() + 1);
        }
    }

    std::string read_exact(std::size_t n) {
        fill_at_least(n);
        std::string out = buf_.substr(0, n);
        buf_.erase(0, n);
        return out;
    }

    RespReply read_reply() {
        std::string line = read_line();
        CHECK(!line.empty());
        RespReply rep;
        rep.kind = line[0];
        std::string body = line.substr(1);
        if (rep.kind == '+' || rep.kind == '-') {
            rep.str = std::move(body);
            return rep;
        }
        if (rep.kind == ':') {
            rep.integer = std::stoll(body);
            return rep;
        }
        if (rep.kind == '$') {
            std::int64_t len = std::stoll(body);
            if (len < 0) {
                rep.is_null = true;
                return rep;
            }
            std::string payload = read_exact(static_cast<std::size_t>(len) + 2);
            CHECK(payload.size() == static_cast<std::size_t>(len) + 2);
            CHECK(payload[payload.size() - 2] == '\r' && payload[payload.size() - 1] == '\n');
            payload.resize(static_cast<std::size_t>(len));
            rep.str = std::move(payload);
            return rep;
        }
        if (rep.kind == '*') {
            std::int64_t cnt = std::stoll(body);
            CHECK(cnt >= 0);
            rep.array.reserve(static_cast<std::size_t>(cnt));
            for (std::int64_t i = 0; i < cnt; ++i) {
                rep.array.push_back(read_reply());
            }
            return rep;
        }
        CHECK(false);
        return rep;
    }

    UniqueFd fd_;
    std::string buf_;
};

// 测试 1：num_workers == 0 兜底修正为 1 + port == 0 自动分配 + 外部线程 stop() 与析构幂等
void test_config_fallback_and_lifecycle() {
    // 1a. 仅 start() 不 run() 直接析构，验证 ~ReactorServer() 不会异常
    {
        ServerConfig idle_cfg;
        idle_cfg.port = 0;
        idle_cfg.num_workers = 0;
        ReactorServer idle_server(idle_cfg);
        CHECK(idle_server.num_workers() == 1);
        CHECK(idle_server.start());
        CHECK(idle_server.port() > 0);
    }

    // 1b. num_workers == 0 兜底成 1 后正常提供服务，并由主线程 stop() 优雅唤醒退出
    ServerConfig cfg;
    cfg.port = 0;
    cfg.num_workers = 0;
    cfg.num_shards = 4;

    ReactorServer server(cfg);
    CHECK(server.num_workers() == 1);
    CHECK(server.start());
    CHECK(server.port() > 0);

    std::thread server_thread([&]() { server.run(); });

    {
        TestRespClient c(server.port());
        auto r1 = c.cmd({"PING"});
        CHECK(r1.kind == '+' && r1.str == "PONG");
        auto r2 = c.cmd({"SET", "hello", "world"});
        CHECK(r2.kind == '+' && r2.str == "OK");
        auto r3 = c.cmd({"GET", "hello"});
        CHECK(r3.kind == '$' && !r3.is_null && r3.str == "world");
    }

    server.stop();
    server_thread.join();
    // 离开作用域时 ~ReactorServer() 会再次调 stop_and_join_workers()，顺带验证幂等性
    std::cout << "Multi-Reactor config fallback & lifecycle tests passed!\n";
}

// 测试 2：4 个 Worker + 8 个并发客户端同时读写共享 KV / 热点 ZSet + 并发写 WAL + 重启恢复校验
void test_concurrent_workers_and_wal_recovery() {
    const std::string wal_path =
        "/tmp/lightning_test_multi_reactor_" + std::to_string(::getpid()) + ".wal";
    ::unlink(wal_path.c_str());

    constexpr int kClients = 8;
    constexpr int kOpsPerClient = 100;

    // Phase 1：启动 4 Worker + WAL，8 个并发 TCP 客户端同时打 KV、热点 ZSet 与短 TTL
    {
        ServerConfig cfg;
        cfg.port = 0;
        cfg.kv_capacity = 50000;
        cfg.wal_path = wal_path;
        cfg.sync_mode = SyncMode::kNone; // 避免 TSan 下 1600 次磁盘 fsync 过慢，仍完整压测 wal_mtx_ 与落盘帧
        cfg.num_workers = 4;
        cfg.num_shards = 16;

        ReactorServer server(cfg);
        CHECK(server.num_workers() == 4);
        CHECK(server.start());
        const std::uint16_t port = server.port();
        CHECK(port > 0);

        std::thread server_thread([&]() { server.run(); });

        std::vector<std::thread> clients;
        clients.reserve(kClients);
        for (int tid = 0; tid < kClients; ++tid) {
            clients.emplace_back([port, tid]() {
                TestRespClient c(port);
                for (int i = 0; i < kOpsPerClient; ++i) {
                    const std::string key = "k_" + std::to_string(tid) + "_" + std::to_string(i);
                    const std::string val = "v_" + std::to_string(tid) + "_" + std::to_string(i);
                    auto set_rep = c.cmd({"SET", key, val});
                    CHECK(set_rep.kind == '+' && set_rep.str == "OK");

                    auto get_rep = c.cmd({"GET", key});
                    CHECK(get_rep.kind == '$' && !get_rep.is_null && get_rep.str == val);

                    // 热点同名 KV 跨 Worker 争抢读写
                    auto hot_set = c.cmd({"SET", "hot_kv", val});
                    CHECK(hot_set.kind == '+' && hot_set.str == "OK");
                    auto hot_get = c.cmd({"GET", "hot_kv"});
                    CHECK(hot_get.kind == '$' && !hot_get.is_null);

                    // 短 TTL 键：触发主线程 100ms purge_expired() 与 Worker 线程并发
                    if (i % 10 == 0) {
                        const std::string tkey = "ttl_" + std::to_string(tid) + "_" + std::to_string(i);
                        auto ttl_rep = c.cmd({"SET", tkey, "tmp", "PX", "25"});
                        CHECK(ttl_rep.kind == '+' && ttl_rep.str == "OK");
                    }

                    // 热点共享 ZSet：跨 Worker 并发读写（压测 shared_mutex 读写锁）
                    const std::string member = "m_" + std::to_string(tid) + "_" + std::to_string(i);
                    const std::string score = std::to_string(tid * 1000 + i);
                    auto zadd_rep = c.cmd({"ZADD", "hot_board", score, member});
                    CHECK(zadd_rep.kind == ':' && zadd_rep.integer == 1);

                    auto zscore_rep = c.cmd({"ZSCORE", "hot_board", member});
                    CHECK(zscore_rep.kind == '$' && !zscore_rep.is_null && zscore_rep.str == score);

                    auto zrank_rep = c.cmd({"ZRANK", "hot_board", member});
                    CHECK(zrank_rep.kind == ':' && zrank_rep.integer >= 0);

                    auto zrange_rep = c.cmd({"ZRANGE", "hot_board", "0", "4", "WITHSCORES"});
                    CHECK(zrange_rep.kind == '*' && !zrange_rep.array.empty());
                }
            });
        }

        for (auto& t : clients) {
            t.join();
        }

        server.stop();
        server_thread.join();
    }

    // Phase 2：用同一 WAL 重启 4 Worker 服务，逐条校验并发写入的 800 个 KV 和 800 个 ZSet 成员完整无损
    {
        ServerConfig cfg;
        cfg.port = 0;
        cfg.kv_capacity = 50000;
        cfg.wal_path = wal_path;
        cfg.sync_mode = SyncMode::kNone;
        cfg.num_workers = 4;
        cfg.num_shards = 16;

        ReactorServer server(cfg);
        CHECK(server.start());
        const std::uint16_t port = server.port();
        std::thread server_thread([&]() { server.run(); });

        {
            TestRespClient c(port);
            for (int tid = 0; tid < kClients; ++tid) {
                for (int i = 0; i < kOpsPerClient; ++i) {
                    const std::string key = "k_" + std::to_string(tid) + "_" + std::to_string(i);
                    const std::string val = "v_" + std::to_string(tid) + "_" + std::to_string(i);
                    auto r = c.cmd({"GET", key});
                    CHECK(r.kind == '$' && !r.is_null && r.str == val);
                }
            }

            auto all = c.cmd({"ZRANGE", "hot_board", "0", "-1"});
            CHECK(all.kind == '*' &&
                  all.array.size() == static_cast<std::size_t>(kClients * kOpsPerClient));
            CHECK(all.array.front().str == "m_0_0");
            CHECK(all.array.back().str == "m_7_99");

            auto r_first = c.cmd({"ZRANK", "hot_board", "m_0_0"});
            CHECK(r_first.kind == ':' && r_first.integer == 0);
            auto r_last = c.cmd({"ZRANK", "hot_board", "m_7_99"});
            CHECK(r_last.kind == ':' && r_last.integer == kClients * kOpsPerClient - 1);
        }

        server.stop();
        server_thread.join();
    }

    ::unlink(wal_path.c_str());
    std::cout << "Multi-Reactor 4-worker x 8-client + concurrent WAL recovery tests passed!\n";
}

} // namespace

int main() {
    test_config_fallback_and_lifecycle();
    test_concurrent_workers_and_wal_recovery();
    std::cout << "All Stage 4C Multi-Reactor tests accepted!\n";
    return 0;
}
