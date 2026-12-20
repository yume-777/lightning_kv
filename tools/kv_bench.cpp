#include "lightning/buffer.hpp"
#include "lightning/unique_fd.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <initializer_list>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <numeric>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

namespace {

using Clock = std::chrono::steady_clock;

struct BenchConfig {
    std::string host = "127.0.0.1";
    std::uint16_t port = 6379;
    std::size_t clients = 16;
    std::size_t requests = 200000;
    std::size_t pipeline = 1;
    std::size_t keyspace = 10000;
    std::size_t value_size = 64;
    std::size_t warmup_batches = 100;
    std::string workload = "kv_mixed"; // kv_mixed | kv_get | kv_set | zset_hot | zset_sharded
    bool no_preload = false;
};

void print_usage(const char* prog) {
    std::cerr << "Usage: " << prog
              << " [--host IP] [--port PORT] [--clients N] [--requests N]"
              << " [--pipeline P] [--keyspace K] [--value-size B] [--warmup N]"
              << " [--workload kv_mixed|kv_get|kv_set|zset_hot|zset_sharded] [--no-preload]\n";
}

bool parse_u64(std::string_view sv, std::size_t low, std::size_t high, std::size_t& out) {
    std::size_t val = 0;
    auto [ptr, ec] = std::from_chars(sv.data(), sv.data() + sv.size(), val);
    if (ec != std::errc{} || ptr != sv.data() + sv.size()) return false;
    if (val < low || val > high) return false;
    out = val;
    return true;
}

void append_resp_cmd(std::string& out, std::initializer_list<std::string_view> args) {
    out.push_back('*');
    out += std::to_string(args.size());
    out += "\r\n";
    for (std::string_view a : args) {
        out.push_back('$');
        out += std::to_string(a.size());
        out += "\r\n";
        out.append(a.data(), a.size());
        out += "\r\n";
    }
}

class BenchClient {
public:
    bool connect_to(const std::string& host, std::uint16_t port) {
        lightning::UniqueFd s(::socket(AF_INET, SOCK_STREAM, 0));
        if (!s.valid()) return false;

        int one = 1;
        ::setsockopt(s.get(), IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = ::htons(port);
        if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) return false;

        if (::connect(s.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
            return false;
        }
        fd_ = std::move(s);
        return true;
    }

    bool send_all(std::string_view data) {
        std::size_t off = 0;
        while (off < data.size()) {
            ssize_t n = ::send(fd_.get(), data.data() + off, data.size() - off, 0);
            if (n < 0) {
                if (errno == EINTR) continue;
                return false;
            }
            if (n == 0) return false;
            off += static_cast<std::size_t>(n);
        }
        return true;
    }

    // 读取并校验一条完整 RESP2 回复；遇到网络错误或 -ERR 返回 false
    bool read_one_reply() {
        std::string_view line;
        if (!read_line(line)) return false;
        if (line.empty()) return false;

        const char prefix = line[0];
        const std::string_view body = line.substr(1);
        const std::size_t line_bytes = line.size() + 2;

        if (prefix == '+') {
            buf_.consume(line_bytes);
            return true;
        }
        if (prefix == '-') {
            buf_.consume(line_bytes);
            return false;
        }
        if (prefix == ':') {
            buf_.consume(line_bytes);
            return true;
        }
        if (prefix == '$') {
            std::int64_t len = 0;
            auto [ptr, ec] = std::from_chars(body.data(), body.data() + body.size(), len);
            if (ec != std::errc{} || ptr != body.data() + body.size()) return false;
            buf_.consume(line_bytes);
            if (len < 0) return true; // $-1\r\n null bulk string
            const std::size_t need = static_cast<std::size_t>(len) + 2;
            if (!ensure_bytes(need)) return false;
            const std::string_view v = buf_.readable_view();
            if (v[need - 2] != '\r' || v[need - 1] != '\n') return false;
            buf_.consume(need);
            return true;
        }
        if (prefix == '*') {
            std::int64_t count = 0;
            auto [ptr, ec] = std::from_chars(body.data(), body.data() + body.size(), count);
            if (ec != std::errc{} || ptr != body.data() + body.size() || count < 0) return false;
            buf_.consume(line_bytes);
            for (std::int64_t i = 0; i < count; ++i) {
                if (!read_one_reply()) return false;
            }
            return true;
        }
        return false;
    }

    bool read_replies(std::size_t count) {
        for (std::size_t i = 0; i < count; ++i) {
            if (!read_one_reply()) return false;
        }
        return true;
    }

private:
    bool fill_once() {
        char tmp[16384];
        while (true) {
            ssize_t n = ::recv(fd_.get(), tmp, sizeof(tmp), 0);
            if (n > 0) {
                buf_.append(tmp, static_cast<std::size_t>(n));
                return true;
            }
            if (n < 0 && errno == EINTR) continue;
            return false;
        }
    }

    bool ensure_bytes(std::size_t need) {
        while (buf_.readable_bytes() < need) {
            if (!fill_once()) return false;
        }
        return true;
    }

    bool read_line(std::string_view& out_line) {
        while (true) {
            const std::string_view v = buf_.readable_view();
            const std::size_t pos = v.find("\r\n");
            if (pos != std::string_view::npos) {
                out_line = v.substr(0, pos);
                return true;
            }
            if (!fill_once()) return false;
        }
    }

    lightning::UniqueFd fd_;
    lightning::Buffer buf_;
};

// 单线程 Pipeline=64 灌入初始测试数据集（不计入压测时长）
bool preload_dataset(const BenchConfig& cfg,
                     const std::vector<std::string>& keys,
                     const std::string& payload) {
    if (cfg.no_preload || cfg.workload == "kv_set") return true;

    BenchClient c;
    if (!c.connect_to(cfg.host, cfg.port)) {
        std::cerr << "Preload failed: cannot connect to " << cfg.host << ":" << cfg.port << "\n";
        return false;
    }

    constexpr std::size_t kBatch = 64;
    std::string wire;
    wire.reserve(8192);
    std::size_t pending = 0;

    auto flush = [&]() -> bool {
        if (pending == 0) return true;
        if (!c.send_all(wire) || !c.read_replies(pending)) return false;
        wire.clear();
        pending = 0;
        return true;
    };

    if (cfg.workload == "kv_mixed" || cfg.workload == "kv_get") {
        for (const std::string& k : keys) {
            append_resp_cmd(wire, {"SET", k, payload});
            ++pending;
            if (pending >= kBatch && !flush()) return false;
        }
        return flush();
    }

    if (cfg.workload == "zset_hot") {
        const std::size_t members = std::min<std::size_t>(cfg.keyspace, 5000);
        for (std::size_t i = 0; i < members; ++i) {
            const std::string score = std::to_string(i);
            const std::string mem = "m_" + std::to_string(i);
            append_resp_cmd(wire, {"ZADD", "bench_board", score, mem});
            ++pending;
            if (pending >= kBatch && !flush()) return false;
        }
        return flush();
    }

    if (cfg.workload == "zset_sharded") {
        constexpr std::size_t kBoards = 64;
        const std::size_t per_board = std::max<std::size_t>(10, std::min<std::size_t>(cfg.keyspace / kBoards, 200));
        for (std::size_t b = 0; b < kBoards; ++b) {
            const std::string board = "board_" + std::to_string(b);
            for (std::size_t i = 0; i < per_board; ++i) {
                const std::string score = std::to_string(i);
                const std::string mem = "m_" + std::to_string(i);
                append_resp_cmd(wire, {"ZADD", board, score, mem});
                ++pending;
                if (pending >= kBatch && !flush()) return false;
            }
        }
        return flush();
    }

    return true;
}

void build_batch(const BenchConfig& cfg,
                 const std::vector<std::string>& keys,
                 const std::string& payload,
                 std::mt19937_64& rng,
                 std::size_t batch_size,
                 std::string& wire) {
    wire.clear();
    const std::size_t zhot_n = std::min<std::size_t>(cfg.keyspace, 5000);
    const std::size_t zshard_per = std::max<std::size_t>(10, std::min<std::size_t>(cfg.keyspace / 64, 200));

    for (std::size_t i = 0; i < batch_size; ++i) {
        if (cfg.workload == "kv_get") {
            const std::string& k = keys[rng() % keys.size()];
            append_resp_cmd(wire, {"GET", k});
        } else if (cfg.workload == "kv_set") {
            const std::string& k = keys[rng() % keys.size()];
            append_resp_cmd(wire, {"SET", k, payload});
        } else if (cfg.workload == "kv_mixed") {
            const std::string& k = keys[rng() % keys.size()];
            if ((rng() & 1U) == 0) {
                append_resp_cmd(wire, {"GET", k});
            } else {
                append_resp_cmd(wire, {"SET", k, payload});
            }
        } else if (cfg.workload == "zset_hot") {
            const std::uint64_t r = rng() % 100;
            const std::string mem = "m_" + std::to_string(rng() % zhot_n);
            if (r < 10) {
                const std::string score = std::to_string(rng() % 100000);
                append_resp_cmd(wire, {"ZADD", "bench_board", score, mem});
            } else if (r < 40) {
                append_resp_cmd(wire, {"ZRANGE", "bench_board", "0", "9", "WITHSCORES"});
            } else if (r < 70) {
                append_resp_cmd(wire, {"ZRANK", "bench_board", mem});
            } else {
                append_resp_cmd(wire, {"ZSCORE", "bench_board", mem});
            }
        } else if (cfg.workload == "zset_sharded") {
            const std::string board = "board_" + std::to_string(rng() % 64);
            const std::string mem = "m_" + std::to_string(rng() % zshard_per);
            const std::uint64_t r = rng() % 100;
            if (r < 10) {
                const std::string score = std::to_string(rng() % 100000);
                append_resp_cmd(wire, {"ZADD", board, score, mem});
            } else if (r < 40) {
                append_resp_cmd(wire, {"ZRANGE", board, "0", "9", "WITHSCORES"});
            } else if (r < 70) {
                append_resp_cmd(wire, {"ZRANK", board, mem});
            } else {
                append_resp_cmd(wire, {"ZSCORE", board, mem});
            }
        }
    }
}

double percentile(const std::vector<double>& sorted, double p) {
    if (sorted.empty()) return 0.0;
    const double idx = p * static_cast<double>(sorted.size() - 1);
    return sorted[static_cast<std::size_t>(std::llround(idx))];
}

} // namespace

int main(int argc, char* argv[]) {
    ::signal(SIGPIPE, SIG_IGN);

    BenchConfig cfg;
    for (int i = 1; i < argc; ++i) {
        const std::string_view arg(argv[i]);
        auto need_val = [&]() -> bool { return i + 1 < argc; };

        if (arg == "--host" && need_val()) {
            cfg.host = argv[++i];
        } else if (arg == "--port" && need_val()) {
            std::size_t v = 0;
            if (!parse_u64(argv[++i], 1, 65535, v)) {
                print_usage(argv[0]);
                return 1;
            }
            cfg.port = static_cast<std::uint16_t>(v);
        } else if (arg == "--clients" && need_val()) {
            if (!parse_u64(argv[++i], 1, 256, cfg.clients)) {
                print_usage(argv[0]);
                return 1;
            }
        } else if (arg == "--requests" && need_val()) {
            if (!parse_u64(argv[++i], 1, 50000000, cfg.requests)) {
                print_usage(argv[0]);
                return 1;
            }
        } else if (arg == "--pipeline" && need_val()) {
            if (!parse_u64(argv[++i], 1, 256, cfg.pipeline)) {
                print_usage(argv[0]);
                return 1;
            }
        } else if (arg == "--keyspace" && need_val()) {
            if (!parse_u64(argv[++i], 1, 1000000, cfg.keyspace)) {
                print_usage(argv[0]);
                return 1;
            }
        } else if (arg == "--value-size" && need_val()) {
            if (!parse_u64(argv[++i], 1, 65536, cfg.value_size)) {
                print_usage(argv[0]);
                return 1;
            }
        } else if (arg == "--warmup" && need_val()) {
            if (!parse_u64(argv[++i], 0, 100000, cfg.warmup_batches)) {
                print_usage(argv[0]);
                return 1;
            }
        } else if (arg == "--workload" && need_val()) {
            cfg.workload = argv[++i];
            if (cfg.workload != "kv_mixed" && cfg.workload != "kv_get" && cfg.workload != "kv_set" &&
                cfg.workload != "zset_hot" && cfg.workload != "zset_sharded") {
                print_usage(argv[0]);
                return 1;
            }
        } else if (arg == "--no-preload") {
            cfg.no_preload = true;
        } else {
            print_usage(argv[0]);
            return 1;
        }
    }

    // 预构造不可变 key 表与 value 载荷（所有客户端只读共享，压测热路径零分配 key 字符串）
    std::vector<std::string> keys;
    keys.reserve(cfg.keyspace);
    for (std::size_t i = 0; i < cfg.keyspace; ++i) {
        keys.push_back("k_" + std::to_string(i));
    }
    const std::string payload(cfg.value_size, 'x');

    if (!preload_dataset(cfg, keys, payload)) {
        std::cerr << "Preload dataset failed!\n";
        return 1;
    }

    // 发令枪同步原语：等全部客户端完成 connect + warmup 后，再统一掐表起跑
    std::mutex gate_mtx;
    std::condition_variable gate_cv;
    std::size_t ready_count = 0;
    bool go = false;
    std::atomic<bool> had_error{false};

    std::vector<std::vector<double>> per_client_latencies(cfg.clients);
    std::vector<std::size_t> per_client_ops(cfg.clients, 0);
    std::vector<std::thread> threads;
    threads.reserve(cfg.clients);

    const std::size_t base_ops = cfg.requests / cfg.clients;
    const std::size_t rem_ops = cfg.requests % cfg.clients;

    for (std::size_t tid = 0; tid < cfg.clients; ++tid) {
        const std::size_t my_ops = base_ops + (tid < rem_ops ? 1 : 0);
        threads.emplace_back([&, tid, my_ops]() {
            BenchClient client;
            if (!client.connect_to(cfg.host, cfg.port)) {
                had_error.store(true);
                {
                    std::lock_guard<std::mutex> lk(gate_mtx);
                    ++ready_count;
                }
                gate_cv.notify_all();
                return;
            }

            std::mt19937_64 rng(0x9E3779B97F4A7C15ULL ^ (tid + 1) * 0xBF58476D1CE4E5B9ULL);
            std::string wire;
            wire.reserve(cfg.pipeline * (cfg.value_size + 64));

            // 1. 客户端独立预热（不计时）
            for (std::size_t w = 0; w < cfg.warmup_batches; ++w) {
                build_batch(cfg, keys, payload, rng, cfg.pipeline, wire);
                if (!client.send_all(wire) || !client.read_replies(cfg.pipeline)) {
                    had_error.store(true);
                    break;
                }
            }

            const std::size_t est_batches = (my_ops + cfg.pipeline - 1) / cfg.pipeline;
            auto& lats = per_client_latencies[tid];
            lats.reserve(est_batches);

            // 2. 到起跑线报到并等待发令枪
            {
                std::unique_lock<std::mutex> lk(gate_mtx);
                ++ready_count;
                gate_cv.notify_all();
                gate_cv.wait(lk, [&]() { return go; });
            }

            if (had_error.load()) return;

            // 3. 正式并发压测循环（零锁记录每批微秒耗时）
            std::size_t done = 0;
            while (done < my_ops) {
                const std::size_t batch = std::min(cfg.pipeline, my_ops - done);
                build_batch(cfg, keys, payload, rng, batch, wire);

                const auto t0 = Clock::now();
                const bool ok = client.send_all(wire) && client.read_replies(batch);
                const auto t1 = Clock::now();

                if (!ok) {
                    had_error.store(true);
                    break;
                }
                const double us =
                    std::chrono::duration<double, std::micro>(t1 - t0).count();
                lats.push_back(us);
                done += batch;
            }
            per_client_ops[tid] = done;
        });
    }

    // 裁判等待所有客户端就绪后掐表开枪
    Clock::time_point t_start;
    {
        std::unique_lock<std::mutex> lk(gate_mtx);
        gate_cv.wait(lk, [&]() { return ready_count == cfg.clients; });
        t_start = Clock::now();
        go = true;
    }
    gate_cv.notify_all();

    for (auto& t : threads) {
        t.join();
    }
    const auto t_end = Clock::now();

    if (had_error.load()) {
        std::cerr << "Benchmark failed: network or RESP error occurred.\n";
        return 1;
    }

    const double elapsed_s = std::chrono::duration<double>(t_end - t_start).count();
    std::size_t total_ops = 0;
    std::size_t total_samples = 0;
    for (std::size_t i = 0; i < cfg.clients; ++i) {
        total_ops += per_client_ops[i];
        total_samples += per_client_latencies[i].size();
    }

    std::vector<double> all_lats;
    all_lats.reserve(total_samples);
    for (const auto& v : per_client_latencies) {
        all_lats.insert(all_lats.end(), v.begin(), v.end());
    }
    std::sort(all_lats.begin(), all_lats.end());

    const double avg_us =
        all_lats.empty()
            ? 0.0
            : std::accumulate(all_lats.begin(), all_lats.end(), 0.0) /
                  static_cast<double>(all_lats.size());
    const double qps = elapsed_s > 0.0 ? static_cast<double>(total_ops) / elapsed_s : 0.0;

    std::cout << std::fixed << std::setprecision(1);
    std::cout << "[kv_bench] workload=" << cfg.workload
              << " clients=" << cfg.clients
              << " pipeline=" << cfg.pipeline
              << " ops=" << total_ops
              << " keyspace=" << cfg.keyspace
              << " val=" << cfg.value_size << "B\n";
    std::cout << "  elapsed   : " << std::setprecision(3) << elapsed_s << " s\n";
    std::cout << "  throughput: " << std::setprecision(0) << qps << " ops/sec\n";
    std::cout << "  latency(us, batch=" << cfg.pipeline << "): "
              << std::setprecision(1)
              << "avg=" << avg_us
              << "  p50=" << percentile(all_lats, 0.50)
              << "  p95=" << percentile(all_lats, 0.95)
              << "  p99=" << percentile(all_lats, 0.99)
              << "  p99.9=" << percentile(all_lats, 0.999)
              << "  max=" << (all_lats.empty() ? 0.0 : all_lats.back()) << "\n";
    return 0;
}
