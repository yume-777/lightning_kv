#include "lightning/buffer.hpp"
#include "lightning/dispatcher.hpp"
#include "lightning/resp.hpp"
#include "lightning/wal.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <random>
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

off_t get_file_size(const std::string& path) {
    struct stat st{};
    CHECK(::stat(path.c_str(), &st) == 0);
    return st.st_size;
}

void append_raw_bytes(const std::string& path, const void* data, std::size_t len) {
    int fd = ::open(path.c_str(), O_WRONLY | O_APPEND);
    CHECK(fd >= 0);
    ssize_t w = ::write(fd, data, len);
    CHECK(w == static_cast<ssize_t>(len));
    CHECK(::close(fd) == 0);
}

void test_crc32_standard() {
    CHECK(Wal::crc32(nullptr, 0) == 0u);
    // 国际标准 IEEE 802.3 CRC32 校验向量："123456789" -> 0xCBF43926
    const char* vec = "123456789";
    CHECK(Wal::crc32(vec, 9) == 0xCBF43926u);
    std::cout << "CRC32 standard vector test passed!\n";
}

void test_basic_append_and_replay() {
    const std::string path = "/tmp/lightning_test_wal_basic.wal";
    ::unlink(path.c_str());

    // 1. 未 open 的 Wal 必须安全拒绝操作
    {
        Wal unopened(path);
        CHECK(!unopened.is_open());
        CHECK(!unopened.append("abc"));
        CHECK(!unopened.sync());
        auto r = unopened.replay([](std::string_view) {});
        CHECK(!r.ok);
    }

    // 2. 空 WAL 回放 -> 0 条记录、0 截断
    {
        Wal wal(path, SyncMode::kAlways);
        CHECK(wal.open());
        CHECK(wal.is_open());
        auto r = wal.replay([](std::string_view) { CHECK(false); });
        CHECK(r.ok && r.records == 0 && r.truncated_bytes == 0);
    }

    // 3. 写入常规文本、空记录、含 \0/\r\n 二进制记录、以及 128KB 大记录
    const std::string bin_rec("key\0val\r\nend", 12);
    const std::string big_rec(128 * 1024, 'L');
    const std::vector<std::string> expected = {
        "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$3\r\n100\r\n",
        "",
        bin_rec,
        big_rec,
    };

    {
        Wal wal(path, SyncMode::kAlways);
        CHECK(wal.open());
        for (const auto& rec : expected) {
            CHECK(wal.append(rec));
        }
    }

    // 4. 重开全量回放，再追加第 5 条记录（测试 replay 后继续 append 偏移正确）
    {
        Wal wal(path, SyncMode::kNone);
        CHECK(wal.open());

        std::vector<std::string> got;
        auto r = wal.replay([&](std::string_view sv) { got.emplace_back(sv); });
        CHECK(r.ok);
        CHECK(r.records == expected.size());
        CHECK(r.truncated_bytes == 0);
        CHECK(got == expected);

        CHECK(wal.append("AFTER_REPLAY"));
        CHECK(wal.sync());
    }

    // 5. 再次重开校验第 5 条也完好存在
    {
        Wal wal(path, SyncMode::kNone);
        CHECK(wal.open());
        std::vector<std::string> got;
        auto r = wal.replay([&](std::string_view sv) { got.emplace_back(sv); });
        CHECK(r.ok && r.records == expected.size() + 1 && r.truncated_bytes == 0);
        CHECK(got.back() == "AFTER_REPLAY");
    }

    ::unlink(path.c_str());
    std::cout << "Basic WAL append & replay tests passed!\n";
}

void test_truncated_and_corrupted_tail() {
    const std::string path = "/tmp/lightning_test_wal_corrupt.wal";

    // Case A：半截帧头（尾部多了 5 字节垃圾）
    {
        ::unlink(path.c_str());
        {
            Wal wal(path, SyncMode::kNone);
            CHECK(wal.open());
            CHECK(wal.append("rec1"));
            CHECK(wal.append("rec2"));
        }
        off_t clean_size = get_file_size(path);
        const char partial_hdr[5] = {1, 2, 3, 4, 5};
        append_raw_bytes(path, partial_hdr, sizeof(partial_hdr));
        CHECK(get_file_size(path) == clean_size + 5);

        {
            Wal wal(path, SyncMode::kAlways);
            CHECK(wal.open());
            std::vector<std::string> got;
            auto r = wal.replay([&](std::string_view sv) { got.emplace_back(sv); });
            CHECK(r.ok);
            CHECK(r.records == 2);
            CHECK(r.truncated_bytes == 5);
            CHECK(got == (std::vector<std::string>{"rec1", "rec2"}));
            CHECK(get_file_size(path) == clean_size);

            // 截断后无缝追加新记录
            CHECK(wal.append("rec3"));
        }
        {
            Wal wal(path, SyncMode::kNone);
            CHECK(wal.open());
            std::vector<std::string> got;
            auto r = wal.replay([&](std::string_view sv) { got.emplace_back(sv); });
            CHECK(r.ok && r.records == 3 && r.truncated_bytes == 0);
            CHECK(got == (std::vector<std::string>{"rec1", "rec2", "rec3"}));
        }
    }

    // Case B：半截正文（帧头声明 50 字节，但断电只写了 12 字节）
    {
        ::unlink(path.c_str());
        {
            Wal wal(path, SyncMode::kNone);
            CHECK(wal.open());
            CHECK(wal.append("alpha"));
            CHECK(wal.append("beta"));
        }
        off_t clean_size = get_file_size(path);

        char half_body[8 + 12]{};
        std::uint32_t fake_crc = 0x12345678u;
        std::uint32_t declared_len = 50;
        std::memcpy(half_body, &fake_crc, 4);
        std::memcpy(half_body + 4, &declared_len, 4);
        append_raw_bytes(path, half_body, sizeof(half_body));

        {
            Wal wal(path, SyncMode::kNone);
            CHECK(wal.open());
            std::vector<std::string> got;
            auto r = wal.replay([&](std::string_view sv) { got.emplace_back(sv); });
            CHECK(r.ok && r.records == 2 && r.truncated_bytes == sizeof(half_body));
            CHECK(got == (std::vector<std::string>{"alpha", "beta"}));
            CHECK(get_file_size(path) == clean_size);
        }
    }

    // Case C：位翻转篡改尾部完整记录 -> 必须由 CRC32 精准拦截并整条截断
    {
        ::unlink(path.c_str());
        off_t size_after_two = 0;
        {
            Wal wal(path, SyncMode::kNone);
            CHECK(wal.open());
            CHECK(wal.append("ok_1"));
            CHECK(wal.append("ok_2"));
            size_after_two = get_file_size(path);
            CHECK(wal.append("will_be_corrupted"));
        }
        off_t full_size = get_file_size(path);
        std::size_t third_frame_size = static_cast<std::size_t>(full_size - size_after_two);

        // 直接把文件最后一个字节翻转 1 个 bit
        int fd = ::open(path.c_str(), O_RDWR);
        CHECK(fd >= 0);
        CHECK(::lseek(fd, full_size - 1, SEEK_SET) == full_size - 1);
        char last_byte = 0;
        CHECK(::read(fd, &last_byte, 1) == 1);
        last_byte ^= 0x01;
        CHECK(::lseek(fd, full_size - 1, SEEK_SET) == full_size - 1);
        CHECK(::write(fd, &last_byte, 1) == 1);
        CHECK(::close(fd) == 0);

        {
            Wal wal(path, SyncMode::kNone);
            CHECK(wal.open());
            std::vector<std::string> got;
            auto r = wal.replay([&](std::string_view sv) { got.emplace_back(sv); });
            CHECK(r.ok && r.records == 2 && r.truncated_bytes == third_frame_size);
            CHECK(got == (std::vector<std::string>{"ok_1", "ok_2"}));
            CHECK(get_file_size(path) == size_after_two);
        }
    }

    // Case D：头部 len 被破坏为超大值 (> kMaxRecordLen)，防 OOM 并安全截断
    {
        ::unlink(path.c_str());
        {
            Wal wal(path, SyncMode::kNone);
            CHECK(wal.open());
            CHECK(wal.append("survive"));
        }
        char bad_len_hdr[8]{};
        std::uint32_t huge_len = 0xFFFFFFFFu;
        std::memcpy(bad_len_hdr + 4, &huge_len, 4);
        append_raw_bytes(path, bad_len_hdr, sizeof(bad_len_hdr));

        Wal wal(path, SyncMode::kNone);
        CHECK(wal.open());
        std::vector<std::string> got;
        auto r = wal.replay([&](std::string_view sv) { got.emplace_back(sv); });
        CHECK(r.ok && r.records == 1 && r.truncated_bytes == 8);
        CHECK(got == (std::vector<std::string>{"survive"}));
    }

    ::unlink(path.c_str());
    std::cout << "Truncated & corrupted tail WAL recovery tests passed!\n";
}

std::string exec_wire(CommandDispatcher& d, std::string_view wire) {
    auto parsed = parse_command(wire);
    CHECK(parsed.status == ParseStatus::kOk);
    CHECK(parsed.consumed == wire.size());
    Buffer out;
    d.dispatch(parsed.args, out);
    return std::string(out.readable_view());
}

void test_dispatcher_wal_recovery() {
    const std::string path = "/tmp/lightning_test_dispatcher_wal.wal";
    ::unlink(path.c_str());

    const std::string bin_val("a\r\n\0b", 5);
    off_t size_before_crash = 0;

    // 1. 第一次运行：写入永久键、二进制键、删除键、短 TTL 键、永久转短 TTL 键、长 TTL 键、以及 ZSet
    {
        Wal wal(path, SyncMode::kAlways);
        CHECK(wal.open());
        CommandDispatcher d(100, &wal);

        CHECK(exec_wire(d, "SET keep hello\r\n") == "+OK\r\n");
        CHECK(exec_wire(d, "*3\r\n$3\r\nSET\r\n$3\r\nbin\r\n$5\r\n" + bin_val + "\r\n") == "+OK\r\n");
        CHECK(exec_wire(d, "SET gone tmp\r\n") == "+OK\r\n");
        CHECK(exec_wire(d, "DEL gone\r\n") == ":1\r\n");

        // 高危防鬼魂复活场景：先永久 SET ghost v1，再覆盖为 40ms 过期
        CHECK(exec_wire(d, "SET ghost v1\r\n") == "+OK\r\n");
        CHECK(exec_wire(d, "SET ghost v2 PX 40\r\n") == "+OK\r\n");

        // PEXPIRE 场景：先永久再设 40ms 过期
        CHECK(exec_wire(d, "SET exp_k v\r\n") == "+OK\r\n");
        CHECK(exec_wire(d, "PEXPIRE exp_k 40\r\n") == ":1\r\n");

        // 长 TTL 键（5 秒）：重启后依然应该存活
        CHECK(exec_wire(d, "SET alive_k yes PX 5000\r\n") == "+OK\r\n");

        // ZSet 写入、更新与删除
        CHECK(exec_wire(d, "ZADD board 100 alice\r\n") == ":1\r\n");
        CHECK(exec_wire(d, "ZADD board 50 bob\r\n") == ":1\r\n");
        CHECK(exec_wire(d, "ZADD board 200 bob\r\n") == ":0\r\n");
        CHECK(exec_wire(d, "ZADD board 10 drop_me\r\n") == ":1\r\n");
        CHECK(exec_wire(d, "ZREM board drop_me\r\n") == ":1\r\n");

        // 只读命令绝不能写进 WAL
        size_before_crash = get_file_size(path);
        CHECK(exec_wire(d, "GET keep\r\n") == "$5\r\nhello\r\n");
        CHECK(exec_wire(d, "ZRANGE board 0 -1 WITHSCORES\r\n") ==
              "*4\r\n$5\r\nalice\r\n$3\r\n100\r\n$3\r\nbob\r\n$3\r\n200\r\n");
        CHECK(get_file_size(path) == size_before_crash);
    }

    // 模拟停机 80ms（让 40ms 键过期）+ 尾部追加 7 字节断电残缺垃圾
    std::this_thread::sleep_for(std::chrono::milliseconds(80));
    const char trash[7] = {'\xDE', '\xAD', '\xBE', '\xEF', '\x10', '\x00', '\x00'};
    append_raw_bytes(path, trash, sizeof(trash));

    // 2. 重启恢复：校验所有数据状态 + 确认回放期间绝不重复写 WAL（文件大小精准回到 size_before_crash）
    {
        Wal wal(path, SyncMode::kAlways);
        CHECK(wal.open());
        CommandDispatcher d(100, &wal);

        auto rep = d.recover_from_wal();
        CHECK(rep.ok);
        CHECK(rep.records == 14);
        CHECK(rep.truncated_bytes == sizeof(trash));
        CHECK(get_file_size(path) == size_before_crash); // 验证 replaying_=true 防重复写入 + 坏尾截断！

        CHECK(exec_wire(d, "GET keep\r\n") == "$5\r\nhello\r\n");
        CHECK(exec_wire(d, "GET bin\r\n") == "$5\r\n" + bin_val + "\r\n");
        CHECK(exec_wire(d, "GET gone\r\n") == "$-1\r\n");
        CHECK(exec_wire(d, "GET ghost\r\n") == "$-1\r\n");  // 绝不能复活成 v1！
        CHECK(exec_wire(d, "GET exp_k\r\n") == "$-1\r\n");  // 已过期！
        CHECK(exec_wire(d, "GET alive_k\r\n") == "$3\r\nyes\r\n");
        CHECK(exec_wire(d, "ZRANGE board 0 -1 WITHSCORES\r\n") ==
              "*4\r\n$5\r\nalice\r\n$3\r\n100\r\n$3\r\nbob\r\n$3\r\n200\r\n");
        CHECK(exec_wire(d, "ZSCORE board drop_me\r\n") == "$-1\r\n");
    }

    ::unlink(path.c_str());
    std::cout << "Dispatcher + WAL recovery integration tests passed!\n";
}

// 验证多线程高冲突写同一热 Key / 热榜时，WAL 落盘顺序与分片内存修改顺序严格一致（重启回放零偏差），
// 并验证跨分片反序多键 DEL 不会触发 AB-BA 死锁
void test_concurrent_wal_memory_ordering() {
    const std::string path = "/tmp/lightning_test_wal_concurrent_order.wal";
    constexpr int kRounds = 3;
    constexpr int kThreads = 8;
    constexpr int kOpsPerThread = 300;
    constexpr int kHotKeys = 4;

    for (int round = 0; round < kRounds; ++round) {
        ::unlink(path.c_str());

        std::vector<std::string> mem_kv_snapshot(kHotKeys);
        std::string mem_zset_snapshot;

        // 1. 8 线程同时向仅 4 个热 KV 键与 1 张热榜疯狂并发写，结束后抓取停机前内存快照
        {
            Wal wal(path, SyncMode::kNone);
            CHECK(wal.open());
            CommandDispatcher d(1000, &wal, 16);

            std::atomic<int> ready{0};
            std::atomic<bool> go{false};
            std::vector<std::thread> workers;
            workers.reserve(kThreads);

            for (int tid = 0; tid < kThreads; ++tid) {
                workers.emplace_back([&, tid]() {
                    std::mt19937 rng(static_cast<std::uint32_t>(1000 + round * 100 + tid));
                    ready.fetch_add(1, std::memory_order_release);
                    while (!go.load(std::memory_order_acquire)) {
                        std::this_thread::yield();
                    }

                    for (int op = 0; op < kOpsPerThread; ++op) {
                        const int k = static_cast<int>(rng() % kHotKeys);
                        const std::string key = "hot_k" + std::to_string(k);
                        const std::string val =
                            "r" + std::to_string(round) + "_t" + std::to_string(tid) + "_" + std::to_string(op);
                        const int action = static_cast<int>(rng() % 10);

                        if (action < 4) {
                            CHECK(exec_wire(d, "SET " + key + " " + val + "\r\n") == "+OK\r\n");
                        } else if (action == 4) {
                            CHECK(exec_wire(d, "SET " + key + " " + val + " PX 60000\r\n") == "+OK\r\n");
                        } else if (action == 5) {
                            std::string resp = exec_wire(d, "PEXPIRE " + key + " 60000\r\n");
                            CHECK(resp == ":0\r\n" || resp == ":1\r\n");
                        } else if (action == 6) {
                            // 偶/奇线程以完全相反的键顺序执行跨分片多键 DEL，验证无 AB-BA 死锁
                            std::string cmd = (tid % 2 == 0)
                                                  ? "DEL hot_k0 hot_k1 hot_k2 hot_k3\r\n"
                                                  : "DEL hot_k3 hot_k2 hot_k1 hot_k0\r\n";
                            std::string resp = exec_wire(d, cmd);
                            CHECK(!resp.empty() && resp[0] == ':');
                        } else if (action < 9) {
                            const int score = tid * 10000 + op;
                            const std::string member = "m" + std::to_string(k);
                            std::string resp = exec_wire(
                                d, "ZADD hot_board " + std::to_string(score) + " " + member + "\r\n");
                            CHECK(resp == ":0\r\n" || resp == ":1\r\n");
                        } else {
                            const std::string member = "m" + std::to_string(k);
                            std::string resp = exec_wire(d, "ZREM hot_board " + member + "\r\n");
                            CHECK(resp == ":0\r\n" || resp == ":1\r\n");
                        }
                    }
                });
            }

            while (ready.load(std::memory_order_acquire) < kThreads) {
                std::this_thread::yield();
            }
            go.store(true, std::memory_order_release);
            for (auto& th : workers) {
                th.join();
            }

            for (int k = 0; k < kHotKeys; ++k) {
                mem_kv_snapshot[static_cast<std::size_t>(k)] =
                    exec_wire(d, "GET hot_k" + std::to_string(k) + "\r\n");
            }
            mem_zset_snapshot = exec_wire(d, "ZRANGE hot_board 0 -1 WITHSCORES\r\n");
        }

        // 2. 重启从 WAL 全量回放，断言每个热 Key 与热榜状态和停机前内存快照 100% 逐字节一致
        {
            Wal wal(path, SyncMode::kNone);
            CHECK(wal.open());
            CommandDispatcher d(1000, &wal, 16);

            auto rep = d.recover_from_wal();
            CHECK(rep.ok);
            CHECK(rep.truncated_bytes == 0);
            CHECK(rep.records >= static_cast<std::size_t>(kThreads * kOpsPerThread));

            for (int k = 0; k < kHotKeys; ++k) {
                std::string got = exec_wire(d, "GET hot_k" + std::to_string(k) + "\r\n");
                CHECK(got == mem_kv_snapshot[static_cast<std::size_t>(k)]);
            }
            std::string zgot = exec_wire(d, "ZRANGE hot_board 0 -1 WITHSCORES\r\n");
            CHECK(zgot == mem_zset_snapshot);
        }
    }

    ::unlink(path.c_str());
    std::cout << "Concurrent WAL-memory ordering consistency tests passed!\n";
}

} // namespace

int main() {
    test_crc32_standard();
    test_basic_append_and_replay();
    test_truncated_and_corrupted_tail();
    test_dispatcher_wal_recovery();
    test_concurrent_wal_memory_ordering();
    std::cout << "All Stage 3 WAL tests accepted!\n";
    return 0;
}
