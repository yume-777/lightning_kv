#include "lightning/sharded_store.hpp"

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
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

void sleep_ms(int ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

void test_single_thread_semantics() {
    // 1. 分片数与容量边界：num_shards=0 夹紧为 1；cap=0 不存；小容量均分每片至少容 1
    {
        ShardedStore s0(100, 0);
        CHECK(s0.num_shards() == 1);
        s0.kv_set("k", "v");
        CHECK(s0.kv_get("k") == "v");

        ShardedStore zero_cap(0, 8);
        zero_cap.kv_set("k", "v");
        CHECK(zero_cap.kv_get("k") == std::nullopt);
        CHECK(zero_cap.kv_size() == 0);

        ShardedStore tiny_cap(5, 64);
        CHECK(tiny_cap.num_shards() == 64);
        tiny_cap.kv_set("small_k", "ok");
        CHECK(tiny_cap.kv_get("small_k") == "ok");
    }

    // 2. KV 基础 CRUD + TTL 过期与跨分片 purge_expired
    {
        ShardedStore store(1000, 64);
        store.kv_set("perm", "keep");
        store.kv_set("exp1", "v1", 35);
        store.kv_set("exp2", "v2");
        CHECK(store.kv_expire("exp2", 35));
        CHECK(!store.kv_expire("missing", 35));
        CHECK(store.kv_size() == 3);

        sleep_ms(55);
        CHECK(store.purge_expired() == 2);
        CHECK(store.kv_size() == 1);
        CHECK(store.kv_get("perm") == "keep");
        CHECK(store.kv_get("exp1") == std::nullopt);
        CHECK(store.kv_del("perm") == "keep");
        CHECK(store.kv_size() == 0);
    }

    // 3. ZSet 负数下标、越界、查询不存在的榜、以及删空回收
    {
        ShardedStore store(1000, 64);
        CHECK(store.zset_score("none", "a") == std::nullopt);
        CHECK(store.zset_rank("none", "a") == std::nullopt);
        CHECK(store.zset_range("none", 0, -1).empty());
        CHECK(!store.zset_remove("none", "a"));

        CHECK(store.zset_add("board", "bob", 100.0));
        CHECK(store.zset_add("board", "alice", 100.0));
        CHECK(store.zset_add("board", "dave", 50.0));
        CHECK(store.zset_add("board", "eve", 200.0));
        CHECK(!store.zset_add("board", "dave", 10.0)); // 更新返回 false

        // 预期顺序：(10, dave), (100, alice), (100, bob), (200, eve)
        CHECK(store.zset_rank("board", "dave") == 0);
        CHECK(store.zset_rank("board", "eve") == 3);

        auto all = store.zset_range("board", 0, -1);
        CHECK(all.size() == 4);
        CHECK(all[0].first == "dave" && all[3].first == "eve");

        auto last_two = store.zset_range("board", -2, -1);
        CHECK(last_two.size() == 2);
        CHECK(last_two[0].first == "bob" && last_two[1].first == "eve");

        auto except_last = store.zset_range("board", 0, -2);
        CHECK(except_last.size() == 3);
        CHECK(except_last[2].first == "bob");

        auto clamped = store.zset_range("board", -100, 1);
        CHECK(clamped.size() == 2 && clamped[0].first == "dave" && clamped[1].first == "alice");

        CHECK(store.zset_range("board", -100, -50).empty());
        CHECK(store.zset_range("board", 3, 1).empty());
        CHECK(store.zset_range("board", 10, 20).empty());

        // 全部删空并重建
        CHECK(store.zset_remove("board", "dave"));
        CHECK(store.zset_remove("board", "alice"));
        CHECK(store.zset_remove("board", "bob"));
        CHECK(store.zset_remove("board", "eve"));
        CHECK(!store.zset_remove("board", "eve"));
        CHECK(store.zset_range("board", 0, -1).empty());

        CHECK(store.zset_add("board", "fresh", 42.0));
        CHECK(store.zset_rank("board", "fresh") == 0);
    }

    std::cout << "Single-thread ShardedStore semantics tests passed!\n";
}

void run_concurrent_stress(std::size_t num_shards) {
    ShardedStore store(100000, num_shards);
    std::atomic<bool> done{false};

    // 1. 后台定时清理线程：持续遍历所有分片调 purge_expired()
    std::thread purger([&] {
        while (!done.load(std::memory_order_relaxed)) {
            store.purge_expired();
            std::this_thread::yield();
        }
    });

    // 2. 8 个并发工作线程：同时压测 KV 热点/私有键 + 热点同榜 ZSet 读写锁 + 并发查不存在的榜
    constexpr int kThreads = 8;
    constexpr int kOpsPerThread = 3000;
    std::vector<std::thread> workers;
    workers.reserve(kThreads);

    for (int tid = 0; tid < kThreads; ++tid) {
        workers.emplace_back([&, tid] {
            std::mt19937 rng(static_cast<std::uint32_t>(20261218 + tid * 97));
            std::uniform_int_distribution<int> hot_key(0, 31);
            std::uniform_int_distribution<int> score_dist(-50, 50);

            // 每个线程先写 20 个私有永久键，结束时必须完好无损
            for (int i = 0; i < 20; ++i) {
                std::string pk = "priv_" + std::to_string(tid) + "_" + std::to_string(i);
                store.kv_set(pk, "val_" + std::to_string(i));
            }

            for (int op = 0; op < kOpsPerThread; ++op) {
                std::string hk = "hot_" + std::to_string(hot_key(rng));
                int kind = op % 10;

                if (kind == 0) {
                    store.kv_set(hk, "v_" + std::to_string(op));
                } else if (kind == 1) {
                    store.kv_set(hk, "ttl_v", 5);
                } else if (kind == 2 || kind == 3) {
                    // 高频并发 kv_get（内部改 LRU 链表），专门压测 KvShard 独占锁
                    (void)store.kv_get(hk);
                } else if (kind == 4) {
                    (void)store.kv_expire(hk, 10);
                    (void)store.kv_del("hot_" + std::to_string(hot_key(rng)));
                } else if (kind == 5) {
                    // 热点同榜写（unique_lock）+ 短命榜反复创建删空
                    store.zset_add("hot_board", "u_" + std::to_string(hot_key(rng)),
                                   static_cast<double>(score_dist(rng)));
                    store.zset_add("ephemeral", "m_" + std::to_string(tid), 1.0);
                    store.zset_remove("ephemeral", "m_" + std::to_string(tid));
                } else if (kind == 6) {
                    store.zset_remove("hot_board", "u_" + std::to_string(hot_key(rng)));
                } else {
                    // 并发共享读锁（shared_lock）：读热点榜 + 读不存在的榜（专防 map[key] 竞争！）
                    (void)store.zset_score("hot_board", "u_" + std::to_string(hot_key(rng)));
                    (void)store.zset_rank("hot_board", "u_" + std::to_string(hot_key(rng)));
                    CHECK(store.zset_score("never_created_board", "x") == std::nullopt);
                    CHECK(store.zset_range("never_created_board", 0, -1).empty());

                    auto snap = store.zset_range("hot_board", 0, -1);
                    // 验证读锁下拿到的快照严格有序（绝无撕裂读）
                    for (std::size_t j = 1; j < snap.size(); ++j) {
                        CHECK(std::tie(snap[j - 1].second, snap[j - 1].first) <
                              std::tie(snap[j].second, snap[j].first));
                    }
                }
            }

            // 验证线程私有永久键 100% 完好
            for (int i = 0; i < 20; ++i) {
                std::string pk = "priv_" + std::to_string(tid) + "_" + std::to_string(i);
                CHECK(store.kv_get(pk) == "val_" + std::to_string(i));
            }
        });
    }

    for (auto& th : workers) th.join();
    done.store(true, std::memory_order_relaxed);
    purger.join();

    CHECK(store.kv_size() >= static_cast<std::size_t>(kThreads * 20));
    std::cout << "Concurrent TSan stress test (num_shards=" << num_shards << ") passed!\n";
}

void test_multithread_tsan_stress() {
    run_concurrent_stress(64); // 64 分片对齐锁模式
    run_concurrent_stress(1);  // 单锁基线模式
}

} // namespace

int main() {
    test_single_thread_semantics();
    test_multithread_tsan_stress();
    std::cout << "All Stage 4B ShardedStore tests accepted!\n";
    return 0;
}
