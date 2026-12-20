#include "lightning/zset.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdlib>
#include <iostream>
#include <iterator>
#include <limits>
#include <random>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

using namespace lightning;

// 不受 Release 模式 -DNDEBUG 影响的严格断言宏
#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::cerr << "CHECK failed at line " << __LINE__ << ": " #cond "\n";  \
            std::exit(1);                                                         \
        }                                                                         \
    } while (0)

namespace {

void test_empty_and_basic_edges() {
    ZSet z;

    // 1. 空表边界
    CHECK(z.size() == 0);
    CHECK(z.score("missing") == std::nullopt);
    CHECK(z.rank("missing") == std::nullopt);
    CHECK(!z.remove("missing"));
    CHECK(z.range(0, 0).empty());
    CHECK(z.range(0, 10).empty());
    CHECK(z.range(5, 2).empty());

    // 2. 插入 + 同分按 member 字典序排列
    CHECK(z.add("charlie", 100.0));
    CHECK(z.add("alice", 100.0));
    CHECK(z.add("bob", 100.0));
    CHECK(z.add("dave", 50.0));
    CHECK(z.add("eve", 150.0));
    CHECK(z.size() == 5);

    // 预期顺序：(50, dave), (100, alice), (100, bob), (100, charlie), (150, eve)
    CHECK(z.score("dave") == 50.0);
    CHECK(z.score("alice") == 100.0);
    CHECK(z.rank("dave") == 0);
    CHECK(z.rank("alice") == 1);
    CHECK(z.rank("bob") == 2);
    CHECK(z.rank("charlie") == 3);
    CHECK(z.rank("eve") == 4);

    auto full = z.range(0, 4);
    CHECK(full.size() == 5);
    CHECK((full[0] == std::pair<std::string, double>{"dave", 50.0}));
    CHECK((full[1] == std::pair<std::string, double>{"alice", 100.0}));
    CHECK((full[2] == std::pair<std::string, double>{"bob", 100.0}));
    CHECK((full[3] == std::pair<std::string, double>{"charlie", 100.0}));
    CHECK((full[4] == std::pair<std::string, double>{"eve", 150.0}));

    // 3. range 越界、截断、单元素区间与反区间
    CHECK(z.range(3, 2).empty());
    CHECK(z.range(5, 10).empty());
    auto single = z.range(2, 2);
    CHECK(single.size() == 1);
    CHECK((single[0] == std::pair<std::string, double>{"bob", 100.0}));

    auto clamped = z.range(3, std::numeric_limits<std::size_t>::max());
    CHECK(clamped.size() == 2);
    CHECK((clamped[0] == std::pair<std::string, double>{"charlie", 100.0}));
    CHECK((clamped[1] == std::pair<std::string, double>{"eve", 150.0}));

    // 4. 更新分数：不变 / 升高 / 降低
    CHECK(!z.add("bob", 100.0)); // 分数不变
    CHECK(z.size() == 5);
    CHECK(z.rank("bob") == 2);

    CHECK(!z.add("dave", 200.0)); // 最低分升到最高分
    CHECK(z.size() == 5);
    CHECK(z.score("dave") == 200.0);
    CHECK(z.rank("alice") == 0);
    CHECK(z.rank("dave") == 4);

    CHECK(!z.add("eve", -10.5)); // 降到负数最低分
    CHECK(z.size() == 5);
    CHECK(z.score("eve") == -10.5);
    CHECK(z.rank("eve") == 0);
    CHECK(z.rank("dave") == 4);

    // 5. 全部删空再重建（验证 level_ 收缩与 head_->span 清零，同时用长字符串测堆内存释放）
    const std::string long_key(64, 'x');
    CHECK(z.add(long_key, 42.0));
    CHECK(z.size() == 6);

    CHECK(z.remove("eve"));
    CHECK(!z.remove("eve")); // 重复删除返回 false
    CHECK(z.remove("alice"));
    CHECK(z.remove("bob"));
    CHECK(z.remove("charlie"));
    CHECK(z.remove("dave"));
    CHECK(z.remove(long_key));
    CHECK(z.size() == 0);
    CHECK(z.range(0, 10).empty());

    // 删空后再插新元素
    CHECK(z.add("reborn_b", 2.0));
    CHECK(z.add("reborn_a", 1.0));
    CHECK(z.size() == 2);
    CHECK(z.rank("reborn_a") == 0);
    CHECK(z.rank("reborn_b") == 1);

    std::cout << "Basic & edge tests passed!\n";
}

void verify_full_snapshot(
    const ZSet& z,
    const std::set<std::pair<double, std::string>>& ref_set) {
    CHECK(z.size() == ref_set.size());
    auto got = z.range(0, ref_set.size() + 5);
    CHECK(got.size() == ref_set.size());

    std::size_t idx = 0;
    for (const auto& [score, member] : ref_set) {
        CHECK(got[idx].first == member);
        CHECK(got[idx].second == score);
        CHECK(z.rank(member) == idx);
        CHECK(z.score(member) == score);
        ++idx;
    }
}

void test_differential_random() {
    ZSet z;
    std::unordered_map<std::string, double> ref_dict;
    std::set<std::pair<double, std::string>> ref_set;

    constexpr int kKeyPool = 300;
    std::vector<std::string> keys;
    keys.reserve(kKeyPool);
    for (int i = 0; i < kKeyPool; ++i) {
        // 故意混入超过 SSO 长度的字符串，方便 LSan/ASan 检查堆内存管理
        if (i % 10 == 0) {
            keys.push_back("long_member_name_bypassing_sso_buffer_" + std::to_string(i));
        } else {
            keys.push_back("m_" + std::to_string(i));
        }
    }

    std::mt19937 rng(20261201);
    std::uniform_int_distribution<int> op_dist(0, 99);
    std::uniform_int_distribution<int> key_dist(0, kKeyPool - 1);
    std::uniform_int_distribution<int> score_dist(-20, 20);

    constexpr int kTotalOps = 50000;
    for (int step = 1; step <= kTotalOps; ++step) {
        int op = op_dist(rng);

        if (op < 45) {
            // add（包含大量同分与更新碰撞）
            const std::string& m = keys[static_cast<std::size_t>(key_dist(rng))];
            double s = static_cast<double>(score_dist(rng)) * 0.5;

            bool got = z.add(m, s);
            auto it = ref_dict.find(m);
            bool expected = false;
            if (it == ref_dict.end()) {
                expected = true;
                ref_dict.emplace(m, s);
                ref_set.emplace(s, m);
            } else {
                expected = false;
                if (it->second != s) {
                    ref_set.erase({it->second, m});
                    it->second = s;
                    ref_set.emplace(s, m);
                }
            }
            CHECK(got == expected);
            CHECK(z.size() == ref_dict.size());
        } else if (op < 70) {
            // remove
            const std::string& m = keys[static_cast<std::size_t>(key_dist(rng))];
            bool got = z.remove(m);

            auto it = ref_dict.find(m);
            bool expected = false;
            if (it != ref_dict.end()) {
                expected = true;
                ref_set.erase({it->second, m});
                ref_dict.erase(it);
            }
            CHECK(got == expected);
            CHECK(z.size() == ref_dict.size());
        } else if (op < 82) {
            // score
            const std::string& m = keys[static_cast<std::size_t>(key_dist(rng))];
            auto got = z.score(m);
            auto it = ref_dict.find(m);
            if (it == ref_dict.end()) {
                CHECK(got == std::nullopt);
            } else {
                CHECK(got.has_value() && *got == it->second);
            }
        } else if (op < 92) {
            // rank
            const std::string& m = keys[static_cast<std::size_t>(key_dist(rng))];
            auto got = z.rank(m);
            auto it = ref_dict.find(m);
            if (it == ref_dict.end()) {
                CHECK(got == std::nullopt);
            } else {
                auto sit = ref_set.find({it->second, m});
                CHECK(sit != ref_set.end());
                std::size_t expected = static_cast<std::size_t>(std::distance(ref_set.begin(), sit));
                CHECK(got.has_value() && *got == expected);
            }
        } else {
            // range（包含正常区间、越界 stop 与 start > stop）
            std::size_t n = ref_set.size();
            std::uniform_int_distribution<std::size_t> idx_dist(0, n + 5);
            std::size_t start = idx_dist(rng);
            std::size_t stop = idx_dist(rng);

            auto got = z.range(start, stop);
            std::vector<std::pair<std::string, double>> expected;
            if (n > 0) {
                std::size_t clamped_stop = std::min(stop, n - 1);
                if (start <= clamped_stop) {
                    auto sit = ref_set.begin();
                    std::advance(sit, static_cast<std::ptrdiff_t>(start));
                    for (std::size_t idx = start; idx <= clamped_stop; ++idx, ++sit) {
                        expected.emplace_back(sit->second, sit->first);
                    }
                }
            }
            CHECK(got == expected);
        }

        // 每 2500 步全量校验一次快照
        if (step % 2500 == 0) {
            verify_full_snapshot(z, ref_set);
        }

        // 中途故意全量清空一次，专门测顶层收缩与复用是否残留脏 span
        if (step == 25000) {
            for (const auto& m : keys) {
                auto it = ref_dict.find(m);
                bool expected = (it != ref_dict.end());
                CHECK(z.remove(m) == expected);
                if (expected) {
                    ref_set.erase({it->second, m});
                    ref_dict.erase(it);
                }
            }
            CHECK(z.size() == 0);
            CHECK(z.range(0, 0).empty());
        }
    }

    verify_full_snapshot(z, ref_set);
    std::cout << "Differential random test (" << kTotalOps << " ops) passed!\n";
}

} // namespace

int main() {
    test_empty_and_basic_edges();
    test_differential_random();
    std::cout << "All ZSet tests accepted!\n";
    return 0;
}
