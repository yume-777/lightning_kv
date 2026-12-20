#include "lightning/object_pool.hpp"

#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <string>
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

struct PooledItem {
    inline static int live_count = 0;

    std::string payload; // 故意塞超过 SSO 长度的长字符串，给 LSan 检查析构释放
    int id;

    // 刻意不提供默认构造函数，验证 ObjectPool<T> 不要求 T 可默认构造
    PooledItem(std::string p, int i) : payload(std::move(p)), id(i) {
        ++live_count;
    }
    ~PooledItem() {
        --live_count;
    }
};

struct CopyMoveTracker {
    inline static int copy_count = 0;
    inline static int move_count = 0;

    int val;
    explicit CopyMoveTracker(int v) : val(v) {}
    CopyMoveTracker(const CopyMoveTracker& o) : val(o.val) { ++copy_count; }
    CopyMoveTracker(CopyMoveTracker&& o) noexcept : val(o.val) { ++move_count; }
};

struct Holder {
    CopyMoveTracker tracker;
    explicit Holder(CopyMoveTracker t) : tracker(std::move(t)) {}
};

struct alignas(32) OverAligned {
    double data[4];
    explicit OverAligned(double x) : data{x, x + 1, x + 2, x + 3} {}
};

void test_reuse_and_expansion() {
    PooledItem::live_count = 0;
    {
        ObjectPool<PooledItem, 4> pool;
        CHECK(pool.block_count() == 0);
        CHECK(pool.in_use() == 0);

        // destroy(nullptr) 必须安全无副作用
        pool.destroy(nullptr);
        CHECK(pool.in_use() == 0);

        // 1. 填满第 1 批（4 个）
        std::vector<PooledItem*> items;
        for (int i = 0; i < 4; ++i) {
            items.push_back(pool.create(std::string(64, static_cast<char>('A' + i)), i));
        }
        CHECK(pool.block_count() == 1);
        CHECK(pool.in_use() == 4);
        CHECK(PooledItem::live_count == 4);

        // 2. destroy 其中一个，验证析构函数真的执行了，且下次 create O(1) 原址复用！
        PooledItem* freed_addr = items[1];
        pool.destroy(freed_addr);
        CHECK(pool.in_use() == 3);
        CHECK(PooledItem::live_count == 3);

        PooledItem* reused = pool.create(std::string(64, 'Z'), 99);
        CHECK(reused == freed_addr); // 复用同一槽位地址！
        CHECK(pool.block_count() == 1);
        CHECK(pool.in_use() == 4);
        CHECK(PooledItem::live_count == 4);
        items[1] = reused;

        // 3. 继续跨多批扩容到 12 个（共 3 批），验证老批次指针与内容丝毫不受影响
        for (int i = 4; i < 12; ++i) {
            items.push_back(pool.create(std::string(64, static_cast<char>('a' + i)), i));
        }
        CHECK(pool.block_count() == 3);
        CHECK(pool.in_use() == 12);
        CHECK(PooledItem::live_count == 12);

        CHECK(items[0]->id == 0 && items[0]->payload == std::string(64, 'A'));
        CHECK(items[1]->id == 99 && items[1]->payload == std::string(64, 'Z'));
        CHECK(items[2]->id == 2 && items[2]->payload == std::string(64, 'C'));
        CHECK(items[11]->id == 11 && items[11]->payload == std::string(64, 'l'));

        // 4. 全部回收
        for (PooledItem* p : items) {
            pool.destroy(p);
        }
        CHECK(pool.in_use() == 0);
        CHECK(PooledItem::live_count == 0);
    }
    CHECK(PooledItem::live_count == 0);
    std::cout << "ObjectPool reuse & expansion tests passed!\n";
}

void test_perfect_forwarding() {
    CopyMoveTracker::copy_count = 0;
    CopyMoveTracker::move_count = 0;

    ObjectPool<Holder, 4> pool;

    // 传左值 -> 必须触发 1 次拷贝构造
    CopyMoveTracker lv(10);
    Holder* h1 = pool.create(lv);
    CHECK(h1->tracker.val == 10);
    CHECK(CopyMoveTracker::copy_count == 1);

    // 传右值 -> 完美转发必须保住右值属性，绝不能增加拷贝次数！
    int copies_before = CopyMoveTracker::copy_count;
    int moves_before = CopyMoveTracker::move_count;
    Holder* h2 = pool.create(std::move(lv));
    CHECK(h2->tracker.val == 10);
    CHECK(CopyMoveTracker::copy_count == copies_before);
    CHECK(CopyMoveTracker::move_count > moves_before);

    pool.destroy(h1);
    pool.destroy(h2);
    CHECK(pool.in_use() == 0);
    std::cout << "ObjectPool perfect forwarding tests passed!\n";
}

void test_small_and_overaligned_types() {
    // sizeof(char) < sizeof(Slot*)：验证 union Slot 不会越界
    ObjectPool<char, 8> char_pool;
    std::vector<char*> chars;
    for (int i = 0; i < 16; ++i) {
        chars.push_back(char_pool.create(static_cast<char>('a' + i)));
    }
    CHECK(char_pool.block_count() == 2);
    for (int i = 0; i < 16; ++i) {
        CHECK(*chars[static_cast<std::size_t>(i)] == static_cast<char>('a' + i));
    }
    for (char* p : chars) char_pool.destroy(p);

    // alignas(32)：验证地址满足 32 字节对齐
    ObjectPool<OverAligned, 4> aligned_pool;
    std::vector<OverAligned*> objs;
    for (int i = 0; i < 6; ++i) {
        OverAligned* p = aligned_pool.create(static_cast<double>(i));
        CHECK(reinterpret_cast<std::uintptr_t>(p) % 32 == 0);
        objs.push_back(p);
    }
    for (OverAligned* p : objs) aligned_pool.destroy(p);

    std::cout << "ObjectPool small & over-aligned tests passed!\n";
}

} // namespace

int main() {
    test_reuse_and_expansion();
    test_perfect_forwarding();
    test_small_and_overaligned_types();
    std::cout << "All Stage 4A ObjectPool tests accepted!\n";
    return 0;
}
