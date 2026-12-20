#include <lightning/kv_store.hpp>
#include <cassert>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <thread>
using namespace lightning;

// 不受 Release 模式 -DNDEBUG 影响的严格断言宏
#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::cerr << "CHECK failed at line " << __LINE__ << ": " #cond "\n";  \
            std::exit(1);                                                         \
        }                                                                         \
    } while (0)

void sleep_ms(int ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

void test_ttl() {
    // 1. 惰性过期：到期前存活，到期后 get 顺手清理并返回 nullopt
    {
        KvStore kv(4);
        kv.set("a", "v1", 30);
        CHECK(kv.get("a") == "v1");
        CHECK(kv.size() == 1);

        sleep_ms(45);
        CHECK(kv.get("a") == std::nullopt);
        CHECK(kv.size() == 0);
    }

    // 2. 小根堆主动清理 purge_expired：只清理到期的，不动永久键
    {
        KvStore kv(4);
        kv.set("e1", "1", 30);
        kv.set("e2", "2", 30);
        kv.set("keep", "forever");
        CHECK(kv.size() == 3);

        sleep_ms(45);
        std::size_t removed = kv.purge_expired();
        CHECK(removed == 2);
        CHECK(kv.size() == 1);
        CHECK(kv.get("keep") == "forever");
    }

    // 3. 覆盖更新防误杀：先设短 TTL，再覆盖成永久键，到期后绝不能被旧堆节点误删
    {
        KvStore kv(4);
        kv.set("k", "old", 30);
        kv.set("k", "new"); // 改为永久有效
        CHECK(kv.get("k") == "new");

        sleep_ms(45);
        std::size_t removed = kv.purge_expired();
        CHECK(removed == 0);
        CHECK(kv.get("k") == "new");
    }

    // 4. 删除后同名重建为永久键防误杀（高危边界！）
    {
        KvStore kv(4);
        kv.set("ghost", "v1", 30);
        auto deleted = kv.del("ghost");
        CHECK(deleted == "v1");

        kv.set("ghost", "v2"); // 重建为永久有效
        sleep_ms(45);
        std::size_t removed = kv.purge_expired();
        CHECK(removed == 0);
        CHECK(kv.get("ghost") == "v2");
    }

    // 5. expire() 给永久键补 TTL + del 已过期键返回 nullopt + 满容优先清过期不误踢热数据
    {
        KvStore kv(2);
        kv.set("exp", "soon");
        kv.set("hot", "stay");
        bool ok = kv.expire("exp", 30);
        CHECK(ok);
        CHECK(kv.get("exp") == "soon");

        sleep_ms(45);
        // 满容插入新键：应先清掉已过期的 "exp"，保住 "hot"！
        kv.set("fresh", "ok");
        CHECK(kv.size() == 2);
        CHECK(kv.get("hot") == "stay");
        CHECK(kv.get("fresh") == "ok");

        // 测试对已过期但尚未清理的键调用 del 应返回 nullopt
        KvStore kv_del(2);
        kv_del.set("d", "val", 25);
        sleep_ms(40);
        auto res = kv_del.del("d");
        CHECK(res == std::nullopt);
        CHECK(kv_del.size() == 0);
    }

    std::cout << "TTL tests passed!\n";
}

int main()
{
    KvStore kv(3);
    assert(kv.size()==0);
    kv.set("1","a");
    kv.set("2","b");
    kv.set("3","c");
    assert(kv.size()==3);
    auto t1 = kv.get("1");
    auto t2 = kv.get("4");
    assert(t1=="a");
    assert(t2==std::nullopt);
    kv.set("1","d");
    kv.get("2");
    kv.set("4","e");
    auto t3 = kv.get("3");
    assert(t3==std::nullopt);
    kv.del("1");
    auto t4 = kv.get("1");
    assert(t4==std::nullopt);

    KvStore kv2(0);
    kv2.set("1","a");
    auto t5 = kv2.get("1");
    assert(t5==std::nullopt);

    KvStore kv3(1);
    kv3.set("empty","");
    auto t6 = kv3.get("empty");
    assert(t6=="");

    test_ttl();
    std::cout << "all accepted\n";
    return 0;
}