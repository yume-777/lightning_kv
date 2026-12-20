#include "lightning/buffer.hpp"
#include "lightning/unique_fd.hpp"

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <string>
#include <string_view>
#include <unistd.h>
#include <utility>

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

bool is_fd_open(int fd) {
    errno = 0;
    return ::fcntl(fd, F_GETFD) != -1;
}

int open_dev_null() {
    int fd = ::open("/dev/null", O_RDONLY);
    CHECK(fd >= 0);
    return fd;
}

void test_unique_fd() {
    // 1. 默认构造
    {
        UniqueFd empty;
        CHECK(!empty.valid());
        CHECK(empty.get() == -1);
        CHECK(empty.release() == -1);
    }

    // 2. 托管有效 FD，离开作用域自动关闭
    int scoped_raw = -1;
    {
        UniqueFd u(open_dev_null());
        scoped_raw = u.get();
        CHECK(u.valid());
        CHECK(is_fd_open(scoped_raw));
    }
    CHECK(!is_fd_open(scoped_raw));
    CHECK(errno == EBADF);

    // 3. 移动构造：所有权转移，原对象变空且不关闭 FD
    int raw1 = -1;
    {
        UniqueFd a(open_dev_null());
        raw1 = a.get();
        CHECK(is_fd_open(raw1));

        UniqueFd b = std::move(a);
        CHECK(!a.valid());
        CHECK(a.get() == -1);
        CHECK(b.valid());
        CHECK(b.get() == raw1);
        CHECK(is_fd_open(raw1));
    }
    CHECK(!is_fd_open(raw1));

    // 4. 移动赋值：先关闭旧 FD，再接管新 FD；以及防自移动赋值 & 防自 reset
    int old_raw = -1;
    int new_raw = -1;
    {
        UniqueFd u1(open_dev_null());
        UniqueFd u2(open_dev_null());
        old_raw = u1.get();
        new_raw = u2.get();
        CHECK(old_raw != new_raw);
        CHECK(is_fd_open(old_raw));
        CHECK(is_fd_open(new_raw));

        u1 = std::move(u2);
        CHECK(!is_fd_open(old_raw)); // 旧 FD 必须已释放
        CHECK(u1.get() == new_raw);
        CHECK(is_fd_open(new_raw));
        CHECK(!u2.valid());

        // 防自移动赋值（通过引用绕过编译期 -Wself-move 警告，实测运行期守卫）
        UniqueFd& alias = u1;
        u1 = std::move(alias);
        CHECK(u1.get() == new_raw);
        CHECK(is_fd_open(new_raw));

        // 防自 reset
        u1.reset(new_raw);
        CHECK(u1.get() == new_raw);
        CHECK(is_fd_open(new_raw));

        // 主动 reset() 提前关闭
        u1.reset();
        CHECK(!u1.valid());
        CHECK(!is_fd_open(new_raw));
    }

    // 5. release()：放弃所有权但绝不关闭 FD
    int released_raw = -1;
    {
        UniqueFd u(open_dev_null());
        int expected = u.get();
        released_raw = u.release();
        CHECK(released_raw == expected);
        CHECK(!u.valid());
        CHECK(u.get() == -1);
    }
    CHECK(is_fd_open(released_raw)); // 离开作用域后仍应保持打开
    CHECK(::close(released_raw) == 0);
    CHECK(!is_fd_open(released_raw));

    std::cout << "UniqueFd tests passed!\n";
}

void test_buffer() {
    // 1. 初始状态 + 空 append（含 nullptr + len=0，专测 UBSan）
    Buffer buf(16);
    CHECK(buf.capacity() == 16);
    CHECK(buf.readable_bytes() == 0);
    CHECK(buf.writable_bytes() == 16);
    CHECK(buf.prependable_bytes() == 0);
    CHECK(buf.readable_view().empty());

    buf.append(nullptr, 0);
    buf.append(std::string_view{});
    CHECK(buf.readable_bytes() == 0);

    // 2. 追加 + 零拷贝视图 + 部分 O(1) 消费
    buf.append("SET a 1\r\nGET ");
    CHECK(buf.readable_bytes() == 13);
    CHECK(buf.writable_bytes() == 3);
    CHECK(buf.readable_view() == "SET a 1\r\nGET ");
    CHECK(std::memcmp(buf.readable_ptr(), "SET", 3) == 0);

    buf.consume(9);
    CHECK(buf.readable_bytes() == 4);
    CHECK(buf.prependable_bytes() == 9);
    CHECK(buf.writable_bytes() == 3);
    CHECK(buf.readable_view() == "GET ");

    // 3. 触发平移复用而不扩容（尾部 3B 不够，但左边 9B + 右边 3B >= 8B）
    buf.append("a\r\nPING\r");
    CHECK(buf.capacity() == 16); // 未触发扩容！
    CHECK(buf.prependable_bytes() == 0);
    CHECK(buf.readable_bytes() == 12);
    CHECK(buf.readable_view() == "GET a\r\nPING\r");

    // 4. 专门测试内存区间重叠的 memmove 平移：[3, 13) -> [0, 10)
    {
        Buffer ov(16);
        ov.append("0123456789abc"); // 13B
        ov.consume(3);              // read=3, write=13, readable=10
        CHECK(ov.readable_view() == "3456789abc");
        ov.append("DEFG");          // 4B > writable(3B), 但 prepend(3)+writable(3)=6 >= 4
        CHECK(ov.capacity() == 16);
        CHECK(ov.readable_view() == "3456789abcDEFG");
    }

    // 5. 总空间不足触发真正扩容
    std::string big(100, 'Z');
    buf.append(big);
    CHECK(buf.capacity() >= 112);
    CHECK(buf.readable_bytes() == 112);
    CHECK(buf.readable_view() == std::string("GET a\r\nPING\r") + big);

    // 6. 消费超量自动归零 + clear 保留容量
    std::size_t cap_after_grow = buf.capacity();
    buf.consume(9999);
    CHECK(buf.readable_bytes() == 0);
    CHECK(buf.prependable_bytes() == 0);
    CHECK(buf.writable_bytes() == cap_after_grow);

    buf.append("temp");
    CHECK(buf.readable_bytes() == 4);
    buf.clear();
    CHECK(buf.readable_bytes() == 0);
    CHECK(buf.prependable_bytes() == 0);
    CHECK(buf.capacity() == cap_after_grow);

    // 7. 零初始容量 + 二进制含 '\0' 字节安全测试
    {
        Buffer zero(0);
        zero.append(nullptr, 0);
        CHECK(zero.readable_view().empty());

        const char bin[] = {'a', '\0', 'b', '\0', 'c'};
        zero.append(bin, sizeof(bin));
        CHECK(zero.readable_bytes() == 5);
        CHECK(zero.readable_view() == std::string_view(bin, sizeof(bin)));
    }

    std::cout << "Buffer tests passed!\n";
}

} // namespace

int main() {
    test_unique_fd();
    test_buffer();
    std::cout << "All Stage 2A tests accepted!\n";
    return 0;
}
