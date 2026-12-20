#pragma once

#include <cstddef>
#include <string_view>
#include <vector>

namespace lightning {

// 双游标字节缓冲区：通过读写游标实现 O(1) 消费与原地平移复用，减少扩容与拷贝
class Buffer {
public:
    explicit Buffer(std::size_t init_cap = 4096);

    // 返回当前可读字节数、尾部可写空间、头部已消费空间及总容量
    std::size_t readable_bytes() const;
    std::size_t writable_bytes() const;
    std::size_t prependable_bytes() const;
    std::size_t capacity() const;

    // 获取可读数据的只读指针或零拷贝视图
    const char* readable_ptr() const;
    std::string_view readable_view() const;

    // 向缓冲区尾部追加字节数据（空间不足时先原地复用头部空间，必要时扩容）
    void append(const char* data, std::size_t len);
    void append(std::string_view sv);

    // 推进读游标消费 n 字节；读空后自动归零读写游标
    void consume(std::size_t n);
    // 清空可读内容并重置读写游标
    void clear();

private:
    // 确保尾部至少有 len 字节可写空间
    void ensure_writable(std::size_t len);

    std::vector<char> data_;
    std::size_t read_idx_ = 0;
    std::size_t write_idx_ = 0;
};

} // namespace lightning
