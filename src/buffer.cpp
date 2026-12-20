#include "lightning/buffer.hpp"

#include <cstring>

namespace lightning {

Buffer::Buffer(std::size_t init_cap) : data_(init_cap) {}

std::size_t Buffer::readable_bytes() const {
    return write_idx_ - read_idx_;
}

std::size_t Buffer::writable_bytes() const {
    return data_.size() - write_idx_;
}

std::size_t Buffer::prependable_bytes() const {
    return read_idx_;
}

std::size_t Buffer::capacity() const {
    return data_.size();
}

const char* Buffer::readable_ptr() const {
    return data_.data() + read_idx_;
}

std::string_view Buffer::readable_view() const {
    return std::string_view{data_.data() + read_idx_,readable_bytes()};
}

// 追加 len 字节数据到缓冲区尾部
void Buffer::append(const char* data, std::size_t len) {
    if(!len)return;
    ensure_writable(len);
    std::memcpy(data_.data()+write_idx_,data,len);
    write_idx_ += len;
}

void Buffer::append(std::string_view sv) {
    append(sv.data(),sv.length());
}

// 推进读游标消费 n 字节；消费完毕时归零读写游标以便复用
void Buffer::consume(std::size_t n) {
    if(n<readable_bytes())read_idx_ += n;
    else 
    {
        read_idx_ = 0;
        write_idx_ = 0;
    }
}

// 清空缓冲区可读区间
void Buffer::clear() {
    read_idx_ = 0;
    write_idx_ = 0;
}

// 确保尾部至少有 len 字节可写空间：优先通过 memmove 将未读数据平移回头部复用，仍不足时扩容
void Buffer::ensure_writable(std::size_t len) {
    if(writable_bytes() >= len)return;
    if(prependable_bytes()+writable_bytes() >= len)
    {
        std::size_t readable = readable_bytes();
        if(readable>0)std::memmove(data_.data(),data_.data()+read_idx_,readable);
        read_idx_ = 0;
        write_idx_ = readable;
    }
    else
    {
        data_.resize(write_idx_+len);
    }
}

} // namespace lightning
