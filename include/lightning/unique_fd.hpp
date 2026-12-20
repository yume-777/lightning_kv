#pragma once

#include <unistd.h> // ::close

namespace lightning {

// 基于 RAII 管理 Linux 文件描述符，禁止拷贝并支持移动语义
class UniqueFd {
public:
    UniqueFd() = default;
    explicit UniqueFd(int fd) noexcept : fd_(fd) {}
    ~UniqueFd() {
        reset();
    }

    UniqueFd(const UniqueFd&) = delete;
    UniqueFd& operator=(const UniqueFd&) = delete;

    UniqueFd(UniqueFd&& other) noexcept :fd_(other.fd_) {
        other.fd_ = -1;
    }

    UniqueFd& operator=(UniqueFd&& other) noexcept {
        if(&other == this)return *this;
        if(fd_>=0)::close(fd_);
        fd_ = other.fd_;
        other.fd_ = -1;
        return *this;
    }

    // 返回底层文件描述符（无效时为 -1）
    int get() const noexcept {
        return fd_;
    }

    // 判断当前是否持有有效文件描述符
    bool valid() const noexcept {
        return fd_>=0; 
    }

    // 关闭旧描述符并接管 new_fd（默认置为无效）
    void reset(int new_fd = -1) noexcept {
        if(new_fd == fd_)return;
        if(fd_ >= 0)::close(fd_);
        fd_ = new_fd;
    }

    // 释放所有权并返回原描述符，不关闭底层句柄
    int release() noexcept {
        if(fd_<0)return -1;
        int tmp = fd_;
        fd_ = -1;
        return tmp;
    }

private:
    int fd_ = -1;
};

} // namespace lightning
