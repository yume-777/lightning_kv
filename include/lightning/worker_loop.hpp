#pragma once

#include "lightning/buffer.hpp"
#include "lightning/dispatcher.hpp"
#include "lightning/unique_fd.hpp"

#include <atomic>
#include <cstdint>
#include <mutex>
#include <unordered_map>
#include <vector>

namespace lightning {

class WorkerLoop {
public:
    explicit WorkerLoop(CommandDispatcher& dispatcher);
    ~WorkerLoop() = default;

    WorkerLoop(const WorkerLoop&) = delete;
    WorkerLoop& operator=(const WorkerLoop&) = delete;

    // 初始化本 Worker 私有的 epoll 与唤醒用 eventfd，并将 wakeup_fd_ 注册进 epoll；失败返回 false
    bool init();

    // 在工作线程中运行事件循环，直到收到 stop() 请求后退出
    void run();

    // 跨线程安全地请求本 Worker 尽快退出事件循环（可立即唤醒阻塞中的 epoll_wait）
    void stop();

    // 跨线程安全地向本 Worker 投递新连接并触发唤醒（不直接操作 conns_）
    void enqueue_fd(UniqueFd fd);

private:
    struct Connection {
        UniqueFd fd;
        Buffer in_buf;
        Buffer out_buf;
        bool writing = false;
    };

    void wake();
    void handle_wakeup();
    bool update_events(int fd, std::uint32_t events);
    bool handle_read(int fd);
    bool flush_write(Connection& conn);
    void close_conn(int fd);

    CommandDispatcher& dispatcher_;
    std::atomic<bool> stop_{false};
    UniqueFd epoll_fd_;
    UniqueFd wakeup_fd_;

    std::mutex pending_mtx_;
    std::vector<UniqueFd> pending_fds_;

    // 仅由本 Worker 所在线程独占访问，全程无锁；
    // 声明在 epoll_fd_ 之后，保证析构时先关闭所有客户端连接，再关闭 epoll_fd_。
    std::unordered_map<int, Connection> conns_;
};

} // namespace lightning
