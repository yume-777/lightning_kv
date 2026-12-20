#pragma once

#include "lightning/dispatcher.hpp"
#include "lightning/unique_fd.hpp"
#include "lightning/wal.hpp"
#include "lightning/worker_loop.hpp"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace lightning {

// 服务端启动配置（传给 ReactorServer 构造函数）
struct ServerConfig {
    std::uint16_t port = 6379;             // 监听端口（传 0 由内核自动分配空闲端口，start() 后写回）
    std::size_t kv_capacity = 100000;      // 总 KV 容量上限（均分给各分片）
    std::string wal_path = "";             // WAL 文件路径（空字符串表示关闭持久化）
    SyncMode sync_mode = SyncMode::kAlways;// WAL 刷盘策略（kAlways 强刷盘 / kNone 写页缓存）
    std::size_t num_workers = 4;           // 子 Reactor 工作线程数（0 自动兜底为 1）
    std::size_t num_shards = 64;           // 存储并发分片数（1 退化为单全局锁）
};

class ReactorServer {
public:
    explicit ReactorServer(ServerConfig config = {});
    ~ReactorServer();

    ReactorServer(const ReactorServer&) = delete;
    ReactorServer& operator=(const ReactorServer&) = delete;

    // 初始化 WAL 恢复、监听 socket、主 epoll 及全部 WorkerLoop，成功返回 true
    bool start();

    // 启动全部 Worker 线程并运行主线程 Accept 与定时过期清理循环；
    // 收到 stop() 后先停止并 join 全部 Worker 线程再返回
    void run();

    // 请求主事件循环退出（仅执行轻量原子写，可在信号处理函数或其他线程中安全调用）
    void stop();

    std::uint16_t port() const { return config_.port; }
    std::size_t num_workers() const { return config_.num_workers; }

private:
    static bool set_nonblocking(int fd);
    static void set_tcp_nodelay(int fd);

    void handle_accept();
    void stop_and_join_workers();

    ServerConfig config_;
    std::atomic<bool> stop_{false};
    UniqueFd listen_fd_;
    UniqueFd epoll_fd_;
    std::unique_ptr<Wal> wal_;        // 声明在 dispatcher_ 之前：先建后毁
    CommandDispatcher dispatcher_;    // 声明在 workers_ 之前：先建后毁
    std::vector<std::unique_ptr<WorkerLoop>> workers_;
    std::vector<std::thread> worker_threads_;
    std::size_t next_worker_ = 0;
};

} // namespace lightning
