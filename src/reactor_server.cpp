#include "lightning/reactor_server.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <csignal>
#include <iostream>
#include <utility>

namespace lightning {

// 根据配置初始化服务端，按需创建 WAL 与分片命令分发器（num_workers 为 0 时兜底修正为 1）
ReactorServer::ReactorServer(ServerConfig config)
    : config_(std::move(config)),
      wal_(config_.wal_path.empty() ? nullptr
                                    : std::make_unique<Wal>(config_.wal_path, config_.sync_mode)),
      dispatcher_(config_.kv_capacity, wal_.get(), config_.num_shards) {
    if(config_.num_workers == 0)config_.num_workers = 1;
}

// 析构时确保先停止并回收全部 Worker 线程，避免成员逆序析构出现悬空引用
ReactorServer::~ReactorServer() {
    stop();
    stop_and_join_workers();
}

// 将文件描述符设置为非阻塞模式
bool ReactorServer::set_nonblocking(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) return false;
    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

// 开启连接低延迟发送选项
void ReactorServer::set_tcp_nodelay(int fd) {
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

// 服务端启动初始化：依次完成 WAL 回放恢复、监听 socket 绑定（支持 port == 0 随机端口回写）、
// 主 epoll 创建以及全部 WorkerLoop 初始化，全部成功后原子提交内部句柄
bool ReactorServer::start() {
    if (wal_ != nullptr) {
        if (!wal_->open()) return false;
        auto rep = dispatcher_.recover_from_wal();
        if (!rep.ok) return false;
        std::cout << "Recovered " << rep.records << " records (truncated " << rep.truncated_bytes
                  << " bytes) from WAL.\n";
    }
    ::signal(SIGPIPE, SIG_IGN);
    UniqueFd s(::socket(AF_INET, SOCK_STREAM, 0));
    if (!s.valid()) return false;
    int one = 1;
    ::setsockopt(s.get(), SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    if (!set_nonblocking(s.get())) return false;
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = ::htonl(INADDR_ANY);
    addr.sin_port = ::htons(config_.port);
    if (::bind(s.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) return false;
    if (config_.port == 0) {
        sockaddr_in bound{};
        socklen_t len = sizeof(bound);
        if (::getsockname(s.get(), reinterpret_cast<sockaddr*>(&bound), &len) == 0) {
            config_.port = ::ntohs(bound.sin_port);
        }
    }
    if (::listen(s.get(), SOMAXCONN) != 0) return false;
    UniqueFd ep(::epoll_create1(EPOLL_CLOEXEC));
    if (!ep.valid()) return false;
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = s.get();
    if (::epoll_ctl(ep.get(), EPOLL_CTL_ADD, s.get(), &ev) != 0) return false;

    // 初始化全部子 Reactor 工作循环
    std::vector<std::unique_ptr<WorkerLoop>> workers;
    workers.reserve(config_.num_workers);
    for(std::size_t i=0;i<config_.num_workers;i++)
    {
        auto worker = std::make_unique<WorkerLoop>(dispatcher_);
        if(!worker->init())return false;
        workers.push_back(std::move(worker));
    }

    workers_ = std::move(workers);
    listen_fd_ = std::move(s);
    epoll_fd_ = std::move(ep);
    return true;
}

// 标记主事件循环退出（原子操作，可从信号处理函数安全调用）
void ReactorServer::stop() {
    stop_.store(true);
}

// 幂等地通知全部 Worker 停止并逐个 join 回收工作线程
void ReactorServer::stop_and_join_workers() {
    for(const auto& work:workers_)
    {
        work->stop();
    }
    for(auto& worker_thread:worker_threads_)
    {
        if(worker_thread.joinable())
        {
            worker_thread.join();
        }
    }
    worker_threads_.clear();
}

// 启动全部 Worker 线程并进入主线程循环：每 100ms 周期性清理过期键并接入新连接，退出前优雅回收所有 Worker
void ReactorServer::run() {
    constexpr int kMaxEvents = 64;
    epoll_event events[kMaxEvents];

    worker_threads_.reserve(workers_.size());
    for(auto & worker:workers_)
    {
        WorkerLoop* w = worker.get();
        worker_threads_.emplace_back([w](){w->run();});
    }

    while (!stop_.load()) {
        int n = ::epoll_wait(epoll_fd_.get(), events, kMaxEvents, 100);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            } else {
                break;
            }
        }
        dispatcher_.purge_expired();
        for (int i = 0; i < n; i++) {
            int fd = events[i].data.fd;
            if (fd == listen_fd_.get()) {
                handle_accept();
            }
        }
    }
    stop_and_join_workers();

}

// 持续 accept 当前队列中的全部新连接直至 EAGAIN，配置非阻塞后按轮询投递给各 WorkerLoop 接管
void ReactorServer::handle_accept() {
    if(workers_.size() == 0)return;
    while (true) {
        int raw_fd = ::accept(listen_fd_.get(), nullptr, nullptr);
        if (raw_fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            else if (errno == EINTR)
                continue;
            else
                break;
        }
        UniqueFd cfd(raw_fd);
        if (!set_nonblocking(cfd.get())) continue;
        set_tcp_nodelay(cfd.get());
        workers_[next_worker_]->enqueue_fd(std::move(cfd));
        next_worker_ = (next_worker_+1) % workers_.size();
    }
}

} // namespace lightning
