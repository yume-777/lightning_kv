#include "lightning/worker_loop.hpp"
#include "lightning/resp.hpp"

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

namespace lightning {

// 构造子 Reactor 工作循环并绑定共享命令分发器
WorkerLoop::WorkerLoop(CommandDispatcher& dispatcher) : dispatcher_(dispatcher) {}

// 创建本 Worker 私有的 epoll 实例与非阻塞 eventfd，并将 wakeup_fd_ 注册为可读监听
bool WorkerLoop::init() {
    UniqueFd ep(::epoll_create1(EPOLL_CLOEXEC));
    if(!ep.valid())return false;
    UniqueFd ev(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    if(!ev.valid())return false;
    epoll_event event{};
    event.events = EPOLLIN;
    event.data.fd = ev.get();
    if (::epoll_ctl(ep.get(), EPOLL_CTL_ADD, ev.get(), &event) != 0) return false;
    epoll_fd_ = std::move(ep);
    wakeup_fd_ = std::move(ev);
    return true;
}

// 向 wakeup_fd_ 写入 1 唤醒可能阻塞在 epoll_wait 中的本 Worker（线程安全）
void WorkerLoop::wake() {
    if(!wakeup_fd_.valid())return;
    std::uint64_t one = 1;
    while(true)
    {
        ssize_t result = ::write(wakeup_fd_.get(),&one,sizeof(one));
        if(result >= 0)return;
        else if(result < 0 && errno == EINTR)continue;
        else return;
    }
}

// 跨线程安全地标记退出状态并唤醒事件循环
void WorkerLoop::stop() {
    stop_ = true;
    wake();
}

// 跨线程安全地将新连接放入待接管队列并触发唤醒（在锁外唤醒，不触碰 conns_）
void WorkerLoop::enqueue_fd(UniqueFd fd) {
    if(!fd.valid())return;

    {
        std::lock_guard<std::mutex> lock(pending_mtx_);
        pending_fds_.push_back(std::move(fd));
    }
    wake();
}

// 处理跨线程唤醒事件并接管新连接：
// 先排空 wakeup_fd_ 防止 LT 水平触发空转，再加锁 swap 取走 pending_fds_（避免丢失唤醒），
// 最后在锁外批量注册进私有 epoll 并写入零锁连接表 conns_
void WorkerLoop::handle_wakeup() {
    std::uint64_t cnt = 0;
    while(true)
    {
        ssize_t n = ::read(wakeup_fd_.get(), &cnt, sizeof(cnt));
        if(n > 0) continue;
        else if(n < 0 && errno == EINTR)continue;
        else break;
    }

    std::vector<UniqueFd> batch;
    {
        std::lock_guard<std::mutex> lock(pending_mtx_);
        pending_fds_.swap(batch);
    }
    for(auto &fd : batch)
    {
        epoll_event ev{};
        int raw_fd = fd.get();
        ev.events = EPOLLIN;
        ev.data.fd = raw_fd;
        int ok = ::epoll_ctl(epoll_fd_.get(),EPOLL_CTL_ADD,raw_fd,&ev);
        if(ok != 0)continue;
        conns_[raw_fd].fd = std::move(fd);
    }

}

// Worker 主事件循环：阻塞等待私有 epoll 事件，分别处理跨线程唤醒与客户端连接读写/错误事件，直至 stop_ 置位
void WorkerLoop::run() {
    constexpr int kMaxEvents = 64;
    epoll_event events[kMaxEvents];
    while(!stop_.load())
    {
        int n = ::epoll_wait(epoll_fd_.get(), events, kMaxEvents, -1);
        if (n < 0) 
        {
            if (errno == EINTR) continue;
            else break;
        }
        for(int i=0;i<n;i++)
        {
            int fd = events[i].data.fd;
            if(fd == wakeup_fd_.get())handle_wakeup();
            else
            {
                if(events[i].events & (EPOLLERR | EPOLLHUP))
                {
                    close_conn(fd);
                    continue;
                }
                else if(events[i].events & EPOLLIN)
                {
                    bool ok = handle_read(fd);
                    if(ok == false)continue;
                }
                if(events[i].events & EPOLLOUT)
                {
                    auto it = conns_.find(fd);
                    if(it != conns_.end())
                    {
                        bool ok = flush_write(it->second);
                        if(!ok)close_conn(fd);
                    }
                }
            }
            
        }
    }
}

// 更新连接在私有 epoll 中的监听事件掩码
bool WorkerLoop::update_events(int fd, std::uint32_t events) {
    epoll_event ev{};
    ev.events = events;
    ev.data.fd = fd;
    return ::epoll_ctl(epoll_fd_.get(), EPOLL_CTL_MOD, fd, &ev) == 0;
}

// 处理客户端可读事件：非阻塞读入输入缓冲，循环增量解析 RESP2 并分发命令，随后尝试写出响应；连接关闭返回 false
bool WorkerLoop::handle_read(int fd) {
    auto it = conns_.find(fd);
    if (it == conns_.end()) return false;
    Connection& conn = it->second;
    char tmp[4096];
    while (true) {
        ssize_t n = ::read(fd, tmp, sizeof(tmp));
        if (n > 0) {
            conn.in_buf.append(tmp, static_cast<std::size_t>(n));
        } else if (n == 0) {
            close_conn(fd);
            return false;
        } else {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            else if (errno == EINTR)
                continue;
            else {
                close_conn(fd);
                return false;
            }
        }
    }

    while (conn.in_buf.readable_bytes() > 0) {
        auto res = parse_command(conn.in_buf.readable_view());
        if (res.status == ParseStatus::kIncomplete)
            break;
        else if (res.status == ParseStatus::kError) {
            close_conn(fd);
            return false;
        } else if (res.status == ParseStatus::kOk) {
            if (!res.args.empty()) {
                dispatcher_.dispatch(res.args, conn.out_buf);
            }
            conn.in_buf.consume(res.consumed);
        }
    }
    if (conn.out_buf.readable_bytes() > 0) {
        if (!flush_write(conn)) {
            close_conn(fd);
            return false;
        }
    }
    return true;
}

// 非阻塞写出发送缓冲：写遇 EAGAIN 时动态开启 EPOLLOUT 等待下次可写，写空后立即摘除 EPOLLOUT 防止 LT 空转
bool WorkerLoop::flush_write(Connection& conn) {
    while (conn.out_buf.readable_bytes() > 0) {
        ssize_t n = ::write(conn.fd.get(), conn.out_buf.readable_ptr(), conn.out_buf.readable_bytes());
        if (n > 0) {
            conn.out_buf.consume(static_cast<std::size_t>(n));
        } else if (n == 0)
            break;
        else if (n < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
                break;
            else if (errno == EINTR)
                continue;
            else {
                return false;
            }
        }
    }
    if (conn.out_buf.readable_bytes() > 0) {
        if (!conn.writing) {
            update_events(conn.fd.get(), EPOLLIN | EPOLLOUT);
            conn.writing = true;
        }
    } else {
        if (conn.writing) {
            update_events(conn.fd.get(), EPOLLIN);
            conn.writing = false;
        }
    }
    return true;
}

// 从私有 epoll 摘除并销毁客户端连接对象
void WorkerLoop::close_conn(int fd) {
    ::epoll_ctl(epoll_fd_.get(), EPOLL_CTL_DEL, fd, nullptr);
    conns_.erase(fd);
}

} // namespace lightning
