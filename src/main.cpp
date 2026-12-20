#include "lightning/reactor_server.hpp"

#include <csignal>
#include <cstdint>
#include <iostream>
#include <string>
#include <charconv>
#include <string_view>
#include <optional>

namespace {

lightning::ReactorServer* g_server = nullptr;

// 收到 SIGINT / SIGTERM 时通知服务端主循环优雅退出
void handle_signal(int /*sig*/) {
    if (g_server != nullptr) {
        g_server->stop();
    }
}

// 打印服务端命令行参数用法
void print_usage(const char* prog)
{
    std::cerr << "Usage: " << prog << " [port 1-65535] [wal_path|-] [num_workers 1-64] [num_shards 1-1024] [sync:always|none]\n";
}

// 解析命令行整数参数并校验是否落在闭区间 [low, high] 内
bool parse_range(const char* argv,int64_t low,int64_t high,int64_t &result)
{
    std::string_view arg(argv);
    std::int64_t out = 0;
    auto [ptr,err] = std::from_chars(arg.data(),arg.data()+arg.size(),out);
    if(ptr != arg.data()+arg.size() || err != std::errc{})
    {
        return false;
    }
    if(out < low || out > high)return false;
    result = out;
    return true;
}

} // namespace


// 服务端入口：解析可选命令行参数（端口、WAL 路径、Worker 数、分片数、刷盘策略），
// 注册退出信号处理函数并启动 Multi-Reactor 事件循环
int main(int argc, char* argv[]) {
    std::uint16_t port = 6379;
    if(argc >= 2)
    {
        int64_t out = 0;
        if(!parse_range(argv[1],1,65535,out))
        {
            print_usage(argv[0]);
            return 1;
        }
        port = static_cast<std::uint16_t>(out);
    }
    lightning::ServerConfig cfg;
    cfg.port = port;
    if(argc >= 3 && std::string_view(argv[2]) != "-")
    {
        cfg.wal_path = argv[2];
    }
    if(argc >= 4)
    {
        int64_t out = 0;
        if(!parse_range(argv[3],1,64,out))
        {
            print_usage(argv[0]);
            return 1;
        }
        cfg.num_workers = static_cast<std::size_t>(out);
    }
    if(argc >= 5)
    {
        int64_t out = 0;
        if(!parse_range(argv[4],1,1024,out))
        {
            print_usage(argv[0]);
            return 1;
        }
        cfg.num_shards = static_cast<std::size_t>(out);
    }
    if(argc >= 6)
    {
        auto str = std::string_view(argv[5]);
        if(str=="always")cfg.sync_mode = lightning::SyncMode::kAlways;
        else if(str=="none")cfg.sync_mode = lightning::SyncMode::kNone;
        else 
        {
            print_usage(argv[0]);
            return 1;
        }
    }
    lightning::ReactorServer server(cfg);
    g_server = &server;
    ::signal(SIGINT, handle_signal);
    ::signal(SIGTERM, handle_signal);
    if(!server.start())
    {
        g_server = nullptr;
        std::cerr << "Failed to start server on port " << port << "\n";
        return 1;
    }
    std::cout << "lightning_server listening on port " << server.port()
          << " (workers=" << server.num_workers()
          << ", shards=" << cfg.num_shards
          << ", wal=" << (cfg.wal_path.empty()
                              ? "off"
                              : (cfg.sync_mode == lightning::SyncMode::kAlways ? "always" : "none"))
          << ")...\n";
    server.run();
    g_server = nullptr;
    std::cout << "lightning_server stopped cleanly.\n";
    return 0;
}
