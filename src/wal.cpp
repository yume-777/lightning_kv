#include "lightning/wal.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <utility>
#include <vector>

namespace lightning {

namespace {

// 循环写入完整字节区间，自动处理短写与 EINTR 中断
bool write_all(int fd, const char* data, std::size_t len) {
    std::size_t total = 0;
    while(total < len)
    {
        ssize_t n = ::write(fd,data+total,len-total);
        if(n>0)
        {
            total += static_cast<std::size_t>(n);
        }
        else if(n==-1&&errno == EINTR)continue;
        else return false;
    }
    return true;
}

// 循环读取最多 len 字节，遇到 EOF 返回已读字节数，发生硬 I/O 错误返回 -1
ssize_t read_full(int fd, char* buf, std::size_t len) {
    std::size_t total = 0;
    while(total<len)
    {
        ssize_t n = ::read(fd,buf+total,len-total);
        if(n>0)
        {
            total += static_cast<std::size_t>(n);
        }
        else if(n==0) break;
        else
        {
            if(n==-1&&errno==EINTR)continue;
            else return -1;
        }
    }
    return static_cast<ssize_t>(total);
}

} // namespace

Wal::Wal(std::string path, SyncMode sync_mode)
    : path_(std::move(path)), sync_mode_(sync_mode) {}

// 计算标准 IEEE 802.3 CRC32 校验和（len == 0 时返回 0）
std::uint32_t Wal::crc32(const void* data, std::size_t len) {
    const auto* bytes = static_cast<const std::uint8_t*>(data);
    std::uint32_t crc = 0xFFFFFFFFu;
    for (std::size_t i = 0; i < len; ++i) {
        crc ^= bytes[i];
        for (int b = 0; b < 8; ++b) {
            crc = (crc & 1u) ? ((crc >> 1) ^ 0xEDB88320u) : (crc >> 1);
        }
    }
    return ~crc;
}

// 打开或创建 WAL 文件，并将写入偏移定位至文件末尾
bool Wal::open() {
    int raw = ::open(path_.c_str(), O_CREAT | O_RDWR, 0644);
    if(raw<0)return false;
    UniqueFd f(raw);
    if(::lseek(f.get(), 0, SEEK_END) == -1)return false;
    fd_ = std::move(f);
    return true;
}

// 调用 fdatasync 将内核页缓存中的日志数据刷入磁盘
bool Wal::sync() {
    if(!fd_.valid())return false;
    else return ::fdatasync(fd_.get()) == 0;
}

// 按 [crc32(4B)][len(4B)][payload] 格式拼装完整帧并追加写入，kAlways 模式下同步刷盘
bool Wal::append(std::string_view payload) {
    if(!fd_.valid() || payload.size() > kMaxRecordLen)return false;
    std::uint32_t crc = crc32(payload.data(),payload.size());
    std::uint32_t len = static_cast<std::uint32_t>(payload.size());
    std::vector<char> frame(8 + payload.size());
    std::memcpy(frame.data(), &crc, 4);
    std::memcpy(frame.data() + 4, &len, 4);
    if(!payload.empty())
    {
        std::memcpy(frame.data()+8,payload.data(), payload.size());
    }
    if(!write_all(fd_.get(),frame.data(),frame.size()))return false;
    if(sync_mode_ == SyncMode::kAlways)
    {
        if(!sync())return false;
    }
    return true;
}

// 从文件头逐帧读取并校验 CRC32，对每条完好记录回调 on_record；
// 遇到尾部残缺或校验失败帧时停止回放，使用 ftruncate 截断损坏尾部并重置偏移至干净末尾
ReplayResult Wal::replay(const std::function<void(std::string_view)>& on_record) {
    if(!fd_.valid())return ReplayResult{false,0,0};
    struct stat st{};
    if(::fstat(fd_.get(),&st) == -1)return ReplayResult{false,0,0};
    if(::lseek(fd_.get(), 0, SEEK_SET) == -1)return ReplayResult{false,0,0};
    off_t valid_offset = 0;
    std::size_t count = 0;
    while(true)
    {
        char hdr[8];
        ssize_t hr = read_full(fd_.get(),hdr,8);
        if(hr < 0)return ReplayResult{false,count,0};
        else if(hr == 0)break;
        else if(hr < 8)break;
        std::uint32_t crc = 0,len = 0;
        std::memcpy(&crc, hdr, 4);
        std::memcpy(&len, hdr + 4, 4);
        if(len > kMaxRecordLen)break;
        std::string payload(len, '\0');
        if(len > 0)
        {
            ssize_t br = read_full(fd_.get(), payload.data(), len);
            if(br < 0)return ReplayResult{false,count,0};
            if(static_cast<std::size_t>(br) < len) break;
        }
        if(crc32(payload.data(), payload.size()) != crc)break;
        on_record(payload);
        valid_offset += 8 + static_cast<off_t>(len);
        count++;
    }
    off_t file_size = st.st_size;
    std::size_t truncated = 0;
    if(valid_offset < file_size)
    {
        if(::ftruncate(fd_.get(), valid_offset) == -1)return ReplayResult{false,count,0};
        if(sync_mode_ == SyncMode::kAlways)sync();
        truncated = static_cast<std::size_t>(file_size - valid_offset);
        if(::lseek(fd_.get(), valid_offset, SEEK_SET) == -1)return ReplayResult{false,count,0};
    }
    return ReplayResult{true,count,truncated};
}

} // namespace lightning
