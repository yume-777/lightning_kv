#pragma once

#include "lightning/unique_fd.hpp"

#include <cstddef>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>

namespace lightning {

enum class SyncMode {
    kAlways, // 每条 append 后立即调用 fdatasync 落盘，抗掉电丢数据
    kNone,   // 仅写入 OS Page Cache，不主动 fdatasync，抗进程崩溃
};

struct ReplayResult {
    bool ok = false;                 // I/O 是否正常完成（即使截断了残缺坏尾，成功恢复后 ok 也为 true）
    std::size_t records = 0;         // 成功校验并回放的完整记录条数
    std::size_t truncated_bytes = 0; // 因尾部残缺或 CRC 校验失败被 ftruncate 截断的字节数
};

class Wal {
public:
    static constexpr std::uint32_t kMaxRecordLen = 64 * 1024 * 1024; // 64 MB 单条上限，防损坏 len 触发 OOM

    explicit Wal(std::string path, SyncMode sync_mode = SyncMode::kAlways);
    ~Wal() = default;

    Wal(const Wal&) = delete;
    Wal& operator=(const Wal&) = delete;

    // 打开或创建 WAL 文件，并将文件偏移定位到末尾
    bool open();

    // 追加一条二进制安全记录，按 [crc32(4B)][len(4B)][payload] 帧格式落盘
    // payload 格式：任意字节序列（长度上限 kMaxRecordLen），由上层自行决定编码（本项目为 RESP2 命令）
    bool append(std::string_view payload);

    // 从头逐帧读取并校验 CRC32，对每条完好记录调用 on_record(payload_view)（视图仅在单次回调内有效）；
    // 若尾部存在半截/损坏记录则自动 ftruncate 截断至最后一条完好记录处，并将文件偏移定位到干净末尾
    ReplayResult replay(const std::function<void(std::string_view)>& on_record);

    // 手动触发一次 fdatasync 落盘
    bool sync();

    bool is_open() const noexcept { return fd_.valid(); }
    const std::string& path() const noexcept { return path_; }

    // 标准 IEEE 802.3 CRC32 计算（多项式 0xEDB88320）
    static std::uint32_t crc32(const void* data, std::size_t len);

private:
    std::string path_;
    SyncMode sync_mode_;
    UniqueFd fd_;
};

} // namespace lightning
