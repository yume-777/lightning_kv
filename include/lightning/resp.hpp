#pragma once

#include "lightning/buffer.hpp"

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

namespace lightning {

enum class ParseStatus {
    kOk,          // 成功拆出一条完整命令（或需要跳过的一整行空行）
    kIncomplete,  // 半包：字节尚未收齐，保持 Buffer 原样等待后续数据
    kError,       // 协议语法非法：调用方应报错或关闭连接
};

struct ParseResult {
    ParseStatus status = ParseStatus::kIncomplete;
    std::vector<std::string_view> args;  // 零拷贝切片，指向输入 Buffer（消费 Buffer 前有效）
    std::size_t consumed = 0;            // kOk 时本条命令占用的总字节数
};

// 从可读字节流 data 头部尝试拆出 1 条命令（返回 ParseResult，args 为命令名及参数切片，如 ["SET", "a", "1"]）：
// - data 为空返回 kIncomplete
// - data[0] == '*' 按标准 RESP2 数组协议 ("*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n") 解析
// - 其他首字符按纯文本命令行解析（兼容 nc 手敲命令，如 "PING\r\n"、"SET a 1\n"）
ParseResult parse_command(std::string_view data);

// ---------- RESP2 响应编码器（直接追加到输出 Buffer） ----------

// 简单字符串：+<s>\r\n，例如 "+OK\r\n"、"+PONG\r\n"
void encode_simple_string(Buffer& out, std::string_view s);

// 错误消息：-<msg>\r\n，例如 "-ERR unknown command\r\n"
void encode_error(Buffer& out, std::string_view msg);

// 整数：:<val>\r\n，例如 ":1\r\n"、":0\r\n"、":-5\r\n"
void encode_integer(Buffer& out, std::int64_t val);

// 批量字符串：$<len>\r\n<s>\r\n，例如 "$5\r\nalice\r\n"；空串为 "$0\r\n\r\n"
void encode_bulk_string(Buffer& out, std::string_view s);

// 空值（键不存在时返回）：$-1\r\n
void encode_null(Buffer& out);

// 数组头：*<count>\r\n，例如 "*2\r\n"；空列表为 "*0\r\n"
void encode_array_header(Buffer& out, std::size_t count);

} // namespace lightning
