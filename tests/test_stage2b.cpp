#include "lightning/buffer.hpp"
#include "lightning/resp.hpp"

#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

using namespace lightning;

#define CHECK(cond)                                                               \
    do {                                                                          \
        if (!(cond)) {                                                            \
            std::cerr << "CHECK failed at line " << __LINE__ << ": " #cond "\n";  \
            std::exit(1);                                                         \
        }                                                                         \
    } while (0)

namespace {

void test_encoder() {
    Buffer out;

    encode_simple_string(out, "OK");
    CHECK(out.readable_view() == "+OK\r\n");
    out.clear();

    encode_error(out, "ERR unknown command");
    CHECK(out.readable_view() == "-ERR unknown command\r\n");
    out.clear();

    encode_integer(out, 0);
    encode_integer(out, 42);
    encode_integer(out, -99);
    encode_integer(out, std::numeric_limits<std::int64_t>::min());
    CHECK(out.readable_view() == ":0\r\n:42\r\n:-99\r\n:-9223372036854775808\r\n");
    out.clear();

    encode_bulk_string(out, "alice");
    CHECK(out.readable_view() == "$5\r\nalice\r\n");
    out.clear();

    encode_bulk_string(out, "");
    CHECK(out.readable_view() == "$0\r\n\r\n");
    out.clear();

    // 二进制安全：包含 \r\n 和 \0
    const std::string bin("a\r\n\0b", 5);
    encode_bulk_string(out, bin);
    CHECK(out.readable_view() == std::string("$5\r\na\r\n\0b\r\n", 11));
    out.clear();

    encode_null(out);
    CHECK(out.readable_view() == "$-1\r\n");
    out.clear();

    encode_array_header(out, 0);
    encode_array_header(out, 3);
    CHECK(out.readable_view() == "*0\r\n*3\r\n");

    std::cout << "RESP encoder tests passed!\n";
}

void test_parser_resp() {
    // 1. 空输入 -> 半包
    {
        auto r = parse_command("");
        CHECK(r.status == ParseStatus::kIncomplete);
    }

    // 2. 标准 RESP2 命令 + 含 \r\n、\0 与空串的二进制安全
    {
        const std::string bin_val("hi\r\n\0bye", 8);
        std::string wire = "*4\r\n$3\r\nSET\r\n$3\r\nkey\r\n$8\r\n" + bin_val + "\r\n$0\r\n\r\n";
        auto r = parse_command(wire);
        CHECK(r.status == ParseStatus::kOk);
        CHECK(r.consumed == wire.size());
        CHECK(r.args.size() == 4);
        CHECK(r.args[0] == "SET");
        CHECK(r.args[1] == "key");
        CHECK(r.args[2] == bin_val);
        CHECK(r.args[3].empty());
    }

    // 3. 极端逐字节拆包 + 多命令连续喂入（联测 Buffer）
    {
        const std::string cmd1 = "*3\r\n$3\r\nSET\r\n$3\r\nmsg\r\n$7\r\nhi\r\nbye\r\n";
        const std::string cmd2 = "*2\r\n$3\r\nGET\r\n$3\r\nmsg\r\n";
        const std::string cmd3 = "*1\r\n$4\r\nPING\r\n";
        const std::string stream = cmd1 + cmd2 + cmd3;

        Buffer buf(16); // 小容量顺便压测 Buffer 平移与扩容
        std::vector<std::vector<std::string>> parsed;

        for (char c : stream) {
            buf.append(&c, 1);
            auto r = parse_command(buf.readable_view());
            CHECK(r.status != ParseStatus::kError);
            if (r.status == ParseStatus::kOk) {
                std::vector<std::string> copy;
                for (auto sv : r.args) {
                    copy.emplace_back(sv);
                }
                parsed.push_back(std::move(copy));
                buf.consume(r.consumed);
            }
        }

        CHECK(buf.readable_bytes() == 0);
        CHECK(parsed.size() == 3);
        CHECK((parsed[0] == std::vector<std::string>{"SET", "msg", "hi\r\nbye"}));
        CHECK((parsed[1] == std::vector<std::string>{"GET", "msg"}));
        CHECK((parsed[2] == std::vector<std::string>{"PING"}));
    }

    // 4. 一次粘包多条完整命令 + 尾部半包（Pipeline 场景）
    {
        Buffer buf;
        buf.append("*1\r\n$4\r\nPING\r\n"
                   "*2\r\n$3\r\nGET\r\n$1\r\na\r\n"
                   "*2\r\n$3\r\nDEL\r\n$1\r\n"); // 第 3 条少最后 3 字节 "a\r\n"

        std::vector<std::vector<std::string>> parsed;
        while (true) {
            auto r = parse_command(buf.readable_view());
            if (r.status == ParseStatus::kOk) {
                std::vector<std::string> copy;
                for (auto sv : r.args) copy.emplace_back(sv);
                parsed.push_back(std::move(copy));
                buf.consume(r.consumed);
            } else {
                CHECK(r.status == ParseStatus::kIncomplete);
                break;
            }
        }
        CHECK(parsed.size() == 2);
        CHECK((parsed[0] == std::vector<std::string>{"PING"}));
        CHECK((parsed[1] == std::vector<std::string>{"GET", "a"}));
        CHECK(buf.readable_bytes() > 0);

        // 补齐最后 3 字节，第 3 条立即完成
        buf.append("a\r\n");
        auto r = parse_command(buf.readable_view());
        CHECK(r.status == ParseStatus::kOk);
        CHECK(r.args.size() == 2 && r.args[0] == "DEL" && r.args[1] == "a");
        buf.consume(r.consumed);
        CHECK(buf.readable_bytes() == 0);
    }

    // 5. 各类非法协议 -> 必须全部返回 kError
    const std::vector<std::string_view> bad_inputs = {
        "*0\r\n",                 // argc == 0
        "*-1\r\n",                // 负数 argc
        "*abc\r\n",               // 非数字 argc
        "*2x\r\n",                // 数字后夹杂字母
        "*99999\r\n",             // 超过 kMaxArgs
        "*1\r\n+OK\r\n",          // 元素不是 '$' 开头
        "*1\r\n$-1\r\n",          // 负数 bulk_len
        "*1\r\n$abc\r\n",         // 非数字 bulk_len
        "*1\r\n$999999999\r\n",   // 超过 kMaxBulkLen
        "*1\r\n$3\r\nSETXX",      // 结尾不是 \r\n
        "*1\r\n$3\r\nSET\rX",     // 结尾 \n 错误
    };
    for (auto bad : bad_inputs) {
        auto r = parse_command(bad);
        CHECK(r.status == ParseStatus::kError);
    }

    std::cout << "RESP parser tests passed!\n";
}

void test_parser_inline() {
    // 1. 半包（没有 '\n'）
    CHECK(parse_command("PING").status == ParseStatus::kIncomplete);
    CHECK(parse_command("PING\r").status == ParseStatus::kIncomplete);

    // 2. 标准 \r\n 与纯 \n
    {
        auto r = parse_command("PING\r\n");
        CHECK(r.status == ParseStatus::kOk);
        CHECK(r.consumed == 6);
        CHECK(r.args.size() == 1 && r.args[0] == "PING");
    }
    {
        auto r = parse_command("SET a 1\n");
        CHECK(r.status == ParseStatus::kOk);
        CHECK(r.consumed == 8);
        CHECK(r.args.size() == 3 && r.args[0] == "SET" && r.args[1] == "a" && r.args[2] == "1");
    }

    // 3. 首尾/中间多个空格与制表符
    {
        auto r = parse_command("  \t SET   key_1\t\tval_1  \r\n");
        CHECK(r.status == ParseStatus::kOk);
        CHECK(r.args.size() == 3);
        CHECK(r.args[0] == "SET" && r.args[1] == "key_1" && r.args[2] == "val_1");
    }

    // 4. 空行与纯空白行 -> kOk + args 为空 + 正确消费
    {
        auto r1 = parse_command("\r\n");
        CHECK(r1.status == ParseStatus::kOk && r1.args.empty() && r1.consumed == 2);

        auto r2 = parse_command("\n");
        CHECK(r2.status == ParseStatus::kOk && r2.args.empty() && r2.consumed == 1);

        auto r3 = parse_command("   \t \r\n");
        CHECK(r3.status == ParseStatus::kOk && r3.args.empty() && r3.consumed == 7);
    }

    // 5. Inline 与 RESP2 混合粘包
    {
        Buffer buf;
        buf.append("PING\r\n*2\r\n$3\r\nGET\r\n$1\r\nx\r\n");

        auto r1 = parse_command(buf.readable_view());
        CHECK(r1.status == ParseStatus::kOk && r1.args.size() == 1 && r1.args[0] == "PING");
        buf.consume(r1.consumed);

        auto r2 = parse_command(buf.readable_view());
        CHECK(r2.status == ParseStatus::kOk && r2.args.size() == 2 && r2.args[0] == "GET" &&
              r2.args[1] == "x");
        buf.consume(r2.consumed);
        CHECK(buf.readable_bytes() == 0);
    }

    std::cout << "Inline parser tests passed!\n";
}

} // namespace

int main() {
    test_encoder();
    test_parser_resp();
    test_parser_inline();
    std::cout << "All Stage 2B tests accepted!\n";
    return 0;
}
