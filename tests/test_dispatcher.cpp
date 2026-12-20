#include "lightning/buffer.hpp"
#include "lightning/dispatcher.hpp"
#include "lightning/resp.hpp"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>
#include <thread>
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

void sleep_ms(int ms) {
    std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

// 通过真实 RESP/Inline 解析 -> CommandDispatcher -> RESP 编码跑完整端到端路径
std::string run_raw(CommandDispatcher& dispatcher, std::string_view wire) {
    auto parsed = parse_command(wire);
    CHECK(parsed.status == ParseStatus::kOk);
    CHECK(parsed.consumed == wire.size());

    Buffer out;
    dispatcher.dispatch(parsed.args, out);
    return std::string(out.readable_view());
}

void test_kv_commands() {
    CommandDispatcher d(100);

    // 1. 空参数与未知命令
    {
        Buffer out;
        d.dispatch({}, out);
        CHECK(out.readable_bytes() == 0);
        CHECK(run_raw(d, "FOOBAR\r\n") == "-ERR unknown command\r\n");
    }

    // 2. PING（大小写不敏感 + 带参 + 错误参数个数）
    CHECK(run_raw(d, "PING\r\n") == "+PONG\r\n");
    CHECK(run_raw(d, "ping\r\n") == "+PONG\r\n");
    CHECK(run_raw(d, "ping hello\r\n") == "$5\r\nhello\r\n");
    CHECK(run_raw(d, "PING a b\r\n").rfind("-ERR", 0) == 0);

    // 3. SET / GET（含标准 RESP2 二进制安全 value）
    CHECK(run_raw(d, "set k1 v1\r\n") == "+OK\r\n");
    CHECK(run_raw(d, "GET k1\r\n") == "$2\r\nv1\r\n");
    CHECK(run_raw(d, "GET missing\r\n") == "$-1\r\n");

    // 二进制安全值（含空格与 \r\n）
    CHECK(run_raw(d, "*3\r\n$3\r\nSET\r\n$3\r\nmsg\r\n$7\r\nhi\r\nbye\r\n") == "+OK\r\n");
    CHECK(run_raw(d, "*2\r\n$3\r\nGET\r\n$3\r\nmsg\r\n") == "$7\r\nhi\r\nbye\r\n");

    // 4. SET PX 过期 + purge_expired
    CHECK(run_raw(d, "set temp 123 px 35\r\n") == "+OK\r\n");
    CHECK(run_raw(d, "GET temp\r\n") == "$3\r\n123\r\n");
    sleep_ms(50);
    CHECK(d.purge_expired() == 1);
    CHECK(run_raw(d, "GET temp\r\n") == "$-1\r\n");

    // SET 参数错误分支
    CHECK(run_raw(d, "SET only_key\r\n").rfind("-ERR", 0) == 0);
    CHECK(run_raw(d, "SET k v EX 10\r\n") == "-ERR syntax error\r\n");
    CHECK(run_raw(d, "SET k v PX 0\r\n") == "-ERR invalid expire time\r\n");
    CHECK(run_raw(d, "SET k v PX -5\r\n") == "-ERR invalid expire time\r\n");
    CHECK(run_raw(d, "SET k v PX abc\r\n") == "-ERR invalid expire time\r\n");
    CHECK(run_raw(d, "GET\r\n").rfind("-ERR", 0) == 0);

    // 5. DEL（单删 / 多删混合不存在的键 / 参数错误）
    CHECK(run_raw(d, "SET k2 v2\r\n") == "+OK\r\n");
    CHECK(run_raw(d, "DEL k1 missing k2\r\n") == ":2\r\n");
    CHECK(run_raw(d, "GET k1\r\n") == "$-1\r\n");
    CHECK(run_raw(d, "GET k2\r\n") == "$-1\r\n");
    CHECK(run_raw(d, "DEL\r\n").rfind("-ERR", 0) == 0);

    // 6. EXPIRE（秒）与 PEXPIRE（毫秒）+ 报错后绝不能连发第二条回复
    CHECK(run_raw(d, "PEXPIRE missing 50\r\n") == ":0\r\n");
    CHECK(run_raw(d, "SET e1 val\r\n") == "+OK\r\n");
    CHECK(run_raw(d, "PEXPIRE e1 35\r\n") == ":1\r\n");
    CHECK(run_raw(d, "GET e1\r\n") == "$3\r\nval\r\n");
    sleep_ms(50);
    CHECK(run_raw(d, "GET e1\r\n") == "$-1\r\n");

    CHECK(run_raw(d, "SET e2 alive\r\n") == "+OK\r\n");
    CHECK(run_raw(d, "EXPIRE e2 2\r\n") == ":1\r\n");
    CHECK(run_raw(d, "GET e2\r\n") == "$5\r\nalive\r\n");

    // 严格校验仅返回一条错误回复（防漏 return 导致多发 :0/:1）
    CHECK(run_raw(d, "EXPIRE e2 0\r\n") == "-ERR invalid expire time\r\n");
    CHECK(run_raw(d, "PEXPIRE e2 -1\r\n") == "-ERR invalid expire time\r\n");
    CHECK(run_raw(d, "EXPIRE e2 xyz\r\n") == "-ERR invalid expire time\r\n");

    std::cout << "KV command dispatcher tests passed!\n";
}

void test_zset_commands() {
    CommandDispatcher d(100);

    // 1. 查询不存在的排行榜（绝不能误建空表，返回规范空值）
    CHECK(run_raw(d, "ZREM noboard alice\r\n") == ":0\r\n");
    CHECK(run_raw(d, "ZSCORE noboard alice\r\n") == "$-1\r\n");
    CHECK(run_raw(d, "ZRANK noboard alice\r\n") == "$-1\r\n");
    CHECK(run_raw(d, "ZRANGE noboard 0 -1\r\n") == "*0\r\n");

    // 2. ZADD 新增、同分字典序、-0.0 归一化、以及更新分数
    CHECK(run_raw(d, "ZADD board 100 bob\r\n") == ":1\r\n");
    CHECK(run_raw(d, "zadd board 100 alice\r\n") == ":1\r\n");
    CHECK(run_raw(d, "ZADD board 50.5 dave\r\n") == ":1\r\n");
    CHECK(run_raw(d, "ZADD board -0.0 zero\r\n") == ":1\r\n");
    CHECK(run_raw(d, "ZADD board 200 dave\r\n") == ":0\r\n"); // 更新已有成员返回 :0

    // 拒绝 NaN / Inf / 非数字分数
    CHECK(run_raw(d, "ZADD board nan x\r\n") == "-ERR value is not a valid float\r\n");
    CHECK(run_raw(d, "ZADD board inf x\r\n") == "-ERR value is not a valid float\r\n");
    CHECK(run_raw(d, "ZADD board -inf x\r\n") == "-ERR value is not a valid float\r\n");
    CHECK(run_raw(d, "ZADD board abc x\r\n") == "-ERR value is not a valid float\r\n");

    // 预期顺序：(0, zero), (100, alice), (100, bob), (200, dave)
    CHECK(run_raw(d, "ZSCORE board zero\r\n") == "$1\r\n0\r\n");
    CHECK(run_raw(d, "ZSCORE board alice\r\n") == "$3\r\n100\r\n");
    CHECK(run_raw(d, "ZSCORE board missing\r\n") == "$-1\r\n");

    CHECK(run_raw(d, "ZRANK board zero\r\n") == ":0\r\n");
    CHECK(run_raw(d, "ZRANK board alice\r\n") == ":1\r\n");
    CHECK(run_raw(d, "ZRANK board bob\r\n") == ":2\r\n");
    CHECK(run_raw(d, "ZRANK board dave\r\n") == ":3\r\n");
    CHECK(run_raw(d, "ZRANK board missing\r\n") == "$-1\r\n");

    // 3. ZRANGE 正常、负数下标、WITHSCORES（大小写不敏感）与边界
    CHECK(run_raw(d, "ZRANGE board 0 -1\r\n") ==
          "*4\r\n$4\r\nzero\r\n$5\r\nalice\r\n$3\r\nbob\r\n$4\r\ndave\r\n");

    CHECK(run_raw(d, "zrange board 1 2 withscores\r\n") ==
          "*4\r\n$5\r\nalice\r\n$3\r\n100\r\n$3\r\nbob\r\n$3\r\n100\r\n");

    // 负数 start 夹紧到 0 + 倒数区间
    CHECK(run_raw(d, "ZRANGE board -100 1\r\n") == "*2\r\n$4\r\nzero\r\n$5\r\nalice\r\n");
    CHECK(run_raw(d, "ZRANGE board -2 -1\r\n") == "*2\r\n$3\r\nbob\r\n$4\r\ndave\r\n");

    // 越界 / 空区间
    CHECK(run_raw(d, "ZRANGE board -100 -50\r\n") == "*0\r\n");
    CHECK(run_raw(d, "ZRANGE board 3 1\r\n") == "*0\r\n");
    CHECK(run_raw(d, "ZRANGE board 10 20\r\n") == "*0\r\n");

    // 错误参数
    CHECK(run_raw(d, "ZRANGE board 0 -1 BADOPT\r\n") == "-ERR syntax error\r\n");
    CHECK(run_raw(d, "ZRANGE board x 1\r\n") == "-ERR value is not an integer\r\n");
    CHECK(run_raw(d, "ZRANGE board 0\r\n").rfind("-ERR", 0) == 0);

    // 4. 多排行榜隔离 + 删空清理再重建
    CHECK(run_raw(d, "ZADD board2 7.5 neo\r\n") == ":1\r\n");
    CHECK(run_raw(d, "ZSCORE board2 neo\r\n") == "$3\r\n7.5\r\n");
    CHECK(run_raw(d, "ZSCORE board neo\r\n") == "$-1\r\n");

    CHECK(run_raw(d, "ZREM board2 neo\r\n") == ":1\r\n");
    CHECK(run_raw(d, "ZREM board2 neo\r\n") == ":0\r\n");
    CHECK(run_raw(d, "ZRANGE board2 0 -1\r\n") == "*0\r\n");
    CHECK(run_raw(d, "ZADD board2 9.25 trinity\r\n") == ":1\r\n");
    CHECK(run_raw(d, "ZRANK board2 trinity\r\n") == ":0\r\n");

    std::cout << "ZSet command dispatcher tests passed!\n";
}

} // namespace

int main() {
    test_kv_commands();
    test_zset_commands();
    std::cout << "All Stage 2C-1 dispatcher tests accepted!\n";
    return 0;
}
