#include "lightning/resp.hpp"

#include <charconv>
#include <string>

namespace lightning {

namespace {

constexpr std::size_t kMaxArgs = 1024;
constexpr std::size_t kMaxBulkLen = 64 * 1024 * 1024; // 64 MB 上限，防恶意超大包与加法溢出

// 严格将整个字符串视图解析为非负整数（空串、含非数字字符或溢出时返回 false）
bool parse_non_neg_int(std::string_view sv, std::size_t& out) {
    if(sv.empty())return false;
    std::size_t val = 0;
    auto [ptr,er] = std::from_chars(sv.data(),sv.data()+sv.size(),val);
    if(er != std::errc{} || ptr != sv.data() + sv.size())
    {
        return false;
    } 
    out = val;
    return true;
} 

// 解析标准 RESP2 数组命令（输入如 "*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n"，输出 args = ["SET", "a", "1"]）：
// 按顺序解析参数个数与各段定长正文，校验参数数与单段上限并以零拷贝视图返回，半包返回 kIncomplete、非法语法返回 kError
ParseResult parse_resp_array(std::string_view data) {
    auto pos = data.find("\r\n",1);
    if(pos==std::string_view::npos)return {ParseStatus::kIncomplete,{},0};
    std::size_t argc = 0;
    bool sta = parse_non_neg_int(data.substr(1,pos-1),argc);
    if(sta == false || argc == 0 || argc > kMaxArgs)return {ParseStatus::kError,{},0};
    pos += 2;
    std::vector<std::string_view> args;
    args.reserve(argc);
    for(std::size_t i = 0;i<argc;i++)
    {
        if(pos>=data.size())return {ParseStatus::kIncomplete,{},0};
        if(data[pos] != '$')return {ParseStatus::kError,{},0};
        std::size_t curpos = data.find("\r\n",pos+1);
        if(curpos==std::string_view::npos)return {ParseStatus::kIncomplete,{},0};
        std::size_t bulk_len = 0;
        sta = parse_non_neg_int(data.substr(pos+1,curpos-(pos+1)),bulk_len);
        if(sta == false || bulk_len > kMaxBulkLen)return {ParseStatus::kError,{},0};
        pos = curpos+2;
        curpos += 2 + bulk_len;
        if(curpos+2>data.size())return {ParseStatus::kIncomplete,{},0};
        if(data[curpos]!='\r'||data[curpos+1]!='\n')return {ParseStatus::kError,{},0};
        args.emplace_back(data.data()+pos,curpos-pos);
        pos = curpos+2;
    }
    return {ParseStatus::kOk,std::move(args),pos};
}

// 解析纯文本命令行（输入如 "SET a 1\r\n"，按空格/制表符切分，输出 args = ["SET", "a", "1"]）；
// 完整收到换行符即返回 kOk 及消耗字节数，空行返回空 args 供调用方跳过
ParseResult parse_inline_command(std::string_view data) {
    auto lf = data.find('\n');
    if(lf == std::string_view::npos)return {ParseStatus::kIncomplete,{},0};
    std::size_t consumed = lf+1;
    std::size_t head = 0;
    std::vector<std::string_view> args;
    if(lf>0&&data[lf-1]=='\r')lf--;
    for(std::size_t i=0;i<lf;i++)
    {
        if(data[i]==' '||data[i]=='\t')
        {
            if(head!=i)
            {
                args.emplace_back(data.data()+head,i-head);
            }
            head = i+1;
        }
    }
    if(head!=lf)
    {
        args.emplace_back(data.data()+head,lf-head);
    }
    return {ParseStatus::kOk,std::move(args),consumed};
}

} // namespace

// 协议解析入口：根据首字符分发至标准 RESP2 数组或纯文本命令行解析器
ParseResult parse_command(std::string_view data) {
    if(data.empty())return {ParseStatus::kIncomplete,{},0};
    if(data[0] == '*')return parse_resp_array(data);
    else return parse_inline_command(data);
}
// 追加 "+<s>\r\n"
void encode_simple_string(Buffer& out, std::string_view s) {
    out.append("+",1);
    out.append(s);
    out.append("\r\n",2);
}

// 追加 "-<msg>\r\n"
void encode_error(Buffer& out, std::string_view msg) {
    out.append("-",1);
    out.append(msg);
    out.append("\r\n",2);
}

// 追加 ":<val>\r\n"（支持 0 和负数，如 ":-5\r\n"）
void encode_integer(Buffer& out, std::int64_t val) {
    out.append(":",1);
    std::string s = std::to_string(val);
    out.append(s.data(),s.size());
    out.append("\r\n",2);
}

// 追加 "$<s.size()>\r\n<s>\r\n"（注意 s 为空时输出 "$0\r\n\r\n"）
void encode_bulk_string(Buffer& out, std::string_view s) {
    out.append("$",1);
    std::string tmp = std::to_string(s.size());
    out.append(tmp.data(),tmp.size());
    out.append("\r\n",2);
    out.append(s);
    out.append("\r\n",2);
}

// 追加 "$-1\r\n"
void encode_null(Buffer& out) {
    out.append("$-1\r\n",5);
}

// 追加 "*<count>\r\n"
void encode_array_header(Buffer& out, std::size_t count) {
    out.append("*",1);
    std::string s = std::to_string(count);
    out.append(s.data(),s.size());
    out.append("\r\n",2);
}

} // namespace lightning
