#pragma once

/**
 * ============================================================================
 *  http_parse.hpp —— HTTP 请求的「语义解析」工具（切帧之后的事）
 * ============================================================================
 *
 *  ★ 和 src/proto/http_protocol.hpp 的分工：
 *     那一个只做【切帧】：确定一条请求的起止字节位置，产出完整 req 字符串。
 *     这一个做【解析】：把 req 拆成 method / path / header / body 字段。
 *
 *     切帧必须在 io 线程（要读 rbuf 累积状态），
 *     解析放在 worker（拿到的已经是完整字符串，零共享）。
 *     所以这个文件属于业务层，不属于内核，也不属于协议插件。
 *
 *  ★ 为什么不复用 main.cpp 里的 header_has：
 *     header_has 是「整个 req（含 body）转小写 + find 子串」。
 *     三个致命问题：
 *       1. 会扫 body —— body 里出现 "connection: close" 就误判
 *       2. 子串匹配 —— "x-connection: close-ish" 也会命中
 *       3. 每个请求都堆分配一次全文小写副本
 *     这里全部避开：只看 header 区（[0, head_len)），逐行、精确比 name。
 */

#include <cstring>
#include <string>
#include <string_view>

namespace http {

/** ASCII 大小写无关比较（HTTP 头部名大小写不敏感） */
inline bool iequals(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); ++i) {
        char x = a[i], y = b[i];
        if (x >= 'A' && x <= 'Z') x = static_cast<char>(x + 32);
        if (y >= 'A' && y <= 'Z') y = static_cast<char>(y + 32);
        if (x != y) return false;
    }
    return true;
}

/**
 * 定位 header 与 body 的分界。
 * @return body 在 req 里的起始偏移；找不到 "\r\n\r\n" 返回 std::string_view::npos
 *
 * ★ 这一行是整个后端最关键的一个 memmem：
 *   - 不能靠 Content-Length 反推（有些请求没有 body）
 *   - 不能用 find("\r\n\r\n") 在【大字符串】上（虽等价，但 memmem 更快且无临时对象）
 *   - 之后所有操作都限定在 [0, head_end)，body 区永远不参与 header 解析
 */
inline size_t head_end(std::string_view req) {
    if (req.size() < 4) return std::string_view::npos;
    const void* hit = ::memmem(req.data(), req.size(), "\r\n\r\n", 4);
    if (hit == nullptr) return std::string_view::npos;
    return static_cast<size_t>(static_cast<const char*>(hit) - req.data()) + 4;
}

/** 切出请求行：method / path（path 已去掉 ?query） */
inline void split_request_line(std::string_view req,
                               std::string_view& method,
                               std::string_view& path,
                               std::string_view& query) {
    method = {};
    path   = {};
    query  = {};

    const size_t sp1 = req.find(' ');
    if (sp1 == std::string_view::npos) return;
    const size_t sp2 = req.find(' ', sp1 + 1);
    if (sp2 == std::string_view::npos) return;

    method = req.substr(0, sp1);
    std::string_view target = req.substr(sp1 + 1, sp2 - sp1 - 1);

    const size_t q = target.find('?');
    if (q == std::string_view::npos) {
        path = target;
    } else {
        path  = target.substr(0, q);
        query = target.substr(q + 1);
    }
}

/**
 * 取一个 header 的值（已 trim 前后空白）。
 *
 * ★ 实现照抄 src/proto/ws_protocol.cpp 的 extract_key()：
 *   逐行找 "\r\n"、在行内找第一个 ':'、name 用 iequals 精确比较、value trim。
 *   这是本项目里唯一正确的 header 取法。
 *
 * ★ 只扫 [0, head_len)，body 一律不碰。
 * ★ 返回 string_view，指向 req 内部，零拷贝。用完 req 之前必须用完它。
 */
inline std::string_view get_header(std::string_view req, std::string_view name) {
    const size_t hend = head_end(req);
    if (hend == std::string_view::npos) return {};

    size_t pos = 0;
    while (pos < hend) {
        const size_t eol = req.find("\r\n", pos);
        if (eol == std::string_view::npos || eol > hend) break;

        const std::string_view line = req.substr(pos, eol - pos);
        pos = eol + 2;

        if (line.empty()) break;   // 空行 = header 结束

        const size_t colon = line.find(':');
        if (colon == std::string_view::npos) continue;   // 请求行没有冒号

        if (!iequals(line.substr(0, colon), name)) continue;

        std::string_view v = line.substr(colon + 1);
        while (!v.empty() && (v.front() == ' ' || v.front() == '\t')) v.remove_prefix(1);
        while (!v.empty() && (v.back()  == ' ' || v.back()  == '\t')) v.remove_suffix(1);
        return v;
    }
    return {};
}

/** 取 body（不拷贝，指向 req 内部） */
inline std::string_view body_of(std::string_view req) {
    const size_t hend = head_end(req);
    if (hend == std::string_view::npos || hend >= req.size()) return {};
    return req.substr(hend);
}

/** 严格解析十进制正整数；出现任何非数字都算失败 */
inline bool parse_uint(std::string_view s, unsigned long long& out) {
    if (s.empty() || s.size() > 19) return false;
    unsigned long long v = 0;
    for (char c : s) {
        if (c < '0' || c > '9') return false;
        v = v * 10 + static_cast<unsigned long long>(c - '0');
    }
    out = v;
    return true;
}

/** percent-decode（application/x-www-form-urlencoded 用）；'+' 视为空格 */
inline std::string url_decode(std::string_view s) {
    std::string out;
    out.reserve(s.size());
    for (size_t i = 0; i < s.size(); ++i) {
        const char c = s[i];
        if (c == '+') {
            out.push_back(' ');
        } else if (c == '%' && i + 2 < s.size()) {
            auto hex = [](char h) -> int {
                if (h >= '0' && h <= '9') return h - '0';
                if (h >= 'a' && h <= 'f') return h - 'a' + 10;
                if (h >= 'A' && h <= 'F') return h - 'A' + 10;
                return -1;
            };
            const int hi = hex(s[i + 1]);
            const int lo = hex(s[i + 2]);
            if (hi < 0 || lo < 0) {
                out.push_back(c);      // 非法转义：原样保留，绝不吞字符
            } else {
                out.push_back(static_cast<char>((hi << 4) | lo));
                i += 2;
            }
        } else {
            out.push_back(c);
        }
    }
    return out;
}

/**
 * 极简 JSON 字符串取值：只支持 {"key":"value", ...} 这种扁平对象。
 *
 * ★ 只用于「先跑通」，不适合作为长期方案：
 *   不处理嵌套、不处理数组、Unicode 转义只处理 \" \\ \/ \n \r \t。
 *   但对本项目的 4 个短字段（姓名/班级/性别/年龄）足够。
 *   长期方案见 SEND_MODE='form'（零转义坑）。
 */
inline bool json_get_string(std::string_view json, std::string_view key, std::string& out) {
    std::string needle;
    needle.reserve(key.size() + 2);
    needle.push_back('"');
    needle.append(key);
    needle.push_back('"');

    size_t p = json.find(needle);
    if (p == std::string_view::npos) return false;
    p += needle.size();
    while (p < json.size() && (json[p] == ' ' || json[p] == '\t')) ++p;
    if (p >= json.size() || json[p] != ':') return false;
    ++p;
    while (p < json.size() && (json[p] == ' ' || json[p] == '\t')) ++p;
    if (p >= json.size() || json[p] != '"') return false;
    ++p;

    out.clear();
    while (p < json.size()) {
        const char c = json[p];
        if (c == '"') return true;
        if (c == '\\' && p + 1 < json.size()) {
            const char e = json[p + 1];
            switch (e) {
            case 'n':  out.push_back('\n'); break;
            case 'r':  out.push_back('\r'); break;
            case 't':  out.push_back('\t'); break;
            case '"':  out.push_back('"');  break;
            case '\\': out.push_back('\\'); break;
            case '/':  out.push_back('/');  break;
            default:   out.push_back(e);    break;
            }
            p += 2;
            continue;
        }
        out.push_back(c);
        ++p;
    }
    return false;   // 没遇到收尾引号
}

} // namespace http