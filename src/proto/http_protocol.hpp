#pragma once

/**
 * ============================================================================
 *  http_protocol.hpp —— HTTP/1.1 切帧插件
 * ============================================================================
 *
 *  ★ 职责边界：这里【只切帧】，不做语义解析。
 *     切帧 = 从字节流里确定「一条请求的起止位置」
 *     解析 = 把请求行/头部/body 拆成结构化字段（那是 worker 侧 http_request.hpp 的事）
 *
 *  ★ 为什么切帧必须在 io 线程、解析可以在 worker：
 *     切帧必须知道 rbuf 的完整内容（跨多次 recv 累积），rbuf 是 io 线程私有资源。
 *     而一旦边界确定了，把「这条完整请求」投给 worker，worker 即可独立解析，
 *     不需要再访问 rbuf —— 于是两边零共享、零锁。
 *
 *  ── 切帧规则（RFC 9112）──
 *     1. 头部以 "\r\n\r\n" 结束
 *     2. body 长度由 Content-Length 声明
 *     3. Transfer-Encoding: chunked → v1 不支持，直接 Error（chunked 放 v2）
 *     4. 头部超过 kMaxHeaderBytes 仍无结束符 → Error（slowloris 防御）
 *
 *  ★ Incomplete 不是错误 —— 这是增量解析的全部要点。
 *    一条请求分 5 次 recv 到达完全合法，绝不能因此断连。
 *
 *  ── WebSocket 升级 ──
 *     HTTP 是 WS 的前置：WS 握手本身就是一条 HTTP 请求。
 *     检测到 Upgrade: websocket 时返回 Switched，由内核换协议对象：
 *       · 不换 fd、不换线程、不换 Connection
 *       · 只是这条连接后续字节的解析器变了
 *     ★ 这就是为什么「不需要网关层」—— 升级是同一条连接内部的协议状态迁移。
 */

#include "protocol/i_protocol.hpp"
#include "protocol/registry.hpp"

#include <cstring>
#include <string>

namespace proto {

class HttpProtocol final : public IProtocol {
public:
    static constexpr uint8_t kTag            = 1;
    static constexpr size_t  kMaxHeaderBytes = 8192;
    /** 单条请求 body 上限：防止 Content-Length: 999999999 直接把内存打爆 */
    static constexpr size_t  kMaxBodyBytes   = 64u * 1024 * 1024;

    const char* name() const noexcept override { return "http"; }
    uint8_t tag() const noexcept override { return kTag; }

    Cut cut(const char* buf, size_t len,
            size_t& consumed, std::string& out,
            IProtoState* /*st*/) override {
        consumed = 0;

        // ── 1. 找头部结束符 ──
        const void* hit = ::memmem(buf, len, "\r\n\r\n", 4);
        if (hit == nullptr) {
            // 还没收到完整头部。★ 但不是无限等：超长就是攻击，或者不是 HTTP。
            if (len > kMaxHeaderBytes) return Cut::Error;
            return Cut::NeedMore;
        }
        const size_t head_len =
            static_cast<size_t>(static_cast<const char*>(hit) - buf) + 4;

        // ── 2. 判断升级 / 定 body 长度 ──
        bool   is_upgrade = false;
        size_t body_len   = 0;
        if (!scan_headers(buf, head_len, is_upgrade, body_len)) {
            return Cut::Error;
        }

        // ── 3. WebSocket 升级：握手包本身没有 body ──
        if (is_upgrade) {
            consumed = head_len;
            out.assign(buf, head_len);
            return Cut::Switched;
        }

        // ── 4. 等 body 收全 ──
        if (body_len > kMaxBodyBytes) return Cut::Error;
        const size_t total = head_len + body_len;
        if (len < total) return Cut::NeedMore;

        consumed = total;
        out.assign(buf, total);
        return Cut::Complete;
    }

    /**
     * ★ const + 每次返回新实例：多个连接可能同时升级，
     *   如果返回同一个对象或写成员，就会出现「A 连接升级影响 B 连接」。
     *
     * 用注册表按名字取，而不是直接 make_shared<WsProtocol>()：
     *   · 不 include WS 的头文件 → HTTP 插件不知道自己被谁接替
     *   · 把 WS 插件从构建里删掉时，这里自然返回 nullptr
     *     → 内核把「Switched 但没有下一协议」当作 Error 断开，行为可预期
     */
    std::shared_ptr<IProtocol> next_protocol() const override {
        return Registry::instance().create("ws");
    }

private:
    /**
     * 扫描头部，取出两个我们关心的东西
     * @return false = 头部非法（chunked / 超限 / 长度字段不是数字）
     *
     * ★ 无状态：每次从头扫。看起来浪费，但一条请求只扫一次，
     *   消耗在 memchr 上，几 KB 的头部是纳秒级 —— 换来的是零中间状态、天然线程安全。
     */
    static bool scan_headers(const char* buf, size_t head_len,
                             bool& is_upgrade, size_t& body_len) {
        is_upgrade = false;
        body_len   = 0;

        // 逐行扫描（跳过请求行）
        size_t pos = 0;
        while (pos < head_len) {
            const void* eol = ::memmem(buf + pos, head_len - pos, "\r\n", 2);
            if (eol == nullptr) break;
            const size_t line_end =
                static_cast<size_t>(static_cast<const char*>(eol) - buf);
            const size_t line_len = line_end - pos;

            if (line_len == 0) break;   // 空行 = 头部结束

            const char* line = buf + pos;
            pos = line_end + 2;

            // 跳过请求行（HTTP/ 之前没有冒号的行）
            const void* colon = ::memchr(line, ':', line_len);
            if (colon == nullptr) continue;

            const char* name = line;
            const size_t name_len =
                static_cast<size_t>(static_cast<const char*>(colon) - line);
            const char* value = static_cast<const char*>(colon) + 1;
            size_t value_len = line_len - name_len - 1;
            // 去掉值前后的空白
            while (value_len > 0 && (*value == ' ' || *value == '\t')) {
                ++value; --value_len;
            }
            while (value_len > 0 &&
                   (value[value_len - 1] == ' ' || value[value_len - 1] == '\t')) {
                --value_len;
            }

            if (iequals(name, name_len, "content-length")) {
                size_t n = 0;
                if (!parse_size(value, value_len, n)) return false;
                body_len = n;
            } else if (iequals(name, name_len, "transfer-encoding")) {
                // v1 不支持 chunked / gzip 等任何传输编码
                return false;
            } else if (iequals(name, name_len, "upgrade")) {
                if (icontains(value, value_len, "websocket")) is_upgrade = true;
            }
        }
        return true;
    }

    static bool iequals(const char* s, size_t n, const char* lit) {
        const size_t lit_len = std::strlen(lit);
        if (n != lit_len) return false;
        for (size_t i = 0; i < n; ++i) {
            const char a = s[i], b = lit[i];
            const char la = (a >= 'A' && a <= 'Z') ? static_cast<char>(a + 32) : a;
            const char lb = (b >= 'A' && b <= 'Z') ? static_cast<char>(b + 32) : b;
            if (la != lb) return false;
        }
        return true;
    }

    static bool icontains(const char* s, size_t n, const char* lit) {
        const size_t lit_len = std::strlen(lit);
        if (lit_len > n) return false;
        for (size_t i = 0; i + lit_len <= n; ++i) {
            if (iequals(s + i, lit_len, lit)) return true;
        }
        return false;
    }

    /** 严格解析十进制非负整数：出现任何非数字字符都算非法（防 "12abc" 这类注入） */
    static bool parse_size(const char* s, size_t n, size_t& out) {
        if (n == 0 || n > 19) return false;
        size_t v = 0;
        for (size_t i = 0; i < n; ++i) {
            if (s[i] < '0' || s[i] > '9') return false;
            // 溢出保护
            if (v > (static_cast<size_t>(-1) - static_cast<size_t>(s[i] - '0')) / 10) {
                return false;
            }
            v = v * 10 + static_cast<size_t>(s[i] - '0');
        }
        out = v;
        return true;
    }
};

}  // namespace proto