#include "proto/ws_protocol.hpp"

/**
 * 「插入轴」。
 * ★ 注意这一行注册的是 "ws"。HTTP 插件的 next_protocol() 也是按这个名字
 *   从注册表里取 —— 于是 HTTP 插件【不需要 include】WS 的头文件，
 *   它根本不知道自己会被谁接替。这就是依赖倒置在代码上的样子。
 */
PROTO_REGISTER("ws", proto::WsProtocol)

namespace proto {

namespace {

inline uint16_t be16(const uint8_t* p) {
    return static_cast<uint16_t>((static_cast<uint16_t>(p[0]) << 8) | p[1]);
}

inline uint64_t be64(const uint8_t* p) {
    uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v = (v << 8) | p[i];
    return v;
}

constexpr uint8_t kOpContinuation = 0x0;
constexpr uint8_t kOpText         = 0x1;
constexpr uint8_t kOpBinary       = 0x2;
constexpr uint8_t kOpClose        = 0x8;
constexpr uint8_t kOpPing         = 0x9;
constexpr uint8_t kOpPong         = 0xA;

inline bool is_control(uint8_t op) { return (op & 0x08) != 0; }

}  // namespace

std::unique_ptr<IProtoState> WsProtocol::make_state(const std::string&) const {
    return std::make_unique<WsState>();
}

/**
 * 帧切分
 *
 * ★ out 的格式是这个插件的「内部契约」： [opcode 1 字节][payload]
 *   为什么可以这么做：worker 侧处理 WS 的适配器本来就是 WS 专用的，
 *   它需要知道 opcode 才能区分 text / binary / close / ping。
 *   而内核只看到一串字节，完全不需要理解这个首字节 —— 契约封装在插件内部。
 */
Cut WsProtocol::cut(const char* buf, size_t len,
                    size_t& consumed, std::string& out,
                    IProtoState* st) {
    consumed = 0;
    auto* s = static_cast<WsState*>(st);

    // 最少要 2 字节才能看到 FIN/opcode/MASK/len7
    if (len < 2) return Cut::NeedMore;

    const uint8_t* p = reinterpret_cast<const uint8_t*>(buf);

    const bool    fin    = (p[0] & 0x80) != 0;
    const uint8_t opcode = static_cast<uint8_t>(p[0] & 0x0F);
    const bool    masked = (p[1] & 0x80) != 0;
    const uint8_t len7   = static_cast<uint8_t>(p[1] & 0x7F);

    // ★ 铁律 1：客户端帧必须 mask。不检查就是安全漏洞（缓存投毒类攻击）
    if (!masked) return Cut::Error;

    // ── 解析扩展长度 ──
    size_t   pos     = 2;
    uint64_t plen    = len7;
    if (len7 == 126) {
        if (len < pos + 2) return Cut::NeedMore;
        plen = be16(p + pos);
        pos += 2;
    } else if (len7 == 127) {
        if (len < pos + 8) return Cut::NeedMore;
        plen = be64(p + pos);
        pos += 8;
    }

    // ★ 铁律 2：控制帧 ≤125 字节且不能分片
    if (is_control(opcode)) {
        if (plen > 125 || !fin) return Cut::Error;
    }

    // ★ 帧头未带 mask key 时不能继续 —— 4 字节
    if (len < pos + 4) return Cut::NeedMore;
    const uint8_t* mask = p + pos;
    pos += 4;

    if (plen > kMaxFramePayload) return Cut::Error;
    if (len < pos + plen) return Cut::NeedMore;   // payload 还没收全

    // ── 解掩码（就地拷贝到临时串，不能改 rbuf）──
    std::string payload(plen, '\0');
    for (size_t i = 0; i < plen; ++i) {
        payload[i] = static_cast<char>(p[pos + i] ^ mask[i & 3]);
    }
    consumed = pos + plen;

    // ── 控制帧：立即交付，绝不参与分片累积 ──
    if (is_control(opcode)) {
        out.clear();
        out.push_back(static_cast<char>(opcode));
        out += payload;
        return Cut::Complete;
    }

    // ── 数据帧 / 分片 ──
    if (opcode == kOpContinuation) {
        if (!s || !s->in_frag) return Cut::Error;    // 没有起始帧就来续帧 = 非法
        s->frag += payload;
        if (!fin) {
            // 本帧已消费，但消息还没完：返回 NeedMore，
            // ★ 内核会照常 consume 掉 consumed 字节（见内核循环）
            return Cut::NeedMore;
        }
        out.clear();
        out.push_back(static_cast<char>(s->frag_opcode));
        out += s->frag;
        s->frag.clear();
        s->in_frag = false;
        return Cut::Complete;
    }

    if (opcode != kOpText && opcode != kOpBinary) return Cut::Error;

    if (fin) {
        out.clear();
        out.push_back(static_cast<char>(opcode));
        out += payload;
        return Cut::Complete;
    }

    // 起始帧 + FIN=0 → 开一个新分片
    if (!s) return Cut::Error;
    s->in_frag     = true;
    s->frag_opcode = opcode;
    s->frag        = std::move(payload);
    return Cut::NeedMore;
}

/**
 * 生成 101 响应
 *
 * ★ 精确格式（差一个字节浏览器就拒绝）：
 *   HTTP/1.1 101 Switching Protocols\r\n
 *   Upgrade: websocket\r\n
 *   Connection: Upgrade\r\n
 *   Sec-WebSocket-Accept: <base64(sha1(key+GUID))>\r\n
 *   \r\n
 */
std::string WsProtocol::handshake_reply(const std::string& req) const {
    const std::string key = extract_key(req);
    if (key.empty()) return {};

    const std::array<uint8_t, 20> digest = crypto::sha1(key + kGuid);
    const std::string acc = crypto::base64(digest.data(), digest.size());

    std::string r;
    r.reserve(160);
    r += "HTTP/1.1 101 Switching Protocols\r\n";
    r += "Upgrade: websocket\r\n";
    r += "Connection: Upgrade\r\n";
    r += "Sec-WebSocket-Accept: ";
    r += acc;
    r += "\r\n\r\n";
    return r;
}

std::string WsProtocol::extract_key(const std::string& req) {
    static const char* kName = "sec-websocket-key";
    const size_t name_len = std::strlen(kName);

    size_t pos = 0;
    while (pos < req.size()) {
        const size_t eol = req.find("\r\n", pos);
        if (eol == std::string::npos) break;

        const size_t line_len = eol - pos;
        if (line_len > name_len + 1) {
            bool match = true;
            for (size_t i = 0; i < name_len; ++i) {
                char a = req[pos + i];
                if (a >= 'A' && a <= 'Z') a = static_cast<char>(a + 32);
                if (a != kName[i]) { match = false; break; }
            }
            if (match && req[pos + name_len] == ':') {
                size_t v = pos + name_len + 1;
                size_t e = eol;
                while (v < e && (req[v] == ' ' || req[v] == '\t')) ++v;
                while (e > v && (req[e - 1] == ' ' || req[e - 1] == '\t')) --e;
                return req.substr(v, e - v);
            }
        }
        pos = eol + 2;
    }
    return {};
}

}  // namespace proto