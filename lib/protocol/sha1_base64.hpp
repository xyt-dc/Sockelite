#pragma once

/**
 * ============================================================================
 *  sha1_base64.hpp —— WebSocket 握手需要的两个原语
 * ============================================================================
 *
 *  ★ 只有 ~150 行，比引一个库便宜得多：
 *    · openssl/libcrypto 会拉进一整个依赖树，且要处理链接问题
 *    · 自己写 60 行 SHA1 足够（WS 握手不是性能路径，每次升级才跑一次）
 *
 *  ★ 不要在这里做任何「优化」。SHA1 只在握手时执行一次，
 *    以后想优化就优化错地方了 —— 真正的热点是 WS 帧的 payload 拷贝。
 */

#include <array>
#include <cstdint>
#include <cstring>
#include <string>

namespace proto {
namespace crypto {

// ============================================================================
//  SHA1（FIPS 180-1）
// ============================================================================
class Sha1 {
public:
    Sha1() { reset(); }

    void update(const void* data, size_t len) {
        const uint8_t* p = static_cast<const uint8_t*>(data);
        _total += len;

        // 先把上一次剩下的半块填满
        if (_buf_len > 0) {
            const size_t need = 64 - _buf_len;
            const size_t take = len < need ? len : need;
            std::memcpy(_buf + _buf_len, p, take);
            _buf_len += take;
            p   += take;
            len -= take;
            if (_buf_len == 64) {
                transform(_buf);
                _buf_len = 0;
            }
        }

        // 整块直接算
        while (len >= 64) {
            transform(p);
            p   += 64;
            len -= 64;
        }

        // 尾巴留着
        if (len > 0) {
            std::memcpy(_buf, p, len);
            _buf_len = len;
        }
    }

    std::array<uint8_t, 20> final() {
        const uint64_t bits = _total * 8;

        // 追加 0x80
        uint8_t pad = 0x80;
        update(&pad, 1);

        // 补零到 56 mod 64
        uint8_t zero = 0x00;
        while (_buf_len != 56) update(&zero, 1);

        // 追加 64 位大端长度（★ 直接写 _buf，不能走 update 否则 _total 会变）
        for (int i = 7; i >= 0; --i) {
            _buf[_buf_len++] = static_cast<uint8_t>((bits >> (i * 8)) & 0xFF);
        }
        transform(_buf);
        _buf_len = 0;

        std::array<uint8_t, 20> out{};
        for (int i = 0; i < 5; ++i) {
            out[i * 4 + 0] = static_cast<uint8_t>(_h[i] >> 24);
            out[i * 4 + 1] = static_cast<uint8_t>(_h[i] >> 16);
            out[i * 4 + 2] = static_cast<uint8_t>(_h[i] >> 8);
            out[i * 4 + 3] = static_cast<uint8_t>(_h[i]);
        }
        return out;
    }

private:
    void reset() {
        _h[0] = 0x67452301u; _h[1] = 0xEFCDAB89u;
        _h[2] = 0x98BADCFEu; _h[3] = 0x10325476u;
        _h[4] = 0xC3D2E1F0u;
        _buf_len = 0;
        _total   = 0;
    }

    static uint32_t rol(uint32_t v, int n) {
        return (v << n) | (v >> (32 - n));
    }

    void transform(const uint8_t* block) {
        uint32_t w[80];
        for (int i = 0; i < 16; ++i) {
            w[i] = (static_cast<uint32_t>(block[i * 4 + 0]) << 24)
                 | (static_cast<uint32_t>(block[i * 4 + 1]) << 16)
                 | (static_cast<uint32_t>(block[i * 4 + 2]) << 8)
                 |  static_cast<uint32_t>(block[i * 4 + 3]);
        }
        for (int i = 16; i < 80; ++i) {
            w[i] = rol(w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16], 1);
        }

        uint32_t a = _h[0], b = _h[1], c = _h[2], d = _h[3], e = _h[4];
        for (int i = 0; i < 80; ++i) {
            uint32_t f, k;
            if (i < 20)      { f = (b & c) | ((~b) & d);           k = 0x5A827999u; }
            else if (i < 40) { f = b ^ c ^ d;                       k = 0x6ED9EBA1u; }
            else if (i < 60) { f = (b & c) | (b & d) | (c & d);     k = 0x8F1BBCDCu; }
            else             { f = b ^ c ^ d;                       k = 0xCA62C1D6u; }
            const uint32_t tmp = rol(a, 5) + f + e + k + w[i];
            e = d; d = c; c = rol(b, 30); b = a; a = tmp;
        }
        _h[0] += a; _h[1] += b; _h[2] += c; _h[3] += d; _h[4] += e;
    }

    uint32_t _h[5];
    uint8_t  _buf[64];
    size_t   _buf_len;
    uint64_t _total;
};

inline std::array<uint8_t, 20> sha1(const std::string& s) {
    Sha1 h;
    h.update(s.data(), s.size());
    return h.final();
}

// ============================================================================
//  Base64（RFC 4648 标准字母表）
// ============================================================================
inline std::string base64(const uint8_t* data, size_t len) {
    static const char* kTable =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

    std::string out;
    out.reserve(((len + 2) / 3) * 4);

    size_t i = 0;
    for (; i + 3 <= len; i += 3) {
        const uint32_t v = (static_cast<uint32_t>(data[i]) << 16)
                         | (static_cast<uint32_t>(data[i + 1]) << 8)
                         |  static_cast<uint32_t>(data[i + 2]);
        out.push_back(kTable[(v >> 18) & 0x3F]);
        out.push_back(kTable[(v >> 12) & 0x3F]);
        out.push_back(kTable[(v >> 6) & 0x3F]);
        out.push_back(kTable[v & 0x3F]);
    }

    const size_t rest = len - i;
    if (rest == 1) {
        const uint32_t v = static_cast<uint32_t>(data[i]) << 16;
        out.push_back(kTable[(v >> 18) & 0x3F]);
        out.push_back(kTable[(v >> 12) & 0x3F]);
        out.push_back('=');
        out.push_back('=');
    } else if (rest == 2) {
        const uint32_t v = (static_cast<uint32_t>(data[i]) << 16)
                         | (static_cast<uint32_t>(data[i + 1]) << 8);
        out.push_back(kTable[(v >> 18) & 0x3F]);
        out.push_back(kTable[(v >> 12) & 0x3F]);
        out.push_back(kTable[(v >> 6) & 0x3F]);
        out.push_back('=');
    }
    return out;
}

inline std::string base64(const std::string& s) {
    return base64(reinterpret_cast<const uint8_t*>(s.data()), s.size());
}

}  // namespace crypto
}  // namespace proto