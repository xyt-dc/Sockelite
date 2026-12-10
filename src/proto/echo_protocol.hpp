#pragma once

/**
 * ============================================================================
 *  echo_protocol.cpp 的声明头（实现在 .cpp）
 * ============================================================================
 *
 *  ★ 这个协议存在的意义：它就是「旧行为」的插件化包装。
 *    以前 handle_read 里 `data.assign(buf, n)` 是内建逻辑，
 *    现在它变成了一个可插拔的协议实现 —— 内核里再也看不到这段代码。
 *
 *    cut() 语义：收到多少字节就吐多少字节，一条 recv = 一条消息。
 *    正好等价于改造前的行为，所以 tools/send.py 等既有测试全部继续可用。
 */

#include "protocol/i_protocol.hpp"

namespace proto {

class EchoProtocol final : public IProtocol {
public:
    static constexpr uint8_t kTag = 0;

    const char* name() const noexcept override { return "echo"; }
    uint8_t tag() const noexcept override { return kTag; }

    Cut cut(const char* buf, size_t len,
            size_t& consumed, std::string& out,
            IProtoState* /*st*/) override {
        if (len == 0) return Cut::NeedMore;
        consumed = len;
        out.assign(buf, len);
        return Cut::Complete;
    }
};

}  // namespace proto