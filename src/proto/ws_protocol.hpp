#pragma once

/**
 * ============================================================================
 *  ws_protocol.hpp —— WebSocket 帧编解码插件
 * ============================================================================
 *
 *  ── 进入条件 ──
 *    由 HTTP 插件的 next_protocol() 通过注册表取到，只在
 *    HTTP 切帧看到 `Upgrade: websocket` 时才会被换上来。
 *    所以「WS 依赖 HTTP」不是设计缺陷，而是协议规范：
 *    WS 握手本身就是一条 HTTP 请求，跳不过去。
 *
 *  ── 帧格式（RFC 6455 §5.2）──
 *
 *     0                   1                   2                   3
 *     0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
 *    +-+-+-+-+-------+-+-------------+-------------------------------+
 *    |F|R|R|R| opcode|M| Payload len |    Extended payload length    |
 *    |I|S|S|S|  (4)  |A|     (7)     |             (16/64)           |
 *    |N|V|V|V|       |S|             |                               |
 *    | |1|2|3|       |K|             |                               |
 *    +-+-+-+-+-------+-+-------------+-------------------------------+
 *    |     Masking-key (0 or 4 bytes) [只有 MASK=1 时存在]           |
 *    +---------------------------------------------------------------+
 *    |                          Payload Data                          |
 *    +---------------------------------------------------------------+
 *
 *  ── 三条铁律（写错任何一条，浏览器直接断开）──
 *    1. 客户端发来的帧【必须】带 mask（MASK=1），服务端发出的帧【必须】不带
 *    2. 控制帧（close/ping/pong）payload ≤ 125 字节，且【不能分片】
 *    3. payload len 有三种编码：≤125 直接；126 → 后 2 字节；127 → 后 8 字节（网络序）
 *
 *  ── ★ 最容易踩的坑（nginx 也处理过）──
 *    客户端可能把【第一个数据帧】和【握手请求】放在同一个 TCP segment 里发来。
 *    所以升级完成后【绝对不能清空 rbuf】，剩下的字节必须立刻用 WS 解析器继续切。
 *    内核在 Switched 分支里靠 `continue`（不 break、不清 rbuf）自动满足这一点。
 */

#include "protocol/i_protocol.hpp"
#include "protocol/registry.hpp"
#include "protocol/sha1_base64.hpp"

#include <cstring>
#include <string>

namespace proto {

class WsProtocol final : public IProtocol {
public:
    static constexpr uint8_t kTag              = 2;
    static constexpr size_t  kMaxFramePayload  = 16u * 1024 * 1024;
    /** WS 握手用的固定 GUID（RFC 6455 §1.3），不是密钥，不能改 */
    static constexpr const char* kGuid         =
        "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

    const char* name() const noexcept override { return "ws"; }
    uint8_t tag() const noexcept override { return kTag; }

    /**
     * ★ 帧解析必须【有状态】：一条帧的字节可能分多次 recv 到达，
     *   而「已经跳过多少字节」不能靠重新扫描恢复（payload 是二进制，
     *   没有可搜索的分隔符）。所以状态必须落在 per-connection 的 IProtoState 上。
     *
     *   这也解释了为什么 IProtocol::cut 带 st 参数：
     *   协议对象全局共享（多个 io 线程同时用），状态必须每连接一份。
     */
    Cut cut(const char* buf, size_t len,
            size_t& consumed, std::string& out,
            IProtoState* st) override;

    std::unique_ptr<IProtoState> make_state(const std::string& /*req*/) const override;

    /**
     * 生成 101 Switching Protocols 响应
     *
     * ★ 握手计算：
     *     accept = base64( SHA1( Sec-WebSocket-Key + GUID ) )
     *
     *   必须是精确到这个字节的响应，多一个空格浏览器都会拒绝。
     */
    std::string handshake_reply(const std::string& req) const override;

private:
    /** 从 HTTP 握手请求里抽出 Sec-WebSocket-Key（不区分大小写匹配头名） */
    static std::string extract_key(const std::string& req);
};

// ============================================================================
//  每连接状态
// ============================================================================
/**
 * ★ 为什么需要 _frag：分片
 *   WebSocket 允许一条消息拆成多帧（FIN=0 的 continuation）。
 *   如果业务层收到「半条消息」，JSON 解析立刻就会失败。
 *   所以解片必须在协议层完成，业务层拿到的永远是完整消息。
 *
 *   ★ 但控制帧（ping/pong/close）可以插在分片中间，
 *     它们必须【立即】处理，不能拼进 _frag —— 否则就是协议违规。
 */
struct WsState final : IProtoState {
    std::string frag;        // 未完成消息的累积（continuation 帧用）
    uint8_t     frag_opcode = 0;   // 分片消息的原始 opcode（文本/二进制）
    bool        in_frag     = false;
};

}  // namespace proto