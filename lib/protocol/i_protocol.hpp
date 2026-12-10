#pragma once

/**
 * ============================================================================
 *  i_protocol.hpp —— 协议插件「插座」
 * ============================================================================
 *
 *  ★ 这是整个解耦的物理边界：内核（OLPT_server.hpp / Connection.hpp）
 *    只 include 这个文件，永远不知道 HTTP / WebSocket / 任何具体协议。
 *
 *  ★ 检验解耦是否真实的唯一客观方法：
 *      grep -riE "http|websocket|upgrade|opcode|content-length" \
 *           src/mthread/ lib/Connection.hpp
 *    必须 0 命中。出现任何一个协议词汇，就说明焊死了。
 *
 * ── 依赖方向（比任何设计文档都可靠）──
 *
 *    改之前：  OLPT_server.hpp  ──include──>  http_parser.hpp   ❌ 内核认识协议
 *    改之后：  http_protocol.hpp ──include──>  i_protocol.hpp   ✅ 协议认识内核
 *
 *  ★ 热插拔三个等级（本项目取 L1 + L2）：
 *      L1 编译期：加一个 .cpp 就多一个协议，内核 0 行改动
 *      L2 启动时：--proto=NAME 选择，仍同一个二进制
 *      L3 运行期 .so：不做 —— 代价是永久冻结 ABI，nginx 也不做
 *
 *  ★ 为什么不做 L3（记住这一条就够了）：
 *    接口里出现 std::string& / std::shared_ptr，libstdc++ 一升级布局就变，
 *    旧 .so 读到垃圾指针直接段错误。而 nginx 的 reload 是「启新 worker +
 *    老 worker 排空退出」，同样零停机，且不需要冻结任何东西。
 */

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

namespace proto {

// ============================================================================
//  Cut —— 切帧的四种结果
// ============================================================================
/**
 * ★ 内核要对这四种结果做【动作】，这是内核不可外移的权力之一：
 *     NeedMore → 什么都不做，等下一次 EPOLLIN
 *     Complete → enqueue 一条消息，consume 掉字节，继续切
 *     Error    → close_conn，这条连接上的字节已经不可信
 *     Switched → enqueue + consume + 换协议对象 + 继续切（★ 不清 rbuf）
 */
enum class Cut : uint8_t {
    NeedMore,   // 数据不够。★ 这不是错误：一条消息分 5 次到达完全合法
    Complete,   // 切出一条完整消息
    Error,      // 协议错误（超长头、非法帧、不支持的编码）
    Switched,   // 协议已切换：consumed / out 同样有效，之后用新协议继续
};

// ============================================================================
//  IProtoState —— 每连接的协议私有状态（内核只持有指针，不解释内容）
// ============================================================================
/**
 * ★ 为什么必须每连接一份，不能放协议对象里：
 *   协议对象是【全局共享】的，io#0 / io#1 / io#2 会同时调它的 cut()。
 *   一旦把「chunked 解析到哪了」「分片缓冲到哪了」这类中间状态放进协议对象，
 *   三条连接的解析进度会互相污染 —— 这种 bug 只在并发下出现，极难复现。
 *
 *   规则：轴共享，状态不共享。
 */
struct IProtoState {
    virtual ~IProtoState() = default;
};

// ============================================================================
//  IProtocol —— 内核唯一认识的抽象
// ============================================================================
class IProtocol {
public:
    virtual ~IProtocol() = default;

    /** 配置里用的名字，例如 "http" / "ws" |
     *  ★ name() 只用于日志与注册表查找，内核逻辑绝不允许按名字分支 */
    virtual const char* name() const noexcept = 0;

    /** 消息标签：随 Msg 一起投给 worker，让业务层知道该用哪个解析器 |
     *  ★ 这是内核里唯一允许存在的「协议标识」，且它只是个不透明整数 ——
     *    内核不解释 1 是 HTTP 还是别的什么 */
    virtual uint8_t tag() const noexcept = 0;

    /**
     * 从 buf[0, len) 头部切出一条消息
     *
     * @param buf      读缓冲区首地址（连接私有，无竞争）
     * @param len      当前可读字节数
     * @param consumed 出参：本条消息占用的字节数（Complete / Switched 时有效）
     * @param out      出参：完整消息
     * @param st       本连接的协议私有状态，可能是 nullptr
     *
     * ★ 实现必须是【线程安全 / 无状态】的：同一个协议实例被多个 io 线程共享调用，
     *   cut() 里不允许写任何成员变量。需要跨调用保存的东西一律塞进 st。
     */
    virtual Cut cut(const char* buf, size_t len,
                    size_t& consumed, std::string& out,
                    IProtoState* st) = 0;

    /**
     * cut() 返回 Switched 后，内核调用它拿新协议
     *
     * ★ 必须是 const + 无副作用：每次调用都返回一个新实例，
     *   不写成员，所以多个连接同时升级也不会互相干扰。
     */
    virtual std::shared_ptr<IProtocol> next_protocol() const { return nullptr; }

    /**
     * 建一条连接时调一次，得到该连接的协议私有状态
     * 无状态协议返回 nullptr 即可（内核会安全地传 nullptr）
     */
    virtual std::unique_ptr<IProtoState> make_state(const std::string&) const {
        return nullptr;
    }

    /**
     * cut() 返回 Switched 时，内核会调用它拿「必须立刻回给对端的字节」
     *
     * ★ 典型用途：WebSocket 的 101 Switching Protocols 响应。
     *   放在插件里而不是业务里，理由：
     *     · 101 的内容由协议规范决定，和业务无关
     *     · 由 io 线程直接回，省一次 worker 往返
     *   返回空串 = 不需要内核代发（比如纯 HTTP 升级场景由业务自己回）。
     */
    virtual std::string handshake_reply(const std::string& /*req*/) const {
        return {};
    }
};

using ProtocolPtr = std::shared_ptr<IProtocol>;

/** 协议工厂：注册表里存的就是它 */
using Factory = ProtocolPtr (*)();

}  // namespace proto