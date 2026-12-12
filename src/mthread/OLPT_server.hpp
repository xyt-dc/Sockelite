#pragma once

/**
 * ============================================================================
 *  OLPT_server.hpp —— skynet 形态：I/O 与业务彻底异构解耦
 * ============================================================================
 *
 *  线程拓扑（三段，各管一件事，互不认识）：
 *
 *    ┌──────────────────────────────────────────────────────────────┐
 *    │ Acceptor（1 个，主线程）                                      │
 *    │   epoll_wait(listen_fd) → accept4 → 轮询扔给某个 IoReactor    │
 *    │   ★ 永不 recv、永不 send、永不碰业务                          │
 *    └───────────────────────────┬──────────────────────────────────┘
 *                                │ run_in_loop(adopt)
 *                                ▼
 *    ┌──────────────────────────────────────────────────────────────┐
 *    │ IoReactor × N（io 线程）                                     │
 *    │   epoll_wait → recv → 组 Msg → push 进 Mailbox → 唤醒 worker  │
 *    │   + 真正的 send / wbuf / EPOLLOUT（发送永远是 I/O 的事）      │
 *    │   ★ 永不执行业务回调 —— 这一条就是「计算隔离」的全部实现      │
 *    └───────────────────────────┬──────────────────────────────────┘
 *                                │ Mailbox::push（只入队，不阻塞）
 *                                ▼
 *    ┌──────────────────────────────────────────────────────────────┐
 *    │ Mailbox（每条连接一个）—— 业务侧的黑盒                        │
 *    │   持有 shared_ptr<Connection>，不懂 fd / epoll / wbuf         │
 *    └───────────────────────────┬──────────────────────────────────┘
 *                                │ 首次入队时挂进全局 ready
 *                                ▼
 *    ┌──────────────────────────────────────────────────────────────┐
 *    │ WorkerPool（M 个 worker，共享一个 ready deque）              │
 *    │   pop 一个 mailbox → 独占它 → 跑一批 Msg → 有剩余就还回去     │
 *    │   ★ 独占权保证「同一连接的消息串行」，不需要任何 per-conn 锁  │
 *    └──────────────────────────────────────────────────────────────┘
 *
 * ── 这套结构为什么消灭了「分发策略 vs 计算隔离」的死结 ──
 *
 *   旧形态（SubReactor 自带 _pool）：accept 那一刻就决定了「这条连接
 *   的计算永远在 shard #k 的池里」。分片负载 = 该 shard 上所有连接的
 *   业务量之和 —— 一个重连接就能让整个 shard 排长队，而别的 shard 空转。
 *   想修就必须做「按负载分发」，可负载本身又在算的过程中变化 → 自相矛盾。
 *
 *   新形态：分发只决定「哪条连接的字节由哪个 io 线程 recv」，
 *   计算归谁跑由 worker 的**空闲与否**在运行时决定。
 *   重连接的 mailbox 只会变长，排空后回到全局队列，
 *   立刻被任意空闲 worker 接走 —— 负载自然摊平，不需要任何预测。
 *
 * ── 代价（诚实记录）──
 *   1. 一次业务处理多两次 shared_ptr 原子操作 + 一次 mailbox 加锁；
 *   2. 同一条连接的相邻消息可能落在不同 worker 上（但不会并发）→
 *      业务若有跨消息的线程局部缓存，需要改用 per-connection 上下文；
 *   3. mailbox 溢出时必须丢弃/断开，不能无声堆积（见 mailbox.hpp）。
 */

#include "server/tcp_server.hpp"
#include "Connection.hpp"
#include "epoll.hpp"
#include "mailbox.hpp"              // actor::Msg / Mailbox / WorkerPool
#include "timer/idle_scanner.hpp"   // 空闲超时：TimerQueue 的接线层
#include "log/log.hpp"              // LOG_* 宏：未 init 时自动回落到 stderr
#include "protocol/registry.hpp"    // ★ 只认识「协议注册表」，不认识任何具体协议

#include <atomic>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>
#include <arpa/inet.h> //inet_ntop(大端转小端和小端转大端会用)

#include <sched.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <netinet/tcp.h>    // ★ TCP_NODELAY / IPPROTO_TCP
#include <unistd.h>


// ============================================================================
//  IoReactor —— 一个线程 + 一个 Epoll + 一张连接表，**只做 I/O**
// ============================================================================
class IoReactor{
public:
    using Task       = std::function<void()>;
    using MailboxPtr = std::shared_ptr<actor::Mailbox>;
    /** io → 全局 ready 队列。返回 false = mailbox 溢出，调用方应断开连接 */
    using EnqueueFn  = std::function<bool(const MailboxPtr&, actor::Msg)>;

    static constexpr int    kMaxEvents = 1024;
    static constexpr int    kWaitMs    = 100;
    static constexpr size_t kReadBuf   = 4096;
    // LT 模式下的读配额：一次事件最多搬这么多字节就让路，
    // 没搬完的靠下一次 EPOLLIN 继续（LT 会一直报，安全）。
    static constexpr size_t kReadQuota = 64 * 1024;

    explicit IoReactor(size_t id,
                       std::function<void(size_t,int)> on_open,
                       std::function<void(size_t,int)> on_close,
                       EnqueueFn enqueue,
                       size_t mailbox_cap = 4096,
                       std::chrono::milliseconds idle_timeout = std::chrono::milliseconds{0},
                       std::string timer_kind = "scan",
                       std::string proto_name = "echo")
        : _id(id)
        , _on_open(std::move(on_open))
        , _on_close(std::move(on_close))
        , _enqueue(std::move(enqueue))
        , _mailbox_cap(mailbox_cap == 0 ? 1 : mailbox_cap)
        , _proto_name(std::move(proto_name))
        , _proto_template(proto::Registry::instance().create(_proto_name))
    {
        _epoll = std::make_unique<Epoll>(EPOLL_CLOEXEC, kMaxEvents);

        // 扫描器和 _conns 一样是【本线程独占】资源，所以构造期就建好。
        // idle_timeout == 0 表示关闭：IdleScanner 内部 _enabled=false，全部操作退化成 no-op。
        // 实现名由 --timer= 决定（scan/heap/rbtree/wheel），默认 scan。
        _scanner = std::make_unique<IdleScanner>(make_timer(timer_kind), idle_timeout);

        // eventfd：别的线程往我这里塞任务时，用它把我从 epoll_wait 里踢醒。
        // 没有它，被塞进来的 fd 最多要等 kWaitMs 才被处理。
        _wake_fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
        if (_wake_fd < 0){
            throw std::runtime_error("eventfd: " + std::string(std::strerror(errno)));
        }
        _epoll->add(_wake_fd, EPOLLIN);
    }

    ~IoReactor(){
        stop();
        if (_wake_fd >= 0){ ::close(_wake_fd); _wake_fd = -1; }
    }

    IoReactor(const IoReactor&) = delete;
    IoReactor& operator=(const IoReactor&) = delete;

    size_t id() const noexcept { return _id; }

    /**
     * @brief 改空闲超时阈值（0 = 关闭）
     *
     * ★ 只能在 [start() 之前] 或 [本线程内（run_in_loop）] 调用：
     *   它改的是本线程独占的 _scanner，跨线程直接调用就是数据竞争。
     */
    void set_idle_timeout(std::chrono::milliseconds ms){
        if (_scanner) _scanner->set_timeout(ms);
    }

    bool supports_idle_timeout() const noexcept{ return _scanner != nullptr; }

    void start(){
        _th = std::thread([this]{ loop(); });
    }

    void stop(){
        _running = false;
        wakeup();
        if (_th.joinable()) _th.join();
    }

    // ------------------------------------------------------------------
    //  唯一的跨线程入口
    // ------------------------------------------------------------------
    /**
     * 把任务丢到本 Reactor 的线程里执行。
     * 已经是本线程 → 直接跑（省一次唤醒，~2μs）
     * 否则         → 入队 + eventfd 唤醒
     */
    void run_in_loop(Task t){
        if (is_current_thread()){
            t();
            return;
        }
        {
            std::lock_guard<std::mutex> lk(_q_mtx);
            _q.push_back(std::move(t));
        }
        wakeup();
    }

    bool is_current_thread() const noexcept {
        // 用 thread_local 比较而不是 thread::id：无锁、无系统调用
        return tls_current == this;
    }

    // ------------------------------------------------------------------
    //  连接生命周期（只会在本线程执行）
    // ------------------------------------------------------------------
    /** 接管一个刚从 accept 出来的 fd */
    void adopt(int cfd, std::string peer_ip, uint16_t peer_port){
        if (_running == false || cfd < 0){ ::close(cfd); return; }

        // fd 已经是 SOCK_NONBLOCK | SOCK_CLOEXEC（accept4 保证）
        auto conn = std::make_shared<Connection>(cfd);
        if (conn)
        {
            conn->set_peer(std::move(peer_ip),peer_port);
        }
        

        // ★ 协议在「连接出生」这一刻从注册表取一份实例 —— 内核不知道它是谁
        if (_proto_template){
            conn->set_proto(_proto_template, _proto_template->make_state(std::string{}));
        } else {
            LOG_ERROR("unknown protocol '%s', closing fd=%d", _proto_name.c_str(), cfd);
            return;     // 交给 Connection 析构去 close
        }

        if (!_epoll->add(cfd, EPOLLIN)){
            // 交给 Connection 析构去 close，我们不碰裸 close
            return;
        }

        // ★ mailbox 在这里出生，和连接同生共死。
        //   io 线程是唯一的生产者，worker 是唯一的消费者。
        auto mb = std::make_shared<actor::Mailbox>(_mailbox_cap);

        _conns.emplace(cfd, ConnState{std::move(conn), std::move(mb)});

        // ★ 新连接一建就进定时器，不能等第一次 recv 才注册：
        //   「连上但一直不说话」的连接永远不会有 recv，
        //   不在这里注册就永远不会被扫到 → 06_timer.sh 阶段 [1] 必红。
        if (_scanner) _scanner->touch(cfd);

        // ★ 连接进出只有 DEBUG：默认 info 下不输出，不干扰压测。
        //   要排查「连接跑去了哪个 io 线程」「fd 号对不对」时开 --log-level=debug。
        LOG_DEBUG("io#%zu adopt fd=%d", _id, cfd);

        if (_on_open) _on_open(_id, cfd);
    }

    /** 本线程内的发送（send_wbuf 路由过来时走这条） */
    void send(int fd, const char* data, size_t n){
        if (fd < 0 || data == nullptr || n == 0) return;
        auto it = _conns.find(fd);
        if (it == _conns.end()) return;
        flush(it->second.conn, data, n);
    }

    /**
     * @brief 本线程内关闭连接（worker 的断连意图路由过来时走这条）
     *
     * ★ 必须是 public：OLPT_Server::close_fd 通过 run_in_loop 把 lambda
     *   投递到属主线程后，需要在 lambda 里调用它。
     * ★ 只允许在属主线程调用 —— close_conn 会改 _conns / epoll / _scanner，
     *   那些都是本线程独占的。
     */
    void close_fd(int fd){
        if (tls_current != this){
            LOG_ERROR("io#%zu close_fd(fd=%d) called from wrong thread", _id, fd);
            return;
        }
        close_conn(fd);
    }

private:
    struct ConnState{
        std::shared_ptr<Connection> conn;
        MailboxPtr                  mb;
    };

    // ------------------------------------------------------------------
    //  线程主循环
    // ------------------------------------------------------------------
    void loop(){
        tls_current = this;                 // 让 run_in_loop 能识别"这是我自己的线程"

        // ★ 进程启动时每个 io 只打一次：用于确认「N 个 io 线程真的起来了」
        //   以及排查「某个 io 线程根本没跑」这类事故（压测时最隐蔽的一种）。
        LOG_INFO("io#%zu reactor started (io-only, no business)", _id);

        std::vector<struct epoll_event> evs(kMaxEvents);

        // 下一轮该扫的时间点。用它而不是「每轮都扫」：
        // epoll_wait 可能因为收到数据而频繁返回，每轮扫 = 高频空转。
        TimerPoint next_scan = TimerClock::now() + kTimerTick;

        while (_running){
            int n = _epoll->wait(evs, kWaitMs);
            if (n < 0) break;

            for (int i = 0; i < n; ++i){
                const int      fd = evs[i].data.fd;
                const uint32_t ev = evs[i].events;

                // ① 唤醒 fd 必须最先判断：它不在 _conns 里，
                //    掉进下面的分支只会打一堆无意义的错误日志
                if (fd == _wake_fd){ handle_wakeup(); continue; }

                // ② 出错优先：ERR 常与 IN 同时置位，放在末尾会被吞掉
                if (ev & EPOLLERR){ close_conn(fd); continue; }

                // ③ HUP = 对端关闭，但内核里可能还有没读完的数据，先榨干
                if (ev & EPOLLHUP){
                    if (ev & EPOLLIN) handle_read(fd);
                    else              close_conn(fd);
                    continue;
                }

                // ④ IN / OUT 互不排斥，同一 fd 可能两个都有
                if (ev & EPOLLIN)  handle_read(fd);
                if (ev & EPOLLOUT) handle_write(fd);
                // 注意：handle_read 里可能已经把 fd 关了，
                //       那时 handle_write 的 find 会失败并安全返回
            }

            // 收尾：把本轮积压的跨线程任务跑掉（发送请求都排在这）
            do_pending();

            // ---- 定时扫描：到点才扫，不是每轮都扫 ----
            // ★ _conns 和 _scanner 都是本线程独占，不需要任何锁。
            const TimerPoint now = TimerClock::now();
            if (now >= next_scan){
                evict_idle(now);
                next_scan = now + kTimerTick;
            }
        }

        // 退出：把所有连接摘干净
        for (auto& kv : _conns) _epoll->del(kv.first);
        _conns.clear();
        tls_current = nullptr;
    }

    // ------------------------------------------------------------------
    //  读 —— 唯一产出 Msg 的地方
    // ------------------------------------------------------------------
    void handle_read(int fd){
        auto it = _conns.find(fd);
        if (it == _conns.end()) return;
        // 拷 shared_ptr / mailbox 出来：下面 recv 过程中可能会 close_conn
        std::shared_ptr<Connection> conn = it->second.conn;
        MailboxPtr                  mb   = it->second.mb;

        char   buf[kReadBuf];
        size_t budget = kReadQuota;

        while (budget > 0){
            const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);

            if (n > 0){
                budget = (static_cast<size_t>(n) >= budget)
                       ? 0 : budget - static_cast<size_t>(n);

                // ★ 刷新点 ①：recv 真的读到字节了
                conn->touch();
                if (_scanner) _scanner->touch(fd);

                // ★★ 这里是整个重构的核心：只组消息 + 入队，绝不解析、绝不执行业务。
                //    io 线程的耗时从此与业务量无关 —— 无论业务跑多久，
                //    epoll 下一轮照样准时返回，1000 条连接不会被一条慢连接拖住。
                conn->append_rbuf(buf, static_cast<size_t>(n));

                // 从 rbuf 里切出【完整消息】再投递。不完整的部分留着等下次 recv。
                if (!cut_and_enqueue(conn, mb, fd)) return;
            } else if (n == 0){
                close_conn(fd);     // 对端 FIN
                return;
            } else {
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) return;
                close_conn(fd);
                return;
            }
        }
        // 配额用完 → 剩下的留给下一次 EPOLLIN（LT 保证还会报）
    }

    // ------------------------------------------------------------------
    //  切帧 —— 内核里唯一一处「调用插件」的地方
    // ------------------------------------------------------------------
    /**
     * 从 rbuf 头部反复切出完整消息并投递，直到数据不够或出错
     *
     * ★ 注意这个函数里【没有出现过任何协议词汇】：
     *   http / websocket / upgrade / content-length / opcode 一个都没有。
     *   它只认识 proto::Cut 的四种结果。这就是解耦的全部证据。
     *
     * @return false = 连接已被关闭，调用方应立即返回
     */
    bool cut_and_enqueue(const std::shared_ptr<Connection>& conn,
                         const MailboxPtr& mb, int fd){
        for (;;){
            if (conn->rbuf().empty()) return true;

            proto::IProtocol* p = conn->proto().get();
            if (p == nullptr){ close_conn(fd); return false; }

            size_t      consumed = 0;
            std::string frame;
            const proto::Cut r = p->cut(conn->rbuf().data(), conn->rbuf().size(),
                                        consumed, frame, conn->pstate());

            switch (r){
            case proto::Cut::NeedMore:
                /**
                 * ★ 两种情况必须分开处理，混在一起就是个「数据卡死在 rbuf 里」的 bug：
                 *
                 *   ① consumed == 0：一个字节都没切出来（连帧头都不完整）——
                 *      干净地等下一次 EPOLLIN，这是最常见的情况。
                 *
                 *   ② consumed > 0：插件【吃掉了一些字节】但消息还没拼完，
                 *      典型就是 WebSocket 的分片帧（一个 continuation 帧 = 一条完整帧，
                 *      但整条消息还没结束）。
                 *
                 *   ★ ② 为什么不能 return：这三件事会同时成立
                 *       · rbuf 里可能还躺着后续分片帧（客户端一次 sendall 了 3 帧）
                 *       · 内核 socket 缓冲区已经被我们读空了 → 不会再报 EPOLLIN
                 *       · 于是 rbuf 里剩余字节【永远没人来切】→ 客户端干等到超时
                 *
                 *     LT 的「还会再报」只对【内核缓冲区】成立，对【我们自己的 rbuf】
                 *     完全不成立。这是所有手写 reactor 都会踩的坑：
                 *     只要消费了字节就必须继续循环，直到 NeedMore && consumed == 0。
                 */
                if (consumed == 0) return true;      // 等更多数据
                conn->rbuf_consume(consumed);
                continue;                           // 已消费，还有可能切出更多

            case proto::Cut::Error:
                LOG_WARN("io#%zu proto '%s' error, close fd=%d",
                         _id, p->name(), fd);
                close_conn(fd);
                return false;

            case proto::Cut::Switched: {
                // ★ 协议升级：不换 fd、不换线程、不换 Connection，
                //   只是这条连接后续字节的解析器变了。所以「不需要网关层」。
                proto::ProtocolPtr next = p->next_protocol();

                if (consumed > 0) conn->rbuf_consume(consumed);

                if (!next){
                    LOG_ERROR("io#%zu proto '%s' has no next protocol", _id, p->name());
                    close_conn(fd);
                    return false;
                }

                /**
                 * ★ 握手响应必须问【新协议】要，不是旧协议。
                 *
                 *   这个 bug 第一次跑就撞上了：一开始写的是 p->handshake_reply()，
                 *   而 HTTP 插件没实现它（返回空串），于是内核一个字节都没回，
                 *   客户端在 recv 里干等到超时 —— 服务端日志看起来完全正常，
                 *   连 "adopt" 都打了，非常难查。
                 *
                 *   语义上也该如此：101 响应里的 Sec-WebSocket-Accept 是 WS 的
                 *   规范内容，HTTP 插件凭什么算得出来。谁接替，谁负责回执。
                 *
                 * ★ frame 在切协议【之前】取好 —— set_proto 之后 p 可能已失效。
                 */
                const std::string reply = next->handshake_reply(frame);

                conn->set_proto(next, next->make_state(frame));

                // 握手响应由 io 线程直接回（省一次 worker 往返）
                if (!reply.empty()) flush(conn, reply.data(), reply.size());

                // ★★ 不清 rbuf：客户端可能把「第一个数据帧」和握手包
                //    放在同一个 TCP segment 里发来，那些字节必须用新协议继续切。
                break;      // 回到 for 顶部，用新协议继续
            }

            case proto::Cut::Complete: {
                if (consumed == 0){
                    // 插件契约被违反：既不消费字节又说切完了 → 必然死循环
                    LOG_ERROR("io#%zu proto '%s' consumed 0 on Complete", _id, p->name());
                    close_conn(fd);
                    return false;
                }
                conn->rbuf_consume(consumed);

                actor::Msg m;
                m.type      = actor::MsgType::Recv;
                m.conn      = conn;                 // 钉住 fd，防复用
                m.proto_tag = p->tag();             // ★ 业务侧据此选解析器（内核不解释）
                m.data      = std::move(frame);

                if (!_enqueue || !_enqueue(mb, std::move(m))){
                    // mailbox 溢出 = 这条连接的业务已经跟不上生产速度。
                    // 继续收只会把内存堆爆，最后整机 OOM；这里果断断开是负责任的。
                    LOG_WARN("io#%zu mailbox full, drop fd=%d", _id, fd);
                    close_conn(fd);
                    return false;
                }
                break;      // 继续切下一条
            }
            }
        }
    }

    // ------------------------------------------------------------------
    //  写 / wbuf（发送永远是 I/O 线程的事，worker 只负责把请求扔过来）
    // ------------------------------------------------------------------
    void flush(const std::shared_ptr<Connection>& conn, const void* data, size_t n){
        if (!conn || conn->closed()) return;
        const int fd = conn->fd();
        if (fd < 0) return;

        // ★ 双保险：还在表里，且还是同一个对象。
        //   新形态下 worker 握着的 shared_ptr 已经能保证 fd 不被复用，
        //   但「逻辑已关」和「对象已摘」是两件事，这里一并校验。
        {
            auto it = _conns.find(fd);
            if (it == _conns.end() || it->second.conn != conn) return;
        }

        // ① wbuf 里还有残留 → 新数据必须排到队尾，保证字节顺序
        if (!conn->wbuf_empty()){
            conn->append_wbuf(static_cast<const char*>(data), n);
            return;
        }

        // ② 直发
        size_t  remaining = n;
        while (remaining > 0){
            const ssize_t w = ::send(fd,
                                     static_cast<const char*>(data) + (n - remaining),
                                     remaining, MSG_NOSIGNAL);
            if (w > 0){
                remaining -= static_cast<size_t>(w);
                // ★ 刷新点 ②：send 真的发出去字节了
                //   这一处漏掉，「只推不读」的订阅类连接会被活活误杀 ——
                //   它一直在收通知，但从不发数据，只在 recv 刷就永远不会被刷。
                conn->touch();
                if (_scanner) _scanner->touch(fd);
            } else if (w == 0){
                // TCP 上 send 返回 0 无法推进，继续循环就是死转
                close_conn(fd);
                return;
            } else {
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;   // 转 wbuf
                close_conn(fd);                                      // EPIPE / ECONNRESET
                return;
            }
        }

        // ③ 没发完 → 残余入 wbuf + 打开 EPOLLOUT
        if (remaining > 0){
            conn->append_wbuf(static_cast<const char*>(data) + (n - remaining), remaining);
            _epoll->mod(fd, EPOLLIN | EPOLLOUT);
        }
    }

    void handle_write(int fd){
        auto it = _conns.find(fd);
        if (it == _conns.end()) return;
        std::shared_ptr<Connection> conn = it->second.conn;

        while (!conn->wbuf_empty()){
            const ssize_t w = ::send(fd, conn->wbuf_data(), conn->wbuf_size(), MSG_NOSIGNAL);
            if (w > 0){
                conn->wbuf_retrieve(static_cast<size_t>(w));
                // ★ 刷新点 ③：EPOLLOUT 驱动的冲刷也算活跃
                //   典型场景：客户端读得慢，一段时间后恢复——
                //   如果这不算活跃，慢但正常的客户端会被当成死的踢掉。
                conn->touch();
                if (_scanner) _scanner->touch(fd);
                continue;
            }
            if (w < 0 && errno == EINTR) continue;
            if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)){
                _epoll->mod(fd, EPOLLIN | EPOLLOUT);   // 还是满，继续等
                return;
            }
            close_conn(fd);
            return;
        }

        // wbuf 排空 → 摘掉 EPOLLOUT（不做就会 busy loop：一直可写、一直空转）
        _epoll->mod(fd, EPOLLIN);
    }

    // ------------------------------------------------------------------
    //  拆连接
    // ------------------------------------------------------------------
    /**
     * ★ 与旧版的三处关键差异（新形态下都是必须的）：
     *
     *  1) 先 mark_closed()：worker 手里的 shared_ptr 让 ~Connection 迟迟不发生，
     *     只靠 _fd<0 判断「已关闭」会失效 —— worker 会继续为已死连接干活。
     *  2) 主动 shutdown(SHUT_RDWR)：逻辑关闭后 fd 可能还被 worker 短暂持有，
     *     不 shutdown 的话对端永远等不到 FIN，看起来就是「连接僵住」。
     *  3) 先关 mailbox 再摘连接：mailbox 一关，之后 io 再 push 就是 Dropped，
     *     不会把字节投进一个已经不存在的会话。
     *
     * ★ 顺序依然是「先 del 再放弃所有权」：
     *   反过来会有一个窗口，此时 epoll_ctl(DEL, 同一个号) 摘掉的是【新连接】的 epitem。
     */
    void close_conn(int fd){
        auto it = _conns.find(fd);
        if (it == _conns.end()) return;

        // 定时器记录必须最先摘：fd 号一旦被释放就会被内核复用，
        // 若定时器里还留着旧记录，下一次扫描会把这个号「踢」一次 ——
        // 而它现在是别人的连接。
        if (_scanner) _scanner->remove(fd);

        LOG_DEBUG("io#%zu close fd=%d", _id, fd);

        _epoll->del(fd);

        // ① 逻辑关闭：worker 的 closed() 立刻变 true，已排队的消息会被跳过
        it->second.conn->mark_closed();

        // ② ★ 先投递 Close 通知，再关 mailbox —— 顺序不能反：
        //      Mailbox::push 在 _closed 为 true 时直接返回 Dropped，
        //      反过来的话这条通知会被自己关掉的信箱吞掉，业务永远收不到。
        //    mark_closed() 已经先置位，所以 worker 跑到这条消息时
        //    conn->closed() 为 true，业务侧能明确知道「连接已死，别再回包」。
        if (it->second.mb && _enqueue){
            actor::Msg m;
            m.type = actor::MsgType::Close;
            m.conn = it->second.conn;          // 钉住 fd，业务收尾期间号不会被复用
            _enqueue(it->second.mb, std::move(m));
        }

        // ③ 关 mailbox：丢弃未处理的业务字节，但保留上面那条 Close
        if (it->second.mb) it->second.mb->close();

        // ④ 主动发 FIN：fd 可能被 worker 持有而延迟 close，对端不能干等
        it->second.conn->shutdown_rdwr();

        if (_on_close) _on_close(_id, fd);

        // ④ 放弃本表的所有权。若无 worker 持有 ⇒ 立刻 ~Connection ⇒ ::close(fd)
        //    若有 worker 持有 ⇒ fd 延后释放，期间内核绝不会把它复用给别人
        _conns.erase(it);
    }

    /**
     * ★ 空闲连接回收 —— _conns / _scanner 都是本线程私有，
     *   没有第二个线程能同时动它们，所以可以一边遍历一边删。
     *   这就是「one loop per thread」比「单 reactor + 全局锁」优越的根源：
     *   不是锁变快了，是锁根本不存在。
     */
    void evict_idle(TimerPoint now){
        if (!_scanner || !_scanner->enabled()) return;

        IdleScanner::IdList expired;
        _scanner->collect(now, expired);     // 零锁，直接收集
        // 只打一行汇总而不是每个 fd 一行：一次扫掉上千个超时连接时，
        // 逐条日志会把日志环直接灌满，反而看不到关键事件。
        if (!expired.empty()){
            LOG_DEBUG("io#%zu idle-evict %zu conn(s)", _id, expired.size());
        }
        for (int fd : expired) close_conn(fd);
    }

    // ------------------------------------------------------------------
    //  跨线程队列（只承载发送任务，不再承载业务）
    // ------------------------------------------------------------------
    void wakeup(){
        if (_wake_fd < 0) return;
        const uint64_t one = 1;
        const ssize_t  ignore = ::write(_wake_fd, &one, sizeof(one));
        (void)ignore;
    }

    void handle_wakeup(){
        uint64_t cnt = 0;
        // eventfd 是 8 字节计数器，要读到 EAGAIN 才算清零
        while (::read(_wake_fd, &cnt, sizeof(cnt)) == static_cast<ssize_t>(sizeof(cnt))) {}
        do_pending();
    }

    void do_pending(){
        std::vector<Task> batch;
        {
            std::lock_guard<std::mutex> lk(_q_mtx);
            if (_q.empty()) return;
            batch.swap(_q);     // swap：锁只拿一瞬，不阻塞生产者
        }
        for (auto& t : batch){
            try{ t(); }
            catch (const std::exception& e){ LOG_ERROR("task threw: %s", e.what()); }
            catch (...){ LOG_ERROR("task threw unknown"); }
        }
    }

    // ------------------------------------------------------------------
    size_t _id;

    std::function<void(size_t,int)>     _on_open;    // 通知主线程：fd 归属变了
    std::function<void(size_t,int)>     _on_close;
    EnqueueFn                           _enqueue;    // io → worker 的唯一出口
    size_t                              _mailbox_cap;

    // ★ 内核只存协议【名字】和一份共享实例，不存任何具体协议类型
    std::string                         _proto_name;
    proto::ProtocolPtr                  _proto_template;

    std::unique_ptr<Epoll> _epoll;
    int                    _wake_fd = -1;

    // ★ 线程私有，全部无锁
    std::unordered_map<int, ConnState> _conns;

    // 空闲超时扫描器。和 _conns 同属「本线程独占资源」，
    // 所以它的 collect/remove/touch 全部不需要加锁。
    std::unique_ptr<IdleScanner> _scanner;

    // 生产者可能来自任意线程（worker 的回包），只有这一把锁
    std::mutex           _q_mtx;
    std::vector<Task>    _q;

    std::thread          _th;
    std::atomic<bool>    _running{true};

    // 每个线程自己知道自己是谁的 Reactor
    static thread_local IoReactor* tls_current;
};

inline thread_local IoReactor* IoReactor::tls_current = nullptr;


// ============================================================================
//  OLPT_Server —— Acceptor（只 accept）+ 组装 io 线程与 worker 池
// ============================================================================
class OLPT_Server : public TcpServerBase{
public:
    static constexpr int    kMaxEvents = 1024;
    static constexpr int    kWaitMs    = 100;

    /**
     * @param port           监听端口
     * @param io_threads     I/O 线程数（负责 epoll/recv/send）。0 = 自动
     * @param worker_threads 业务线程数（只跑 mailbox 里的消息）。0 = 自动
     * @param mailbox_cap    单连接 mailbox 的硬上限，超了断开该连接（背压）
     *
     * ★ io_threads 与 worker_threads 从此是**两个独立的旋钮**，
     *   这是「异构解耦」在接口上的体现：
     *     · 业务是纯 echo / 转发 → worker_threads 可以很小
     *     · 业务是重计算         → 加大 worker_threads，io 线程不用动
     *   旧形态里两者被 _pool_threads 绑死在每个 shard 上，改一个必牵连另一个。
     */
    explicit OLPT_Server(int port,
                         size_t io_threads = 0,
                         size_t worker_threads = 0,
                         size_t mailbox_cap = 4096)
        : TcpServerBase(port)
        , _n_io(io_threads == 0 ? auto_io_threads() : io_threads)
        , _n_worker(worker_threads == 0 ? auto_worker_threads() : worker_threads)
        , _mailbox_cap(mailbox_cap == 0 ? 1 : mailbox_cap)
    {}

    ~OLPT_Server() override {
        // 先停 io：它们是 mailbox 的生产者，必须先于消费者停下来，
        // 否则 worker 停掉后 io 还在 push，日志会一片 Dropped 噪音。
        for (auto& s : _io) if (s) s->stop();
        _io.clear();
        // 再停 worker 池
        _workers.reset();
        { std::lock_guard<std::mutex> lk(_own_mtx); _owner.clear(); }
    }

    size_t io_count() const noexcept     { return _n_io; }
    size_t worker_count() const noexcept { return _n_worker; }

    /**
     * @brief 下发空闲超时到每个 io 线程
     *
     * ★ 主线程不持有任何连接，所以超时策略必须「下发」下去。
     *   每个 io 线程自己扫自己的 _conns —— 这正是正确形态。
     *
     * ★ 必须在 start() 之前调用才能生效（_io 在 start_io 里才创建）。
     *   已经跑起来之后调用也不出错：走 run_in_loop 回到属主线程再改，
     *   因为 _scanner 是本线程独占资源，跨线程直接改就是数据竞争。
     */
    void set_idle_timeout(std::chrono::milliseconds ms) override{
        TcpServerBase::set_idle_timeout(ms);
        for (auto& s : _io){
            if (!s) continue;
            IoReactor* p = s.get();
            if (p->is_current_thread())   p->set_idle_timeout(ms);
            else p->run_in_loop([p, ms]{ p->set_idle_timeout(ms); });
        }
    }

    /**
     * @brief 空闲超时是否真的生效（消灭缺陷 C 的关键）
     *
     * 不能靠「基类有没有 set_idle_timeout 方法」探测 —— 基类一直有，
     * 那种探测永远为真，06_timer.sh 就变成假绿。
     *
     * ★ 为什么是常量 true 而不是遍历 _io：
     *   bench_server 的调用顺序是 set_idle_timeout() → supports_...() → start()，
     *   而 _io 要到 start_io 里才创建。那一刻遍历得到的是空表 →
     *   在【正确实现】上返回 false，真实现反被拒绝，比假绿更糟。
     *   语义应该是「本模型有没有定时器扫描这回事」，这里恒为 true。
     */
    bool supports_idle_timeout() const noexcept{ return true; }

    /**
     * @brief L2：启动期选协议插件
     *
     * ★ 这里【只问注册表】，不认识 echo/http/ws 任何一个字串。
     *   增删协议不需要动这一行代码，删光了也不会编译失败。
     */
    bool set_protocol(const std::string& name) override{
        if (!proto::Registry::instance().has(name)){
            LOG_ERROR("unknown protocol '%s' (have: %s)",
                      name.c_str(), proto::Registry::instance().names_dump().c_str());
            return false;
        }
        TcpServerBase::set_protocol(name);
        return true;
    }

    /**
     * @brief worker → io 的断连意图（HTTP Connection: close / WS close 帧）
     *
     * ★ worker 绝不能直接 close(fd)/epoll_ctl：_conns 与 epoll 都只允许属主
     *   io 线程修改。所以这里只做路由，真正的 close_conn 在 io 线程执行。
     */
    void close_fd(int fd) override{
        if (fd < 0) return;
        IoReactor* io = nullptr;
        {
            std::lock_guard<std::mutex> lk(_own_mtx);
            auto it = _owner.find(fd);
            if (it == _owner.end()) return;       // 已经死了，不重复关
            io = it->second;
        }
        io->run_in_loop([io, fd]{ io->close_fd(fd); });
    }

protected:
    // ------------------------------------------------------------------
    //  主循环：只 accept
    // ------------------------------------------------------------------
    void run_loop() override {
        if (!init_listen_nonblock()) return;

        _epoll = std::make_unique<Epoll>(EPOLL_CLOEXEC, kMaxEvents);
        if (!_epoll->add(_listen_fd, EPOLLIN)){
            LOG_ERROR("epoll add listen failed");
            return;
        }

        start_workers();
        start_io();

        std::vector<struct epoll_event> evs(kMaxEvents);
        while (_running){
            const int n = _epoll->wait(evs, kWaitMs);
            if (n < 0) break;

            for (int i = 0; i < n; ++i){
                const int      fd = evs[i].data.fd;
                const uint32_t ev = evs[i].events;
                if (fd != _listen_fd) continue;
                if (ev & (EPOLLERR | EPOLLHUP)){
                    LOG_ERROR("listen fd error");
                    _running = false;
                    break;
                }
                handle_accept();
            }
        }

        for (auto& s : _io) if (s) s->stop();
    }

    // ------------------------------------------------------------------
    //  send 门面：worker 的回包路由到 fd 的属主 io 线程
    // ------------------------------------------------------------------
    /**
     * ★ 为什么回包必须绕这一圈，而不是 worker 直接 ::send：
     *   非阻塞 fd 上 send 可能 EAGAIN，需要 wbuf + EPOLLOUT —— 那是一整套
     *   I/O 状态机，只有属主 io 线程能碰（那些状态本来就不是线程安全的）。
     *   所以 worker 只做「投递意图」，真正的发送由 io 线程串行执行，
     *   wbuf 的读写因此永远只有一个线程，天然没有竞争。
     */
    void send_wbuf(int fd, const void* data, size_t n) override {
        if (fd < 0 || data == nullptr || n == 0) return;

        IoReactor* io = nullptr;
        {
            std::lock_guard<std::mutex> lk(_own_mtx);
            auto it = _owner.find(fd);
            if (it == _owner.end()) return;          // 连接已死，丢弃
            io = it->second;
        }

        const std::string payload(static_cast<const char*>(data), n);
        io->run_in_loop([io, fd, payload]{
            io->send(fd, payload.data(), payload.size());
        });
    }

private:
    // ---- 线程数默认值 ----
    // ★ 用 sched_getaffinity 而不是 std::thread::hardware_concurrency()：
    //   容器里后者常报告宿主机的核数（比如 96），实际只给了 2 核配额，
    //   结果开出 96 个线程互相抢 2 个核 —— 上下文切换把性能打到地板。
    static size_t available_cpus() {
        cpu_set_t set;
        CPU_ZERO(&set);
        if (::sched_getaffinity(0, sizeof(set), &set) == 0){
            const int n = CPU_COUNT(&set);
            if (n > 0) return static_cast<size_t>(n);
        }
        const unsigned hc = std::thread::hardware_concurrency();
        return hc == 0 ? 1u : static_cast<size_t>(hc);
    }
    /** io 线程 = 核数的一半（下限 1）：io 线程基本只做 memcpy + syscall，很少吃满核 */
    static size_t auto_io_threads() {
        const size_t n = available_cpus() / 2;
        return n == 0 ? 1 : n;
    }
    /** worker = 核数：业务才是吃 CPU 的部分 */
    static size_t auto_worker_threads() {
        return available_cpus();
    }

    bool init_listen_nonblock(){
        int flags = ::fcntl(_listen_fd, F_GETFL);
        if (flags == -1){
            LOG_ERROR("fcntl F_GETFL: %s", std::strerror(errno));
            return false;
        }
        if (::fcntl(_listen_fd, F_SETFL, flags | O_NONBLOCK) == -1){
            LOG_ERROR("fcntl F_SETFL: %s", std::strerror(errno));
            return false;
        }
        return true;
    }

    void start_workers(){
        // ★ worker 只认识 Msg，不认识 fd / epoll / wbuf。
        //   这是「黑盒」在代码上的落地：业务侧拿不到任何 I/O 状态，
        //   想回包只能走 TcpServerBase::send(fd, ...) 这个门面。
        _workers = std::make_unique<actor::WorkerPool>(
            _n_worker,
            [this](const actor::Msg& m){
                // ★ 两类消息走两条路，互不干扰。
                //   注意 Close 分支【不能】像 Recv 那样检查 m.conn->closed() ——
                //   这时候连接一定是已关闭的，那正是我们要通知业务的事。
                if (m.type == actor::MsgType::Close){
                    if (_close_cb && m.conn) _close_cb(m.conn->fd());
                    return;
                }
                if (m.type != actor::MsgType::Recv) return;
                if (!_msg_cb && !_tagged_cb) return;

                // ★ 逻辑已关的连接不再执行业务：
                //   数据可能是在关闭前一刻入队的，跑它只会得到 EPIPE。
                if (!m.conn || m.conn->closed()) return;

                // ★ 优先走带 tag 的回调（多协议共存）；
                //   没注册就退回三参数版，保证既有代码不用改一行。
                if (_tagged_cb){
                    _tagged_cb(m.conn->fd(), m.data.data(), m.data.size(), m.proto_tag);
                } else {
                    _msg_cb(m.conn->fd(), m.data.data(), m.data.size());
                }
            });
        _workers->start();
    }

    void start_io(){
        _io.reserve(_n_io);
        for (size_t i = 0; i < _n_io; ++i){
            _io.emplace_back(std::make_unique<IoReactor>(
                i,
                // on_open / on_close 在【io 线程】里执行。
                // 回调第一个参数就是 Reactor 的 id，所以直接 _io[id] 就能拿到属主，
                // 不需要在 accept 那边暂存「这个 fd 要交给谁」——
                // 谁执行的这段代码，谁就是属主，信息本来就带在调用栈里。
                [this](size_t id, int fd){
                    std::lock_guard<std::mutex> lk(_own_mtx);
                    _owner[fd] = _io[id].get();
                },
                [this](size_t /*id*/, int fd){
                    std::lock_guard<std::mutex> lk(_own_mtx);
                    _owner.erase(fd);
                },
                // ★ io → worker 的唯一出口。只有这一行代码能让业务跑起来，
                //   也正因为只有这一行，I/O 与业务被彻底隔开了。
                [this](const std::shared_ptr<actor::Mailbox>& mb, actor::Msg m){
                    return _workers && _workers->enqueue(mb, std::move(m));
                },
                _mailbox_cap, _idle_ms, _timer_kind, _proto_name));
        }
        for (auto& s : _io) s->start();

        // ★ 这条是「到底按什么配置在跑」的唯一权威记录。压测结果对不上时先看它。
        LOG_INFO("olpt started (skynet-form): io_threads=%zu workers=%zu "
                 "mailbox_cap=%zu timer=%s idle_ms=%lld proto=%s",
                 _io.size(), _n_worker, _mailbox_cap,
                 _timer_kind.c_str(), static_cast<long long>(_idle_ms.count()),
                 _proto_name.c_str());
    }

    void handle_accept(){
        for (;;){
            struct sockaddr_storage ss;
            socklen_t slen = sizeof(ss);
            
            const int cfd = ::accept4(_listen_fd, reinterpret_cast<sockaddr*>(&ss), &slen,
                                      SOCK_NONBLOCK | SOCK_CLOEXEC);
            if (cfd < 0){
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;   // 队列空了
                if (errno == EINTR) continue;
                if (errno == EMFILE || errno == ENFILE){
                    LOG_ERROR("fd exhausted: %s", std::strerror(errno));
                    break;
                }
                LOG_ERROR("accept4: %s", std::strerror(errno));
                break;
            }

            /**
             * ★ TCP_NODELAY：关掉 Nagle 算法
             *
             * Nagle 的规则是「上一个包没被 ACK 之前，小包先攒着」。
             * 在 loopback 上 RTT≈0.02ms 时它表现得无所谓，
             * 但只要业务是「一请求一响应」的小包交互（HTTP、WS 帧），
             * Nagle 会和客户端的延迟 ACK 撞在一起：
             *   服务端压着第二个小包不发 → 客户端等不到 → 等 40ms 才 ACK。
             * 这就是之前那个 ~41ms 台阶的来源。
             *
             * 我们自己已经在应用层做批处理（wbuf + EPOLLOUT 冲刷），
             * 内核再帮忙攒包纯属添乱，所以直接关掉。
             *
             * 失败不致命：老内核 / 特殊 socket 域可能不支持，忽略即可。
             */
            std::string peer_ip;
            uint16_t peer_Port = 0;
            char ip_buf[INET6_ADDRSTRLEN] = {0};
            
            if  (ss.ss_family == AF_INET){
                const auto* addr4 = reinterpret_cast<const sockaddr_in*>(&ss);
                ::inet_ntop(AF_INET,&addr4->sin_addr,ip_buf,sizeof(ip_buf));
                peer_ip = ip_buf;
                peer_Port = ::ntohs(addr4->sin_port);
            }else if(ss.ss_family == AF_INET6){
                const auto* addr6 = reinterpret_cast<const sockaddr_in6*>(&ss);
                ::inet_ntop(AF_INET6,&addr6->sin6_addr,ip_buf,sizeof(ip_buf));
                peer_ip = ip_buf;
                peer_Port = ::ntohs(addr6->sin6_port);
            }
            int one = 1;
            ::setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));

            dispatch(cfd,peer_ip,peer_Port);
        }
    }

    /**
     * @brief 轮询分发到 io 线程
     *
     * ★ 这里的轮询与「业务负载均衡」无关 —— 它只决定「哪条连接的字节
     *   由哪个 io 线程 recv」。因为 io 线程的耗时不随业务变化，
     *   轮询在这个维度上已经是足够好的策略，不需要也不应该变聪明。
     *   真正的负载均衡发生在 worker 侧（全局 ready 队列），见 mailbox.hpp。
     */
    void dispatch(int cfd,std::string peer_ip,uint16_t peer_port){
        if (_io.empty()){ ::close(cfd); return; }

        IoReactor* io = _io[_next].get();
        _next = (_next + 1) % _io.size();            // 主线程独占，无需原子

        // run_in_loop 是唯一合法的跨线程入口：
        // adopt() 里会改 _conns / epoll，那些只允许在属主线程里动。
        io->run_in_loop([io, cfd,peer_ip,peer_port]{ io->adopt(cfd,std::move(peer_ip),peer_port); });
    }

    size_t _n_io;
    size_t _next = 0;

    // worker 池与 mailbox 参数
    size_t _n_worker;
    size_t _mailbox_cap;

    std::unique_ptr<Epoll>                    _epoll;
    std::vector<std::unique_ptr<IoReactor>>   _io;
    std::unique_ptr<actor::WorkerPool>        _workers;

    // fd → 属主 io 线程，供 send 路由（跨线程读）
    std::mutex                           _own_mtx;
    std::unordered_map<int, IoReactor*>  _owner;
};