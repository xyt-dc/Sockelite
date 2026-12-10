#pragma once



#include "server/tcp_server.hpp"
#include "Connection.hpp"
#include "epoll.hpp"
#include "Iothread_pool.hpp"
#include "timer/idle_scanner.hpp"   // 空闲超时：TimerQueue 的接线层
#include "log/log.hpp"              // LOG_* 宏：未 init 时自动回落到 stderr

#include <atomic>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>


// ============================================================================
//  OldSubReactor —— 一个线程 + 一个 Epoll + 一张连接表
// ============================================================================
class OldSubReactor{
public:
    using Task = std::function<void()>;

    static constexpr int    kMaxEvents = 1024;
    static constexpr int    kWaitMs    = 100;
    static constexpr size_t kReadBuf   = 4096;
    // LT 模式下的读配额：一次事件最多搬这么多字节就让路，
    // 没搬完的靠下一次 EPOLLIN 继续（LT 会一直报，安全）。
    static constexpr size_t kReadQuota = 64 * 1024;

    explicit OldSubReactor(size_t id,
                        TcpServerBase::MessageCallback msg_cb,
                        std::function<void(size_t,int)> on_open,
                        std::function<void(size_t,int)> on_close,
                        size_t pool_threads = 1,
                        size_t queue_cap = 1024,
                        std::chrono::milliseconds idle_timeout = std::chrono::milliseconds{0},
                        std::string timer_kind = "scan")
        : _id(id)
        , _msg_cb(std::move(msg_cb))
        , _on_open(std::move(on_open))
        , _on_close(std::move(on_close))
    {
        if(pool_threads > 0) _pool = std::make_unique<IoThreadPool>(pool_threads,queue_cap);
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

    ~OldSubReactor(){
        stop();
        if(_pool) _pool->shutdown();
        if (_wake_fd >= 0){ ::close(_wake_fd); _wake_fd = -1; }
    }

    OldSubReactor(const OldSubReactor&) = delete;
    OldSubReactor& operator=(const OldSubReactor&) = delete;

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
    void adopt(int cfd){
        if (_running == false || cfd < 0){ ::close(cfd); return; }

        // fd 已经是 SOCK_NONBLOCK | SOCK_CLOEXEC（accept4 保证）
        auto conn = std::make_shared<Connection>(cfd);

        if (!_epoll->add(cfd, EPOLLIN)){
            // 交给 Connection 析构去 close，我们不碰裸 close
            return;
        }
        _conns.emplace(cfd, std::move(conn));

        // ★ 新连接一建就进定时器，不能等第一次 recv 才注册：
        //   「连上但一直不说话」的连接永远不会有 recv，
        //   不在这里注册就永远不会被扫到 → 06_timer.sh 阶段 [1] 必红。
        if (_scanner) _scanner->touch(cfd);

        // ★ 连接进出只有 DEBUG：默认 info 下不输出，不干扰压测。
        //   要排查「连接跑去了哪个 shard」「fd 号对不对」时开 --log-level=debug。
        LOG_DEBUG("sub#%zu adopt fd=%d", _id, cfd);

        if (_on_open) _on_open(_id, cfd);
    }

    /** 本线程内的发送（业务回调里通常会走这条） */
    void send(int fd, const char* data, size_t n){
        if (fd < 0 || data == nullptr || n == 0) return;
        auto it = _conns.find(fd);
        if (it == _conns.end()) return;
        flush(it->second, data, n);
    }

private:
    // ------------------------------------------------------------------
    //  线程主循环
    // ------------------------------------------------------------------
    void loop(){
        tls_current = this;                 // 让 run_in_loop 能识别"这是我自己的线程"

        // ★ 进程启动时每个 sub 只打一次：用于确认「N 个 shard 真的起来了」
        //   以及排查「某个 shard 线程根本没跑」这类事故（压测时最隐蔽的一种）。
        LOG_INFO("sub#%zu reactor started, pool_threads=%zu",
                 _id, (_pool ? 1u : 0u));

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

            // 收尾：把本轮积压的跨线程任务跑掉
            do_pending();

            // ---- 定时扫描：到点才扫，不是每轮都扫 ----
            // ★ 这是 OLPT 相比 EpollServer 最爽的一处：
            //   _conns 和 _scanner 都是本线程独占，不需要任何锁。
            //   EpollServer 必须「持锁收集 → 放锁 → 逐个删」，
            //   这里连那一轮加锁都可以省掉。
            const TimerPoint now = TimerClock::now();
            if (now >= next_scan){
                evict_idle(now);
                next_scan = now + kTimerTick;
            }
        }

        // 退出：把所有连接摘干净（erase 触发 ~Connection → ::close）
        for (auto& kv : _conns) _epoll->del(kv.first);
        _conns.clear();
        tls_current = nullptr;
    }

    // ------------------------------------------------------------------
    //  读 / 分帧
    // ------------------------------------------------------------------
    void handle_read(int fd){
        auto it = _conns.find(fd);
        if (it == _conns.end()) return;
        std::shared_ptr<Connection> conn = it->second;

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

                if (!dispatch_data(conn, fd, buf, static_cast<size_t>(n))) return;
                if (_conns.find(fd) == _conns.end()) return;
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

    /**
     * 把本次 recv 到的字节交给业务回调。TCP 不保留消息边界；
     * 需要完整消息的协议应由业务层自行缓存和解析。
     */
    bool dispatch_data(const std::shared_ptr<Connection>& conn,
                       int fd, const char* data, size_t len){
        if (!_msg_cb) return true;

        // ── 没挂池子：I/O 线程自己跑（对照组行为）──
        if (!_pool){
            _msg_cb(fd, data, len);
            return true;
        }

        // ── 挂池子：投递到本 shard 的 worker ──
        // recv 缓冲区在本次 handle_read 返回后失效，因此需要复制数据。
        const std::string payload(data, len);
        // 捕获 shared_ptr 而不是裸 fd：
        //   持池期间 Connection 不会被析构 ⇒ fd 不会被 close
        //   ⇒ 内核不可能把这个号发给新连接 ⇒ 不存在「写到别人连接上」的 fd 复用灾难
        auto task = [this, fd, conn, payload]{
            if (conn->closed()) return;      // 期间被 reactor 关了，别白跑
            _msg_cb(fd, payload.data(), payload.size());
        };

        if (_pool->submit(std::move(task))) return true;

        // 队列满时断开连接，避免静默丢弃字节流中的一段数据。
        //
        //   ⚠ 这条必须是 WARN 而不是 DEBUG：队列满意味着「服务端已经扛不住」，
        //   默认 info 下也要能看见，否则压测只表现为「莫名其妙少了几个连接」。
        LOG_WARN("sub#%zu backpressure: queue full, drop fd=%d", _id, fd);
        close_conn(fd);
        return false;
    }

    // ------------------------------------------------------------------
    //  写 / wbuf
    // ------------------------------------------------------------------
    void flush(const std::shared_ptr<Connection>& conn, const void* data, size_t n){
        if (!conn || conn->closed()) return;
        const int fd = conn->fd();
        if (fd < 0) return;

        // ★ fd 复用防护（挂上业务池之后才致命，之前 flush 只在属主线程被调用）
        //
        //   worker 手里的 shared_ptr 会延长 Connection 的寿命，所以 reactor 那边
        //   close_conn 摘掉连接、::close(fd) 之后，这个对象的 closed() 仍然是 false。
        //   而 Linux 的 fd 号是最低可用优先 —— 这个号极可能已经被 accept 给了新连接。
        //   此时若还往 fd 里 send，数据就直接串到别人的会话上。
        //
        //   所以必须同时校验「还在表里」且「还是同一个对象」。
        {
            auto it = _conns.find(fd);
            if (it == _conns.end() || it->second != conn) return;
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
        std::shared_ptr<Connection> conn = it->second;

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
    void close_conn(int fd){
        // ★ 顺序：先 del 再 close(fd)。
        //   反过来会有一个窗口：close 后 fd 号被 accept 重新用掉，
        //   此时 epoll_ctl(DEL, 同一个号) 摘掉的是【新连接】的 epitem ——
        //   新连接从此从 epoll 消失，不报错、不关闭、客户端超时。
        //
        // ★ 定时器记录必须最先摘：fd 关掉后号会被内核复用，
        //   若定时器里还留着旧记录，下一次扫描会把这个号「踢」一次 ——
        //   而它现在是别人的连接。
        if (_scanner) _scanner->remove(fd);

        // 打印在真正 erase 之前：此时 fd 还没被 close，号是可信的。
        // erase 之后 Connection 析构才 ::close，那时候再说 fd 号已经没意义了。
        LOG_DEBUG("sub#%zu close fd=%d", _id, fd);

        _epoll->del(fd);
        if (_on_close) _on_close(_id, fd);
        auto it = _conns.find(fd);
        if (it != _conns.end()) _conns.erase(it);   // 引用归零 → ~Connection → ::close
    }

    /**
     * ★ 空闲连接回收 —— 这里是全项目唯一比 EpollServer 更简单的地方（）
     *
     * EpollServer 版本必须三步：持锁只读收集 → 放锁 → 逐个删。
     * 那两个额外的步骤全是为了「别的线程可能在同时候改 _conns」。
     *
     * OldSubReactor 不需要：_conns / _scanner 都是本线程私有，
     * 没有第二个线程能同时动它们，所以可以一边遍历一边删。
     * 这就是「one loop per thread」比「单 reactor + 全局锁」优越的根源：
     * 不是锁变快了，是锁根本不存在。
     */
    void evict_idle(TimerPoint now){
        if (!_scanner || !_scanner->enabled()) return;

        IdleScanner::IdList expired;
        _scanner->collect(now, expired);     // 零锁，直接收集
        // 只打一行汇总而不是每个 fd 一行：一次扫掉上千个超时连接时，
        // 逐条日志会把日志环直接灌满，反而看不到关键事件。
        if (!expired.empty()){
            LOG_DEBUG("sub#%zu idle-evict %zu conn(s)", _id, expired.size());
        }
        for (int fd : expired) close_conn(fd);
    }

    // ------------------------------------------------------------------
    //  跨线程队列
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
    TcpServerBase::MessageCallback      _msg_cb;
    std::function<void(size_t,int)>     _on_open;    // 通知主 Reactor：fd 归属变了
    std::function<void(size_t,int)>     _on_close;

    std::unique_ptr<Epoll> _epoll;
    int                    _wake_fd = -1;

    // ★ 线程私有，全部无锁
    std::unordered_map<int, std::shared_ptr<Connection>> _conns;

    // 空闲超时扫描器。和 _conns 同属「本线程独占资源」，
    // 所以它的 collect/remove/touch 全部不需要加锁。
    std::unique_ptr<IdleScanner> _scanner;

    // 业务线程池（可选）。nullptr = 不挂池子，业务直接在 I/O 线程里跑。
    // 声明在 _conns 之后 ⇒ 析构时先于 _conns 销毁；析构函数里还会显式 shutdown 一遍兜底。
    std::unique_ptr<IoThreadPool> _pool;

    // 生产者可能来自任意线程，只有这一把锁
    std::mutex           _q_mtx;
    std::vector<Task>    _q;

    std::thread          _th;
    std::atomic<bool>    _running{true};

    // 每个线程自己知道自己是谁的 Reactor
    static thread_local OldSubReactor* tls_current;
};

inline thread_local OldSubReactor* OldSubReactor::tls_current = nullptr;


// ============================================================================
//  OLPT_OldServer —— 主 Reactor：只 accept，不碰任何业务
// ============================================================================
class OLPT_OldServer : public TcpServerBase{
public:
    static constexpr int    kMaxEvents = 1024;
    static constexpr int    kWaitMs    = 100;

    /**
     * @param port         监听端口
     * @param n_sub        从 Reactor 数量（真正决定 I/O 并行度的是这个）
     * @param pool_threads 每个从 Reactor 挂几个业务线程
     *                     1 = 标准形态（推荐）；0 = 不挂（业务在 I/O 线程里跑，对照组）
     * @param queue_cap    每个业务池的待办队列容量
     */
    explicit OLPT_OldServer(int port,
                         size_t n_sub = std::thread::hardware_concurrency(),
                         size_t pool_threads = 1,
                         size_t queue_cap = 1024)
        : TcpServerBase(port)
        , _n_sub(n_sub == 0 ? 1 : n_sub)
        , _pool_threads(pool_threads)
        , _queue_cap(queue_cap == 0 ? 1 : queue_cap)
    {}

    ~OLPT_OldServer() override {
        // 先停从 Reactor：它们的线程还在跑业务回调，
        // 不能让它们在本对象成员析构之后才结束
        for (auto& s : _subs) if (s) s->stop();
        _subs.clear();
        { std::lock_guard<std::mutex> lk(_own_mtx); _owner.clear(); }
    }

    size_t sub_count() const noexcept { return _n_sub; }

    /**
     * @brief 下发空闲超时到每个从 Reactor
     *
     * ★ 缺陷 F：主 Reactor 不持有任何连接，所以超时策略必须「下发」下去。
     *   每个 Sub 自己扫自己的 _conns —— 这正是 OLPT 的正确形态。
     *   如果反过来让主线程扫一张全局表，就退化成「单 reactor + 全局锁」，
     *   N 个线程白开了。
     *
     * ★ 必须在 start() 之前调用才能生效。
     *   _subs 在 start_subs 里才创建，那之前调用只是把值存进 _idle_ms，
     *   start_subs 时再逐个传给 OldSubReactor 构造函数。
     *   已经跑起来之后调用也不出错：走 run_in_loop 回到属主线程再改，
     *   因为 _scanner 是本线程独占资源，跨线程直接改就是数据竞争。
     */
    void set_idle_timeout(std::chrono::milliseconds ms) override{
        TcpServerBase::set_idle_timeout(ms);
        for (auto& s : _subs){
            if (!s) continue;
            OldSubReactor* p = s.get();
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
     * ★ 为什么是常量 true 而不是遍历 _subs：
     *   bench_server 的调用顺序是 set_idle_timeout() → supports_...() → start()，
     *   而 _subs 要到 start_subs 里才创建。那一刻遍历得到的是空表 →
     *   在【正确实现】上返回 false，真实现反被拒绝，比假绿更糟。
     *   语义应该是「本模型有没有定时器扫描这回事」，OLPT 恒为 true。
     */
    bool supports_idle_timeout() const noexcept{ return true; }

protected:
    // ------------------------------------------------------------------
    //  主 Reactor 主循环
    // ------------------------------------------------------------------
    void run_loop() override {
        if (!init_listen_nonblock()) return;

        _epoll = std::make_unique<Epoll>(EPOLL_CLOEXEC, kMaxEvents);
        if (!_epoll->add(_listen_fd, EPOLLIN)){
            LOG_ERROR("epoll add listen failed");
            return;
        }

        start_subs();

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

        for (auto& s : _subs) if (s) s->stop();
    }

    // ------------------------------------------------------------------
    //  send 门面：把字节路由到 fd 的属主线程
    // ------------------------------------------------------------------
    void send_wbuf(int fd, const void* data, size_t n) override {
        if (fd < 0 || data == nullptr || n == 0) return;

        OldSubReactor* sub = nullptr;
        {
            std::lock_guard<std::mutex> lk(_own_mtx);
            auto it = _owner.find(fd);
            if (it == _owner.end()) return;          // 连接已死，丢弃
            sub = it->second;
        }

        const std::string payload(static_cast<const char*>(data), n);
        sub->run_in_loop([sub, fd, payload]{
            sub->send(fd, payload.data(), payload.size());
        });
    }

private:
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

    void start_subs(){
        _subs.reserve(_n_sub);
        for (size_t i = 0; i < _n_sub; ++i){
            // on_open / on_close 在【从线程】里执行。
            // 回调第一个参数就是 Reactor 的 id，所以直接 _subs[id] 就能拿到属主，
            // 不需要在 accept 那边暂存「这个 fd 要交给谁」——
            // 谁执行的这段代码，谁就是属主，信息本来就带在调用栈里。
            _subs.emplace_back(std::make_unique<OldSubReactor>(
                i, _msg_cb,
                [this](size_t id, int fd){
                    std::lock_guard<std::mutex> lk(_own_mtx);
                    _owner[fd] = _subs[id].get();
                },
                [this](size_t /*id*/, int fd){
                    std::lock_guard<std::mutex> lk(_own_mtx);
                    _owner.erase(fd);
                },
                _pool_threads, _queue_cap, _idle_ms, _timer_kind));
        }
        for (auto& s : _subs) s->start();

        // ★ 这条是「OLPT 到底按什么配置在跑」的唯一权威记录：
        //   shard 数、每 shard 业务线程数、定时器实现。压测结果对不上时，
        //   先看这一行，比自己数线程快得多。
        LOG_INFO("olpt started: shards=%zu pool_per_sub=%zu queue_cap=%zu "
                 "timer=%s idle_ms=%lld",
                 _subs.size(), _pool_threads, _queue_cap,
                 _timer_kind.c_str(), static_cast<long long>(_idle_ms.count()));
    }

    void handle_accept(){
        for (;;){
            const int cfd = ::accept4(_listen_fd, nullptr, nullptr,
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
            dispatch(cfd);
        }
    }

    /** 轮询分发：只入队，绝不在这里碰从 Reactor 的表 */
    void dispatch(int cfd){
        if (_subs.empty()){ ::close(cfd); return; }

        OldSubReactor* sub = _subs[_next].get();
        _next = (_next + 1) % _subs.size();          // 主线程独占，无需原子

        // run_in_loop 是唯一合法的跨线程入口：
        // adopt() 里会改 _conns / epoll，那些只允许在属主线程里动。
        sub->run_in_loop([sub, cfd]{ sub->adopt(cfd); });
    }

    size_t _n_sub;
    size_t _next = 0;

    // 每个从 Reactor 的业务池参数（只在 start_subs 时读一次）
    size_t _pool_threads;
    size_t _queue_cap;

    std::unique_ptr<Epoll>                   _epoll;
    std::vector<std::unique_ptr<OldSubReactor>> _subs;

    // fd → 属主从 Reactor，供 send 路由（跨线程读）
    std::mutex                           _own_mtx;
    std::unordered_map<int, OldSubReactor*> _owner;
};
