#pragma once


#include "Connection.hpp"
#include "blocking_queue.hpp"   // ★ ready 队列后端（moodycamel ConcurrentQueue）
#include "log/log.hpp"          // LOG_WARN / LOG_ERROR / LOG_INFO

#include <atomic>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace actor {

// ============================================================================
//  Msg —— io 线程与 worker 之间唯一的通信单元
// ============================================================================
enum class MsgType : uint8_t {
    Recv,   // io → worker：这条连接上收到了 data
    Close,  // io → worker：连接即将消失，业务可在此做收尾（落盘 / 记账 / 通知）
};

struct Msg {
    MsgType                     type = MsgType::Recv;
    std::shared_ptr<Connection> conn;   // ★ 会话身份 + 同时钉住 fd 不被复用
    std::string                 data;   // Recv 的字节流；Close 时为空
    /**
     * ★ 协议标签：由插件提供（proto::IProtocol::tag()），内核【不解释】它。
     *
     *   为什么必须带上：HTTP 的消息体是纯文本请求，WS 的消息体是
     *   [opcode 1 字节][payload]，两者业务侧要用的解析器不同。
     *   但内核不允许按「协议名」分支（那就又焊死了），所以只透传一个整数，
     *   由业务层自己建 tag → 处理器 的表。
     *
     *   这就是「内核不认识协议，但协议信息没丢」的做法。
     */
    uint8_t                     proto_tag = 0;
};



// ============================================================================
//  Mailbox —— 一条连接的待办队列
// ============================================================================
class Mailbox {
public:
    enum class Push : uint8_t {
        NeedReady,      // 已入队，且此前不在 ready 队列里 → 调用方必须把它塞进 _ready
        AlreadyReady,   // 已入队，但已经在 ready 队列里 → 调用方什么都不用做
        Overflow,       // 超过硬上限 → 调用方应当断开这条连接（背压）
        Dropped,        // mailbox 已关闭 → 静默丢弃
    };

    // 告警阈值起点（对标 skynet 的 MQ_OVERLOAD 1024）
    static constexpr size_t kOverloadWarnBase = 1024;
    static constexpr size_t kOverloadGrowth   = 2;

    explicit Mailbox(size_t hard_cap = 4096)
        : _hard_cap(hard_cap == 0 ? 1 : hard_cap)
        , _warn_threshold(kOverloadWarnBase > hard_cap ? hard_cap : kOverloadWarnBase)
    {}

    Mailbox(const Mailbox&) = delete;
    Mailbox& operator=(const Mailbox&) = delete;

    /** 生产者：io 线程 */
    Push push(Msg m) {
        std::lock_guard<std::mutex> lk(_mtx);

        if (_closed) return Push::Dropped;

        // ── 背压第一级：超硬上限直接拒绝，由调用方断开连接 ──
        //    为什么不无限堆积：mailbox 变长只说明「这条连接的业务跑不过来」，
        //    继续收字节只会把内存拖垮，最后是整机 OOM 而不是一条连接被踢。
        if (_q.size() >= _hard_cap) {
            ++_rejected;
            return Push::Overflow;
        }

        _q.push_back(std::move(m));
        ++_accepted;

        // ── 背压第二级：只告警不拒绝（skynet 的 "May overload" 思路）──
        //    告警阈值倍增，避免「持续繁忙」把日志刷爆。
        //    ★ 与 skynet 的一处刻意差异：skynet 排空后不重置阈值，
        //      一次尖峰会把后续告警永久静音；这里排空即复原。
        if (_q.size() > _warn_threshold) {
            LOG_WARN("mailbox overload: len=%zu threshold=%zu rejected=%llu",
                     _q.size(), _warn_threshold,
                     static_cast<unsigned long long>(_rejected.load()));
            _warn_threshold *= kOverloadGrowth;
        }

        // ── 独占权：已经在 ready 里就不要再塞一次，否则同一 mailbox 会被两个 worker 同时持有 ──
        if (_in_ready) return Push::AlreadyReady;
        _in_ready = true;
        return Push::NeedReady;
    }

    /**
     * @brief worker 已持有独占权，取至多一批消息到 out
     * @param weight <0 → 只跑 1 条（低延迟）；>=0 → len >> weight（高吞吐）
     * @return true  = 本批非空（调用方需要执行它们）
     *         false = 队列已空
     */
    bool take_batch(std::vector<Msg>& out, int weight) {
        std::lock_guard<std::mutex> lk(_mtx);
        if (_q.empty()) return false;

        size_t n = _q.size();
        if (weight >= 0) {
            n >>= weight;
        } else {
            n = 1;
        }
        if (n == 0) n = 1;      // len 小于 2^weight 时 n 会变成 0，至少跑 1 条

        for (size_t i = 0; i < n && !_q.empty(); ++i) {
            out.push_back(std::move(_q.front()));
            _q.pop_front();
        }
        ++_batches;
        return true;
    }

    /**
     * @brief ★ worker 把这一批业务【跑完之后】调用：交还独占权
     *
     * 这是 _in_ready 唯一的清零点。调用点必须在 handler 循环之后，
     * 早一行就意味着「业务还没跑完，别人就能接手」—— 顺序保证立刻破掉。
     *
     * @return true  = 队列里还有活，调用方必须把它重新塞回全局 ready 队列
     *         false = 已排空，_in_ready 已清除，直接丢掉引用即可
     */
    bool release() {
        std::lock_guard<std::mutex> lk(_mtx);
        if (!_q.empty()) return true;       // 还有活，令牌继续有效，入队后换人跑
        _in_ready = false;
        if (!_closed) {
            // 排空即复原告警阈值：一次尖峰不应该把后续告警永久静音
            _warn_threshold = (kOverloadWarnBase > _hard_cap ? _hard_cap : kOverloadWarnBase);
        }
        return false;
    }

    /**
     * io 线程关闭连接时调用：之后的 push 一律 Dropped，未处理的业务字节丢弃。
     *
     * ★ 必须保留已入队的 Close 通知：io 线程的投递顺序是
     *      push(Close)  →  close()
     *   如果这里无脑 _q.clear()，刚投进来的 Close 会被同一把锁清掉，
     *   业务永远收不到「连接没了」—— 这个坑非常容易踩。
     */
    void close() {
        std::lock_guard<std::mutex> lk(_mtx);
        if (_closed) return;
        _closed = true;

        // 只保留控制类消息（Close），业务字节一律丢弃
        std::deque<Msg> keep;
        for (auto& m : _q) {
            if (m.type == MsgType::Close) keep.push_back(std::move(m));
        }
        _q.swap(keep);
    }

    bool closed() const {
        std::lock_guard<std::mutex> lk(_mtx);
        return _closed;
    }

    size_t size() const {
        std::lock_guard<std::mutex> lk(_mtx);
        return _q.size();
    }

    unsigned long long rejected() const { return _rejected.load(); }

private:
    mutable std::mutex _mtx;
    std::deque<Msg>    _q;
    size_t             _hard_cap;
    size_t             _warn_threshold;
    bool               _in_ready = false;   // ★ 独占权的全部实现就是这一个 bool
    bool               _closed   = false;

    std::atomic<unsigned long long> _accepted{0};
    std::atomic<unsigned long long> _rejected{0};
    std::atomic<unsigned long long> _batches{0};
};

// ============================================================================
//  WorkerPool —— M 个 worker 抢一个全局 ready 队列
//
//  ★ 这个类里的 ready 队列才是全服务器唯一的「跨线程调度结构」。
//    Mailbox::_mtx 是【每条连接私有】的（严格 1 个 io 线程 + 1 个 worker，
//    几乎不争）；而这里的队列是 N 个 io 线程 + M 个 worker 全都要碰的，
//    原来的实现用一把全局 mutex 保护它 —— 那才是锁热点。
//    现在底层换成 moodycamel::ConcurrentQueue，生产者之间、生产者与
//    消费者之间都不再共享锁；condvar 也一并删掉，阻塞语义由队列自带。
// ============================================================================
class WorkerPool {
public:
    using Handler = std::function<void(const Msg&)>;

    // ready 队列容量上界。
    // ★ 它必须 >= 服务的并发连接数：一条连接的 mailbox 靠 Mailbox::_in_ready
    //   保证在 ready 队列里【最多出现一次】，所以队列长度上界 = 连接数。
    //   65536 覆盖单机常规场景（每条目仅一个 shared_ptr），连接数更大时调大。
    static constexpr size_t kReadyQueueCap = 1u << 16;

    WorkerPool(size_t n_threads, Handler handler)
        : _n_threads(n_threads == 0 ? 1 : n_threads)
        , _handler(std::move(handler))
        , _ready(kReadyQueueCap)
    {}

    ~WorkerPool() { stop(); }

    WorkerPool(const WorkerPool&) = delete;
    WorkerPool& operator=(const WorkerPool&) = delete;

    void start() {
        if (!_threads.empty()) return;
        _threads.reserve(_n_threads);
        for (size_t i = 0; i < _n_threads; ++i) {
            _threads.emplace_back([this, i] { worker_loop(i); });
        }
    }

    void stop() {
        // exchange 保证幂等：重复调用（析构 + 显式调用）只生效一次
        if (!_running.exchange(false)) return;

        // close() 会精确唤醒【全部】阻塞在 pop() 上的 worker，
        // 语义等价于原来的 _cv.notify_all()，但不再需要 condvar。
        _ready.close();

        for (auto& t : _threads) {
            if (t.joinable()) t.join();
        }
        _threads.clear();
    }

    size_t thread_count() const noexcept { return _n_threads; }

    /**
     * @brief 生产者入口（任意 io 线程调用）
     * @return false = mailbox 溢出或 ready 队列过载，调用方应当断开该连接
     */
    bool enqueue(const std::shared_ptr<Mailbox>& mb, Msg m) {
        if (!mb) return true;

        switch (mb->push(std::move(m))) {
            case Mailbox::Push::Overflow:
                return false;
            case Mailbox::Push::Dropped:
            case Mailbox::Push::AlreadyReady:
                return true;
            case Mailbox::Push::NeedReady:
                break;
        }

        // ★ 这里【绝对不能】用阻塞版 push：enqueue 是在 io 线程里调的，
        //   阻塞它等于把整条 reactor 停住 —— 一个慢 worker 反过来卡死收包，
        //   这是最典型的架构性死锁。所以用 try_push，满了按过载处理。
        if (_ready.try_push(mb)) return true;

        // try_push 失败有两种原因，必须分开处理：
        //   ① 队列已 close（正在停机）→ 静默丢弃，不该去断用户连接
        //   ② 真的满了 → 过载，返回 false 让调用方 close_conn
        if (_ready.closed()) return true;

        LOG_ERROR("ready queue overflow (cap=%zu) —— 该值必须 >= 并发连接数",
                  _ready.capacity());
        return false;
    }

private:
    /**
     * ★ skynet 的 weight 表：同一批 worker 上交替「抢延迟」和「抢吞吐」
     *   前 4 次只跑 1 条 → 交互式请求（echo）能被立刻回应
     *   之后 0/1/2/3 轮转 → 批量型连接越跑越大，摊薄调度开销
     *   这解决的是「一批小消息挤在一条长队列里」时的延迟抖动，
     *   和「谁分到哪条连接」无关 —— 那件事已经由全局队列解决了。
     */
    static int weight_of(uint64_t tick) {
        static const int kTable[32] = {
            -1, -1, -1, -1,
             0,  0,  0,  0,
             1,  1,  1,  1,  1,  1,  1,  1,
             2,  2,  2,  2,  2,  2,  2,  2,
             3,  3,  3,  3,  3,  3,  3,  3,
        };
        return kTable[tick & 31u];
    }

    std::shared_ptr<Mailbox> pop_ready() {
        // ★ 一行替代了原来的「unique_lock + 谓词 wait + 双重判空」：
        //   pop() 阻塞到有元素或队列被 close()，返回 false 表示后者。
        //   「关闭后先把剩余元素交完、真空了才返回 false」这个语义
        //   由 BlockingQueue 保证，和原来 _cv.wait 的谓词完全等价。
        std::shared_ptr<Mailbox> mb;
        if (_ready.pop(mb)) return mb;
        return nullptr;
    }

    void worker_loop(size_t wid) {
        LOG_INFO("worker#%zu started", wid);

        std::vector<Msg> batch;
        uint64_t         tick = wid;    // 各 worker 的相位错开，避免全表同步

        for (;;) {
            std::shared_ptr<Mailbox> mb = pop_ready();
            if (!mb) break;             // 停止且队列已空

            batch.clear();
            mb->take_batch(batch, weight_of(tick++));

            for (const Msg& m : batch) {
                if (!_handler) continue;
                try {
                    _handler(m);
                } catch (const std::exception& e) {
                    LOG_ERROR("worker#%zu handler threw: %s", wid, e.what());
                } catch (...) {
                    LOG_ERROR("worker#%zu handler threw unknown", wid);
                }
            }

            // ★★★ 顺序铁律：release() 必须在上面这批 handler 全部跑完之后。
            //   提前释放 = 同一条连接的消息可能被两个 worker 并发执行。
            //   这一步仍然要放在 take_batch 之后：release() 自己会拿 mailbox 锁，
            //   和 take_batch 的锁区间不能重叠（否则同一线程重复加锁 → 死锁）。
            const bool more = mb->release();

            // 还有剩余 → 归还独占权，让下一个空闲 worker 接手
            if (more && _running.load(std::memory_order_relaxed)) {
                // ★ 这里传的是【左值】而不是 std::move(mb)：try_push 的参数是
                //   按值传递，失败时那个临时对象会被销毁，而 mb 仍然有效。
                //   若写成 try_push(std::move(mb))，失败后 mb 已是空指针，
                //   后面的兜底 push 会把 nullptr 塞进队列 —— 这条连接就永久丢了。
                if (!_ready.try_push(mb)) {
                    if (_ready.closed()) break;    // 停机中：丢掉即可
                    // 数学上不可达：队列长度 <= 连接数，只要容量配够就不会满。
                    // 真到了这里说明容量配错，宁可阻塞也绝不丢这条连接的后续消息。
                    LOG_ERROR("ready queue full (cap=%zu) at worker#%zu, blocking",
                              _ready.capacity(), wid);
                    _ready.push(std::move(mb));
                }
            }
        }

        LOG_INFO("worker#%zu stopped", wid);
    }

    size_t  _n_threads;
    Handler _handler;

    // ★ 全局 ready 队列（io 生产者 / worker 消费者）。
    //   成员声明顺序 = 构造顺序，析构逆序 —— _threads 在其后声明，
    //   所以线程先被销毁，队列后销毁，不会出现线程访问已析构队列。
    BlockingQueue<std::shared_ptr<Mailbox>> _ready;

    std::vector<std::thread> _threads;
    std::atomic<bool>        _running{true};
};

} // namespace actor