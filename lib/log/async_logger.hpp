
#pragma once

#include "log_common.hpp"
#include "spsc_ring.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdarg>
#include <cstdio>
#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <fcntl.h>
#include <sys/uio.h>
#include <unistd.h>

namespace logging {

class AsyncLogger {
public:
    static constexpr std::size_t kRingCap    = 256 * 1024;  // 每线程 256KB
    static constexpr std::size_t kMaxThreads = 64;          // 最多跟踪 64 个生产者
    /**
     * ★ 必须 >= kRingCap：
     *   若批量缓冲比环还小，遇到一条比缓冲还大的记录，read() 永远读不出来，
     *   环就卡死在那条上（生产者继续丢弃）。所以直接取环容量，
     *   保证「只要环非空，本轮至少能搬走一条」。
     */
    static constexpr std::size_t kBatchBytes = kRingCap;
    static constexpr std::size_t kBatchRecs  = 1024;        // 单次最多 1024 条
    static constexpr std::size_t kLineMax    = 4096;        // 单条日志上限

    /**
     * @param fd     目标（必须是 O_APPEND 打开，或单进程独占；否则交错）
     * @param level  低于该级别的日志直接丢弃（在拼字符串之前判定，省 CPU）
     * @param flush_ms 最长多久强制 fsync 一次。-1 = 不主动 fsync，只靠内核
     */
    AsyncLogger(int fd, Level level = Level::Info, int flush_ms = 1000)
        : _fd(fd)
        , _level(static_cast<int>(level))
        , _flush_ms(flush_ms)
        , _batch(static_cast<char*>(::operator new(kBatchBytes)))
        , _iovec_buf(static_cast<struct iovec*>(::operator new(sizeof(struct iovec) * kBatchRecs)))
    {
        _slots.reserve(kMaxThreads);
        _thread = std::thread([this] { run(); });
    }

    ~AsyncLogger() {
        shutdown();
        ::operator delete(_batch);
        ::operator delete(_iovec_buf);
    }

    AsyncLogger(const AsyncLogger&)            = delete;
    AsyncLogger& operator=(const AsyncLogger&) = delete;

    void set_level(Level lv) noexcept { _level.store(static_cast<int>(lv), std::memory_order_relaxed); }
    Level level() const noexcept { return static_cast<Level>(_level.load(std::memory_order_relaxed)); }

    bool enabled(Level lv) const noexcept {
        return static_cast<int>(lv) >= _level.load(std::memory_order_relaxed);
    }

    /**
     * @brief 业务线程调用：写一条日志
     *
     * 这个函数在热路径上，每一纳秒都要算：
     *   1. 级别判定（一次 relaxed load）
     *   2. 拿本线程的环（thread_local 指针，零开销）
     *   3. 格式化进栈上一块 4KB 缓冲（vsnprintf，不可避免）
     *   4. memcpy 进环
     *
     * 没有锁、没有系统调用、没有内存分配。
     */
    void log(Level lv, const char* fmt, ...) noexcept {
        if (!enabled(lv)) return;

        char line[kLineMax];
        int  n = 0;
        format_prefix(line, n, lv);

        va_list ap;
        va_start(ap, fmt);
        const int body = std::vsnprintf(line + n, sizeof(line) - static_cast<std::size_t>(n),
                                       fmt, ap);
        va_end(ap);
        if (body <= 0) return;
        n += body;
        if (static_cast<std::size_t>(n) >= sizeof(line) - 2) {
            n = static_cast<int>(sizeof(line)) - 2;   // 被截断，补一个换行
        }
        line[n++] = '\n';

        SpscRing* ring = local_ring();
        if (ring && !ring->write(line, static_cast<std::size_t>(n))) {
            _dropped.fetch_add(1, std::memory_order_relaxed);
        }
    }

    /**
     * @brief 把当前所有环里的数据立刻推到 fd
     *
     * ★ 可以在信号处理器里调用（只做 memcpy/write，不拿新的用户态锁……
     *   除了 _slots_mtx —— 严格说这已经不是 async-signal-safe。
     *   生产环境里信号处理器应当只置标志、由主循环调 flush()，
     *   本项目也按这个约定用（见 tcp_server 的 stop 路径）。
     */
    void flush() {
        drain_all();
        if (_fd >= 0) ::fsync(_fd);
    }
    /** @brief 丢了多少条（环满）。运维看这个值就知道要调大 kRingCap */
    std::uint64_t dropped() const noexcept {
        return _dropped.load(std::memory_order_relaxed);
    }

    /** @brief 已写出的字节数 */
    std::uint64_t bytes_written() const noexcept {
        return _bytes.load(std::memory_order_relaxed);
    }

    /** @brief 停止消费者线程；退出前把剩余数据写完 */
    void shutdown() {
        if (_stop.exchange(true)) return;
        if (_thread.joinable()) _thread.join();
        drain_all();
    }

private:
    // ------------------------------------------------------------------
    //  每个生产者线程的环
    // ------------------------------------------------------------------
    /**
     * ★ 为什么用 thread_local 缓存指针而不是每次查表：
     *   查表要加锁（_slots 会被新线程并发追加）。thread_local 拿到后
     *   就是一次指针解引用，纳秒级。这是整个设计的性能关键。
     *
     * ★ 为什么不能直接把环放进 thread_local：
     *   消费者线程需要访问所有环；thread_local 对象只有自己线程能拿到。
     *   所以环的生命周期由 logger 管（_slots 持有 unique_ptr），
     *   线程只缓存裸指针。
     *
     * ★ 潜在风险：线程退出后环还在（不回收），最多 kMaxThreads 个。
     *   短生命周期线程（每请求一线程）会耗尽槽位 —— 那种模型下
     *   应该在 drop 之前先复用空槽。本实现选择了「满了就丢弃 + 计数」，
     *   因为本项目用的是固定线程池，线程数不会爆炸。
     */
    SpscRing* local_ring() noexcept {
        static thread_local SpscRing* cached = nullptr;
        static thread_local const AsyncLogger* owner = nullptr;

        if (cached && owner == this) return cached;

        cached = acquire_ring();
        owner  = this;
        return cached;
    }

    SpscRing* acquire_ring() noexcept {
        std::lock_guard<std::mutex> lk(_slots_mtx);
        if (_slots.size() >= kMaxThreads) return nullptr;
        try {
            auto ring = std::make_unique<SpscRing>(kRingCap);
            SpscRing* raw = ring.get();
            _slots.push_back(std::move(ring));
            return raw;
        } catch (...) {
            return nullptr;   // 分配失败就不记日志，不能把业务线程一起弄死
        }
    }

    // ------------------------------------------------------------------
    //  消费者线程
    // ------------------------------------------------------------------
    void run() {
        using namespace std::chrono;

        auto last_fsync = steady_clock::now();

        while (!_stop.load(std::memory_order_relaxed)) {
            const std::size_t n = drain_all();

            if (_flush_ms >= 0) {
                const auto now = steady_clock::now();
                if (duration_cast<milliseconds>(now - last_fsync).count() >= _flush_ms) {
                    if (_fd >= 0) ::fsync(_fd);
                    last_fsync = now;
                }
            }

            // 没有数据就睡 1ms：让出 CPU，但延迟可控
            if (n == 0) {
                std::this_thread::sleep_for(milliseconds(1));
            }
        }

        drain_all();
        if (_fd >= 0) ::fsync(_fd);
    }

    /**
     * @brief 把所有环里现有的记录搬出来并 writev
     * @return 本轮写出的记录数
     */
    std::size_t drain_all() {
        // ★ _batch/_offsets 是共享的：消费者线程在跑，主线程也可能调 flush()。
        //   必须串行化，否则两块数据互相覆盖，写出去的日志会错乱。
        std::lock_guard<std::mutex> drain_lk(_drain_mtx);

        std::size_t total_recs = 0;

        // 快照槽位：消费者是唯一会读 _slots 内容的地方（生产者只追加）
        // 但追加发生在业务线程 → 仍然要锁一下拿快照，避免读到一半 vector 扩容
        std::vector<SpscRing*> rings;
        {
            std::lock_guard<std::mutex> lk(_slots_mtx);
            rings.reserve(_slots.size());
            for (auto& p : _slots) rings.push_back(p.get());
        }

        for (SpscRing* ring : rings) {
            for (;;) {
                std::size_t total = 0;
                std::size_t nrec = ring->read(_batch, kBatchBytes,
                                              _offsets, kBatchRecs, total);
                if (nrec == 0) break;

                // 拼 iovec：每条记录一段
                for (std::size_t i = 0; i < nrec; ++i) {
                    _iovec_buf[i].iov_base = _batch + _offsets[i * 2];
                    _iovec_buf[i].iov_len  = _offsets[i * 2 + 1];
                }

                writev_all(_iovec_buf, nrec);
                total_recs += nrec;
            }
        }
        return total_recs;
    }

    /** @brief writev 可能部分写（fd 非阻塞或信号打断），循环直到写完 */
    void writev_all(struct iovec* iov, std::size_t n) noexcept {
        if (_fd < 0) {
            _bytes.fetch_add(0, std::memory_order_relaxed);
            return;
        }

        std::size_t done = 0;
        while (done < n) {
            const ssize_t w = ::writev(_fd, iov + done, static_cast<int>(n - done));
            if (w < 0) {
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) {
                    // 非阻塞 fd 且满了：这批数据没地方放，直接丢（计数）
                    _dropped.fetch_add(n - done, std::memory_order_relaxed);
                    return;
                }
                return;   // EPIPE 等：日志写不出去，除了吞下没别的办法
            }
            if (w == 0) return;

            std::uint64_t written = static_cast<std::uint64_t>(w);

            // 消费掉已写的字节数，可能跨过若干整个 iovec
            std::size_t left = static_cast<std::size_t>(w);
            while (done < n && left >= iov[done].iov_len) {
                left -= iov[done].iov_len;
                ++done;
            }
            if (done < n && left > 0) {
                // 部分写了当前段
                iov[done].iov_base = static_cast<char*>(iov[done].iov_base) + left;
                iov[done].iov_len -= left;
            }
            _bytes.fetch_add(written, std::memory_order_relaxed);
        }
    }

    int                                _fd;
    std::atomic<int>                   _level;
    int                                _flush_ms;

    std::vector<std::unique_ptr<SpscRing>> _slots;
    std::mutex                             _slots_mtx;
    std::mutex                             _drain_mtx;

    char*                              _batch;
    struct iovec*                      _iovec_buf;
    std::uint32_t                      _offsets[kBatchRecs * 2]{};

    std::atomic<bool>          _stop{false};
    std::atomic<std::uint64_t> _dropped{0};
    std::atomic<std::uint64_t> _bytes{0};
    std::thread                _thread;
};

} // namespace logging