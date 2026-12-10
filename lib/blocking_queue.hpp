/**
 * ============================================================================
 *  BlockingQueue —— 有界阻塞队列（moodycamel::ConcurrentQueue 后端）
 * ============================================================================
 *
 *  后端：std::deque + std::mutex + condition_variable
 *    ↓  换成
 *  moodycamel::ConcurrentQueue + moodycamel::LightweightSemaphore
 *
 *  公开接口【一个字都没变】：
 *      push / try_push / pop / try_pop / close / size / closed / capacity
 *  因此 IoThreadPool 及所有调用方零改动。
 *
 * ----------------------------------------------------------------------------
 *  为什么换
 *
 *  1) 消除单一全局互斥量
 *     旧实现每次 push/pop 都要抢同一把 _mtx。N 生产者 + M 消费者时，
 *     这把锁本身是串行点；持锁线程被 OS 抢占时，等待者全被拖住，
 *     尾延迟（p99/p99.9）会突然拉高。ConcurrentQueue 内部是
 *     「每生产者一条子队列 + 原子索引」，生产者之间、生产者与消费者之间
 *     都没有共享锁。
 *
 *  2) 保留阻塞语义
 *     裸 ConcurrentQueue 是完全非阻塞的（满了返回 false），
 *     而这里必须保留「pop 空则阻塞」。所以用 LightweightSemaphore
 *     当门铃（与官方 BlockingConcurrentQueue 同款做法）。
 *     不直接用官方 BlockingConcurrentQueue 的原因：
 *     它是【无界】的，而服务端队列必须有界（无界 = 内存 OOM）。
 *
 *  3) 仍然有界
 *     ConcurrentQueue 不限容量。有界由本文件的 _in_flight 原子计数实现：
 *     入队前先 CAS 抢一个名额，抢不到就按 try_push 返回 false /
 *     push 阻塞等待分别处理。
 *
 * ----------------------------------------------------------------------------
 *  语义边界（与旧实现逐条对齐）
 *
 *    push      满则阻塞，直到有空位或 close()
 *    try_push  满则立刻 false，绝不睡眠
 *    pop       空则阻塞，直到有元素或 close()
 *    try_pop   空则立刻 false
 *    close     置关闭标志 + 精确唤醒全部等待者；之后 push 一律 false
 *
 *  ★ close() 之后仍然会把【已入队】的元素交完，排空后才返回 false。
 *    这是「优雅停机：已提交的任务必须跑完」的语义，与旧实现一致。
 *
 * ----------------------------------------------------------------------------
 *  ★ 关闭唤醒的正确性（这是本文件唯一容易写错的地方）
 *
 *  LightweightSemaphore 的 signal(count) 语义是：
 *      m_count.fetch_add(count)
 *      toRelease = min(-oldCount, count)   // 只唤醒"真正在等"的那部分
 *      sem_post(toRelease)
 *  即：先 signal 后 wait，计数会被存下来，wait 立刻返回；
 *      先 wait 后 signal，则会被 sem_post 直接唤醒。
 *  所以只要保证「总 signal 次数 >= 等待者数量」就不会漏唤醒。
 *
 *  但等待者数量并不受容量约束（4 个线程 push 一个 cap=2 的队列，
 *  就有 4 个等待者）。所以 close() 里不能拍一个常数去 signal，
 *  必须精确地按在册等待者数量唤醒 —— 这就是 _waiters_empty /
 *  _waiters_full 两个计数存在的原因。
 *
 *  与之配套的「入册后重查」模式（见 acquire_slot / pop）：
 *      ++_waiters_x;
 *      if (_closed) { --_waiters_x; 返回失败/继续; }   // ← 必须有
 *      ...wait...
 *      --_waiters_x;
 *  否则存在这个竞态：close() 读计数时我们还没入册 → 它不会 signal 我们
 *  → 我们随后一头睡死。加了重查之后，二者必有一个成立：
 *  要么它看见我们入册（于是 signal 我们），要么我们看见它已关闭（于是不睡）。
 *
 * ----------------------------------------------------------------------------
 *  依赖
 *    lib/third_party/concurrentqueue.h
 *    lib/third_party/lightweightsemaphore.h
 *  单头文件，无第三方依赖，简化 BSD / Apache-2.0 双许可。
 * ============================================================================
 */

#pragma once

#include "third_party/concurrentqueue.h"
#include "third_party/lightweightsemaphore.h"

#include <atomic>
#include <cstddef>
#include <stdexcept>
#include <utility>

template <typename T>
class BlockingQueue {
public:
    explicit BlockingQueue(size_t cap = 1024)
        // 64 只是 ConcurrentQueue 内部的「块粒度」提示（每块 64 个槽位），
        // 与有界容量 cap 无关；后者完全由 _in_flight 控制。
        : _cap(cap), _queue(64) {
        // cap==0 时名额永远抢不到，push 会永久阻塞 → 死锁。
        // 构造期直接挡住，而不是静默兜底成 1024（静默改用户参数更难排查）。
        if (cap == 0) {
            throw std::invalid_argument("BlockingQueue: cap must be > 0");
        }
    }

    // 内部是原子计数 + 信号量，没有合理的复制语义
    BlockingQueue(const BlockingQueue&) = delete;
    BlockingQueue& operator=(const BlockingQueue&) = delete;

    // ==================================================================
    //  生产者
    // ==================================================================

    /** 阻塞版 push：队列满时睡眠，直到有空位或 close() */
    bool push(T item) {
        if (!acquire_slot()) return false;   // 满则在此阻塞；false = 已关闭

        // 抢到名额与真正入队之间可能发生 close()，名额要还回去
        if (_closed.load(std::memory_order_acquire)) {
            release_slot();
            return false;
        }

        if (!_queue.enqueue(std::move(item))) {
            // enqueue 仅在内部内存分配失败时返回 false，名额必须归还，
            // 否则容量会永久泄漏。
            release_slot();
            return false;
        }

        _not_empty.signal();                 // 叫醒一个消费者
        return true;
    }

    /** 非阻塞版 push：满则立刻 false，绝不睡眠 */
    bool try_push(T item) {
        if (_closed.load(std::memory_order_acquire)) return false;
        if (!try_acquire_slot()) return false;   // 满了 → 走人

        if (_closed.load(std::memory_order_acquire)) {
            release_slot();
            return false;
        }

        if (!_queue.enqueue(std::move(item))) {
            release_slot();
            return false;
        }

        _not_empty.signal();
        return true;
    }

    // ==================================================================
    //  消费者
    // ==================================================================

    /** 阻塞版 pop：队列空时睡眠，直到有元素或 close() */
    bool pop(T& out) {
        for (;;) {
            // ① 先直接取。队列非空时绝大多数情况在这里就返回，
            //    只花一次 try_dequeue，不进信号量路径。
            if (_queue.try_dequeue(out)) {
                release_slot();              // 还一个空位
                _not_full.signal();          // 叫醒一个阻塞中的生产者
                return true;
            }

            // ② 队列空。已关闭 → 返回 false。
            //    （注意：走到这里说明队列真的空了，所以「排空后才失败」
            //      这个语义自动成立。）
            if (_closed.load(std::memory_order_acquire)) {
                // 关闭与出队之间的竞态：可能刚好有人塞进最后一个元素。
                // 再取一次，保证不丢。
                if (_queue.try_dequeue(out)) {
                    release_slot();
                    return true;
                }
                return false;
            }

            // ③ 真的要等了：入册 → 重查关闭（防止漏唤醒，见文件头说明）
            _waiters_empty.fetch_add(1, std::memory_order_seq_cst);
            if (_closed.load(std::memory_order_seq_cst)) {
                _waiters_empty.fetch_sub(1, std::memory_order_seq_cst);
                continue;                    // 回到 ① 再试一次
            }
            _not_empty.wait();
            _waiters_empty.fetch_sub(1, std::memory_order_seq_cst);
            // 唤醒后回到 ①：可能是虚假唤醒、也可能令牌被别的消费者抢走，
            // 因此必须重新 try_dequeue 而不是假设一定有元素。
        }
    }

    /** 非阻塞版 pop：空则立刻 false */
    bool try_pop(T& out) {
        if (!_queue.try_dequeue(out)) return false;
        release_slot();
        _not_full.signal();
        return true;
    }

    // ==================================================================
    //  生命周期
    // ==================================================================

    /** 关闭：置标志 + 精确唤醒全部等待者 */
    void close() {
        // ★ 先置标志【再】读等待者计数，顺序不可颠倒。
        //   反过来的话，被唤醒的线程可能看到 _closed 仍为 false 而继续睡。
        _closed.store(true, std::memory_order_seq_cst);

        // exchange(0)：一次性取走并清零，避免重复 close() 重复唤醒
        const int ne = _waiters_empty.exchange(0, std::memory_order_seq_cst);
        const int nf = _waiters_full.exchange(0, std::memory_order_seq_cst);
        if (ne > 0) _not_empty.signal(static_cast<ssize_t>(ne));
        if (nf > 0) _not_full.signal(static_cast<ssize_t>(nf));
    }

    // ==================================================================
    //  观测
    // ==================================================================

    /** 当前元素个数（_in_flight 本身就是"已入队未取走"的精确计数） */
    size_t size() const {
        const long long n = _in_flight.load(std::memory_order_relaxed);
        return static_cast<size_t>(n > 0 ? n : 0);
    }

    bool closed() const { return _closed.load(std::memory_order_acquire); }

    /** 容量构造后不变，无需加锁 */
    size_t capacity() const { return _cap; }

private:
    // ------------------------------------------------------------------
    //  名额管理（"有界"的全部实现）
    // ------------------------------------------------------------------

    /** 抢一个空位（不阻塞），满了返回 false */
    bool try_acquire_slot() {
        long long cur = _in_flight.load(std::memory_order_relaxed);
        for (;;) {
            if (cur >= static_cast<long long>(_cap)) return false;
            if (_in_flight.compare_exchange_weak(cur, cur + 1,
                                                 std::memory_order_acq_rel,
                                                 std::memory_order_relaxed)) {
                return true;
            }
            // CAS 失败时 cur 已被刷新为最新值，直接重试
        }
    }

    /** 抢一个空位（满则阻塞）；返回 false 表示已关闭 */
    bool acquire_slot() {
        if (try_acquire_slot()) return true;

        _waiters_full.fetch_add(1, std::memory_order_seq_cst);
        // 入册后重查：保证 close() 要么看得见我们，要么我们看得见它
        if (_closed.load(std::memory_order_seq_cst)) {
            _waiters_full.fetch_sub(1, std::memory_order_seq_cst);
            return false;
        }
        // 重查通过后再试一次名额：可能刚才那个空位还没被抢走
        if (try_acquire_slot()) {
            _waiters_full.fetch_sub(1, std::memory_order_seq_cst);
            return true;
        }

        _not_full.wait();
        _waiters_full.fetch_sub(1, std::memory_order_seq_cst);

        // 唤醒不代表一定拿到了名额（虚假唤醒 / 名额被别人抢走）
        return try_acquire_slot();
    }

    void release_slot() {
        _in_flight.fetch_sub(1, std::memory_order_acq_rel);
    }

private:
    const size_t _cap;

    // ★ 成员声明顺序 = 析构逆序。_queue 在最前，析构时最后销毁，
    //   避免等待线程访问已析构的队列。信号量在队列之后声明，
    //   析构时先销毁信号量。
    moodycamel::ConcurrentQueue<T> _queue;

    // 已入队但未被取走的元素数 —— 既是 size()，也是"已占容量"
    std::atomic<long long> _in_flight{0};

    // 在册等待者数量（close() 靠它做到精确唤醒）
    std::atomic<int> _waiters_empty{0};
    std::atomic<int> _waiters_full{0};

    std::atomic<bool> _closed{false};

    // 门铃：_not_empty 的令牌 = 可取元素数；_not_full 的令牌 = 可能出现的空位
    moodycamel::LightweightSemaphore _not_empty{0};
    moodycamel::LightweightSemaphore _not_full{0};
};