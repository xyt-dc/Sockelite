// ============================================================================
//  BlockingQueue 语义回归测试
//
//  换后端最大的风险不是性能，而是【语义漂移】：
//  阻塞变不阻塞、满了不返回 false、close 之后丢元素、close 之后不唤醒。
//  这些在线上都是死锁或丢任务，但平时完全看不出来。
//  所以换实现必须配一个能在一秒内判定通过/失败的测试。
//
//  编译：g++ -std=c++20 -I lib -I lib/third_party -O2 -pthread \
//            bench/queue_semantics.cpp -o /tmp/queue_semantics
//  退出码 0 = PASS
// ============================================================================

#include "blocking_queue.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <thread>
#include <vector>

static int g_fail = 0;

#define CHECK(cond, fmt, ...)                                              \
    do {                                                                   \
        if (!(cond)) {                                                     \
            std::printf("  [FAIL] " fmt "\n", ##__VA_ARGS__);              \
            ++g_fail;                                                      \
        } else {                                                           \
            std::printf("  [ ok ] " fmt "\n", ##__VA_ARGS__);              \
        }                                                                  \
    } while (0)

using Clock = std::chrono::steady_clock;

static long long ms_since(Clock::time_point t0) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(Clock::now() - t0).count();
}

// ---------------------------------------------------------------------------
// T1: 基本 FIFO + try_pop 空返回 false
// ---------------------------------------------------------------------------
static void t1_basic_fifo() {
    std::printf("\n[T1] 基本 FIFO 与空队列行为\n");
    BlockingQueue<int> q(4);
    CHECK(q.capacity() == 4, "capacity()==%zu", q.capacity());
    CHECK(q.size() == 0, "初始 size()==0");
    CHECK(!q.closed(), "初始未关闭");

    int v = -1;
    CHECK(!q.try_pop(v), "空队列 try_pop 返回 false");

    for (int i = 0; i < 4; ++i) CHECK(q.try_push(i), "try_push(%d) 成功", i);
    CHECK(q.size() == 4, "size()==4（实际 %zu）", q.size());

    bool order_ok = true;
    for (int i = 0; i < 4; ++i) {
        if (!q.try_pop(v) || v != i) { order_ok = false; break; }
    }
    CHECK(order_ok, "出队顺序严格等于入队顺序 0,1,2,3");
    CHECK(q.size() == 0, "取空后 size()==0");
}

// ---------------------------------------------------------------------------
// T2: 有界 —— 满时 try_push 立刻 false 且不睡眠
// ---------------------------------------------------------------------------
static void t2_bounded() {
    std::printf("\n[T2] 有界性（满则拒绝）\n");
    BlockingQueue<int> q(2);
    CHECK(q.try_push(1), "第 1 个 try_push 成功");
    CHECK(q.try_push(2), "第 2 个 try_push 成功");

    auto t0 = Clock::now();
    const bool r = q.try_push(3);
    const long long el = ms_since(t0);

    CHECK(!r, "第 3 个 try_push 返回 false（队列已满）");
    CHECK(el < 50, "try_push 满时立刻返回，耗时 %lld ms（不应阻塞）", el);

    // 取走一个之后应该有位置了（名额被归还）
    int v = 0;
    CHECK(q.try_pop(v) && v == 1, "取走一个元素");
    CHECK(q.try_push(3), "腾出空位后 try_push 成功");
    CHECK(q.size() == 2, "size() 回到 2");
}

// ---------------------------------------------------------------------------
// T3: push 满时阻塞，被别人 pop 后恢复
// ---------------------------------------------------------------------------
static void t3_push_blocks() {
    std::printf("\n[T3] push 满时阻塞，pop 后被唤醒\n");
    BlockingQueue<int> q(1);
    CHECK(q.try_push(100), "先塞满队列（cap=1）");

    std::atomic<bool> pushed{false};
    std::atomic<long long> blocked_ms{0};

    std::thread prod([&] {
        auto t0 = Clock::now();
        const bool ok = q.push(200);     // 应该阻塞直到有人 pop
        blocked_ms.store(ms_since(t0));
        pushed.store(ok);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    CHECK(!pushed.load(), "150ms 后 push 仍在阻塞中（符合预期）");

    int v = 0;
    CHECK(q.try_pop(v) && v == 100, "主线程 pop 出 100，腾出空位");

    prod.join();
    CHECK(pushed.load(), "push 最终返回 true");
    CHECK(blocked_ms.load() >= 100, "push 确实被阻塞了 %lld ms", blocked_ms.load());

    int w = 0;
    CHECK(q.try_pop(w) && w == 200, "阻塞的 push 成功入队 200");
}

// ---------------------------------------------------------------------------
// T4: pop 空时阻塞，push 后被唤醒
// ---------------------------------------------------------------------------
static void t4_pop_blocks() {
    std::printf("\n[T4] pop 空时阻塞，push 后被唤醒\n");
    BlockingQueue<int> q(4);

    std::atomic<bool> popped{false};
    std::atomic<int> got{-1};

    std::thread cons([&] {
        int v = -1;
        const bool ok = q.pop(v);
        if (ok) { got.store(v); popped.store(true); }
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(150));
    CHECK(!popped.load(), "150ms 后 pop 仍在阻塞中（符合预期）");

    CHECK(q.try_push(777), "主线程 push(777)");
    cons.join();
    CHECK(popped.load() && got.load() == 777, "阻塞的 pop 被唤醒并拿到 777（实际 %d）", got.load());
}

// ---------------------------------------------------------------------------
// T5: close —— 排空已入队元素，之后 pop 返回 false；push 返回 false
// ---------------------------------------------------------------------------
static void t5_close_drains() {
    std::printf("\n[T5] close 语义：先排空、再失败\n");
    BlockingQueue<int> q(8);
    for (int i = 0; i < 3; ++i) q.try_push(i);

    q.close();
    CHECK(q.closed(), "close() 后 closed()==true");
    CHECK(q.size() == 3, "close 不丢弃已入队元素（size 仍为 3）");

    bool drain_ok = true;
    for (int i = 0; i < 3; ++i) {
        int v = -1;
        if (!q.pop(v) || v != i) { drain_ok = false; break; }
    }
    CHECK(drain_ok, "close 之后仍然按序交出已入队的 0,1,2");

    int v = -1;
    CHECK(!q.pop(v), "排空后 pop 返回 false（不永久阻塞）");
    CHECK(!q.try_push(9), "close 之后 try_push 返回 false");
    CHECK(!q.push(9), "close 之后 push 立刻返回 false（不阻塞）");
}

// ---------------------------------------------------------------------------
// T6: close 必须唤醒【全部】阻塞者 —— N 个消费者 + M 个生产者
//     这是旧实现 notify_all 的等价物；漏唤醒 = 永久挂起 = 进程无法退出
// ---------------------------------------------------------------------------
static void t6_close_wakes_all() {
    std::printf("\n[T6] close 唤醒全部阻塞的消费者与生产者\n");
    BlockingQueue<int> q(1);
    q.try_push(0);                      // 塞满，让生产者必然阻塞

    constexpr int kCons = 6, kProd = 6;
    std::atomic<int> cons_done{0}, prod_done{0};

    std::vector<std::thread> ts;
    for (int i = 0; i < kCons; ++i) {
        ts.emplace_back([&] {
            // cap=1 且已被占，这里 pop 会拿到 0，然后再 pop 就会阻塞
            int v = 0;
            while (q.pop(v)) {}
            cons_done.fetch_add(1);
        });
    }
    for (int i = 0; i < kProd; ++i) {
        ts.emplace_back([&] {
            q.push(1);                  // 队列满，全部阻塞在 _not_full
            prod_done.fetch_add(1);
        });
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    CHECK(cons_done.load() < kCons, "此刻仍有消费者阻塞（%d/%d 完成）", cons_done.load(), kCons);

    q.close();

    // 用独立线程 join 以便加超时判断（避免测试自己挂死）
    std::atomic<bool> joined{false};
    std::thread joiner([&] { for (auto& t : ts) t.join(); joined.store(true); });

    auto t0 = Clock::now();
    while (!joined.load() && ms_since(t0) < 3000) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    const bool all_woke = joined.load();
    CHECK(all_woke, "close() 后 3 秒内全部线程退出（★ 漏唤醒会导致永久挂起）");
    if (all_woke) {
        CHECK(cons_done.load() == kCons, "全部 %d 个消费者退出", kCons);
        CHECK(prod_done.load() == kProd, "全部 %d 个生产者退出", kProd);
        joiner.join();
    } else {
        std::printf("  [warn] 有线程未退出，分离以避免测试进程卡死\n");
        for (auto& t : ts) t.detach();
        joiner.detach();
    }
}

// ---------------------------------------------------------------------------
// T7: 并发正确性 —— 不丢、不重、不超容量
// ---------------------------------------------------------------------------
static void t7_concurrent_integrity() {
    std::printf("\n[T7] 并发完整性：4 生产者 × 4 消费者，共 200000 条\n");
    constexpr int kP = 4, kC = 4, kPer = 50000;
    constexpr int kTotal = kP * kPer;

    BlockingQueue<int> q(1024);
    std::vector<std::atomic<int>> seen(kTotal);
    for (auto& s : seen) s.store(0);

    std::atomic<int> consumed{0};
    std::atomic<bool> overflow{false};
    std::atomic<long long> max_seen_size{0};

    std::vector<std::thread> ps, cs;
    for (int p = 0; p < kP; ++p) {
        ps.emplace_back([&, p] {
            for (int i = 0; i < kPer; ++i) {
                const int val = p * kPer + i;
                while (!q.try_push(val)) {
                    if (q.closed()) { overflow.store(true); return; }
                    std::this_thread::yield();   // 队列满，让出 CPU 重试
                }
                const size_t s = q.size();
                long long prev = max_seen_size.load(std::memory_order_relaxed);
                while (s > (size_t)prev &&
                       !max_seen_size.compare_exchange_weak(prev, (long long)s)) {}
            }
        });
    }
    for (int c = 0; c < kC; ++c) {
        cs.emplace_back([&] {
            int v = 0;
            while (consumed.load(std::memory_order_relaxed) < kTotal) {
                if (!q.pop(v)) break;                 // close 了
                seen[v].fetch_add(1, std::memory_order_relaxed);
                consumed.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    for (auto& t : ps) t.join();
    // 生产者全部结束后关闭，让消费者在排空后退出
    q.close();
    for (auto& t : cs) t.join();

    int dup = 0, miss = 0;
    for (int i = 0; i < kTotal; ++i) {
        const int n = seen[i].load();
        if (n == 0) ++miss;
        else if (n > 1) ++dup;
    }

    CHECK(!overflow.load(), "无意外溢出");
    CHECK(consumed.load() == kTotal, "消费总数 == %d（实际 %d）", kTotal, consumed.load());
    CHECK(miss == 0, "无丢失元素（丢 %d 个）", miss);
    CHECK(dup == 0, "无重复元素（重 %d 个）", dup);
    CHECK(max_seen_size.load() <= 1024,
          "峰值 size() 未超过容量上限 1024（实际 %lld）", max_seen_size.load());
}

int main() {
    std::printf("========== BlockingQueue 语义回归测试 ==========\n");
    t1_basic_fifo();
    t2_bounded();
    t3_push_blocks();
    t4_pop_blocks();
    t5_close_drains();
    t6_close_wakes_all();
    t7_concurrent_integrity();

    std::printf("\n================================================\n");
    if (g_fail == 0) {
        std::printf("RESULT: PASS（全部断言通过）\n");
        return 0;
    }
    std::printf("RESULT: FAIL（%d 项断言失败）\n", g_fail);
    return 1;
}