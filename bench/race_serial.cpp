/**
 * ============================================================================
 *  race_serial.cpp —— per-connection 串行化回归测试
 * ============================================================================
 *
 * 这个测试存在的唯一目的：证明「同一条连接的 handler 绝不会被两个 worker
 * 同时执行」这条不变式真的成立，而不是只写在注释里。
 *
 * 为什么必须单独测：
 *   这条不变式靠 _in_ready 一个 bool 维持。它最容易写错的地方是
 *   【释放时机】—— 把 release 提前到 handler 之前，队列层面的逻辑
 *   完全正常（不丢消息、不重复、吞吐也很好），
 *   只有「同连接并发」这条会破，而且线上表现是偶发的业务数据错乱，
 *   极难复现。所以必须有一个能在 1 秒内稳定撞出来的测试。
 *
 * 实测：错误实现（take_batch 里清 _in_ready）
 *       → 20000 条消息撞出 12400 次并发，violations 巨大
 *       正确实现（release() 在 handler 循环之后）
 *       → violations == 0
 *
 * 构建：见 CMakeLists.txt 的 socketlite_racetest 目标
 * 运行：./socketlite_racetest        （退出码 0 = PASS）
 */

#include "mthread/mailbox.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <thread>

int main() {
    constexpr int kMsgs = 20000;

    auto mb = std::make_shared<actor::Mailbox>(size_t{1} << 16);

    std::atomic<int>       inflight{0};    // 当前有多少个 handler 正在跑
    std::atomic<int>       violations{0};  // 同一 mailbox 被并发执行的次数
    std::atomic<long long> handled{0};

    actor::WorkerPool pool(4, [&](const actor::Msg& m) {
        if (m.type != actor::MsgType::Recv) return;

        // ★ 进来就把计数加一，出去才减。若独占权真的成立，
        //   任何时刻 inflight 都不可能大于 1。
        const int now = ++inflight;
        if (now > 1) ++violations;

        // 把执行窗口拉大，让「提前释放」这种错误一定暴露出来
        std::this_thread::sleep_for(std::chrono::microseconds(800));

        ++handled;
        --inflight;
    });
    pool.start();

    for (int i = 0; i < kMsgs; ++i) {
        actor::Msg m;
        m.type = actor::MsgType::Recv;
        m.data = "x";
        pool.enqueue(mb, std::move(m));
    }

    while (handled.load() < kMsgs) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));

    pool.stop();

    std::printf("handled=%lld  violations=%d\n", handled.load(), violations.load());
    if (violations.load() == 0) {
        std::printf("PASS: per-connection serialization held\n");
        return 0;
    }
    std::printf("FAIL: same mailbox ran concurrently on 2 workers\n");
    return 1;
}