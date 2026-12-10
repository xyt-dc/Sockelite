
/**
 * 所谓定时器就是说如果有些客户端由于短线，或者突然关闭会导致他根本无法发送FIN，所以对于长时间没有用的fd连接
 * 我们要把他关掉，这里面idle——scanner就是通过遍历扫描的方式将所有设定为timeout超时的线程都删掉。
 * 
 * 1. 底层数据结构层（TimerQueue 接口）：负责具体的定时算法实现（如注释里提到的扫描数组、最小堆 heap、红黑树 rbtree 或时间轮 wheel），只关心 add(id, 绝对截止时间)、cancel(id) 和 advance(当前时间)。
    2. 业务语义适配层（IdleScanner，即当前代码）：屏蔽了“计算绝对时间”和“开关状态管理”，对上层只暴露符合网络编程直觉的动作：活跃刷新（touch）、主动注销（remove）、批量收割超时连接（collect）。
    3. 上层事件循环 / 网络层（EventLoop / ConnectionManager）：当 epoll_wait 收到读写事件时调 touch(fd)；收到 EPOLLHUP 或正常关闭时调 remove(fd)；在主循环每次 tick 时调 collect() 拿到死连接列表并真正 close(fd)
 * 
 */
#pragma once

#include "timer_base.hpp"
#include "timer_factory.hpp"

#include <memory>
#include <utility>
#include <vector>

class IdleScanner {
public:
    using Id        = TimerQueue::Id;
    using IdList    = std::vector<Id>;

    /**
     * @param timer   底层实现（scan / heap / rbtree / wheel），本类只当接口用
     * @param timeout 空闲阈值；0 = 关闭该功能
     */
    IdleScanner(std::unique_ptr<TimerQueue> timer, std::chrono::milliseconds timeout)
        : _timer(std::move(timer))
        , _timeout(timeout)
        , _enabled(timeout.count() > 0 && _timer != nullptr)
    {}


    bool enabled() const noexcept { return _enabled; }

    std::chrono::milliseconds timeout() const noexcept { return _timeout; }

    /**
     * @brief 改阈值。传 0 = 关闭；从「关闭」改回正数时清空残留状态
     *
     * 为什么要清空：关闭期间 touch/remove 都是 no-op，定时器里可能
     * 还留着关闭前的旧记录。重新开启后这些记录会以旧 deadline 被扫到，
     * 造成「刚开启就批量踢人」的假象。
     */
    void set_timeout(std::chrono::milliseconds ms) {
        _timeout = ms;
        _enabled = ms.count() > 0 && _timer != nullptr;
        if (!_enabled) reset();
    }

    /**
     * @brief 活跃刷新/
     *
     * 同 id 重复调用是刷新，不是新增（timer_base.hpp 决策 2）。
     * 所以调用方可以放心「每次读写成功都调一次」，不需要先 cancel。
     */
    void touch(Id id) {
        if (!_enabled) return;
        _timer->add(id, timer_deadline(_timeout));
    }

    /** @brief 用外部给的时间点刷新，供单元测试「手工拨表」用（本文件内不产生真实时间依赖） */
    void touch_at(Id id, TimerPoint now) {
        if (!_enabled) return;
        _timer->add(id, now + _timeout);
    }

    /** @brief 主动注销，连接关闭时调用。漏调 = 定时器里堆幽灵记录 → 内存泄漏 + 误杀复用的 fd */
    bool remove(Id id) {
        if (!_enabled) return false;
        return _timer->cancel(id);
    }

    /**
     * @brief 批量收割超时连接，收集 now 时刻所有已超时的 id，追加到 out 末尾
     * @return 本次新增到 out 的条数
     *
     * ★ 被收集到的 id 已经从定时器里摘除，不会再被报第二次。
     *   调用方必须在同一线程里紧接着把它们从连接表删掉，
     *   否则这个 id 既不在连接表里也不在定时器里 —— 谁都不会再管它。
     */
    std::size_t collect(TimerPoint now, IdList& out) {
        if (!_enabled) return 0;
        const std::size_t before = out.size();
        _timer->advance(now, [&out](Id id) { out.push_back(id); });
        return out.size() - before;
    }

    /** @brief 当前登记的 id 数，用于泄漏检测（连接数上涨而它不涨 = 没在 touch） */
    std::size_t size() const noexcept { return _timer ? _timer->size() : 0; }

    const char* name() const noexcept { return _timer ? _timer->name() : "none"; }

    void reset() noexcept {
        if (_timer) _timer->clear();
    }

private:
    std::unique_ptr<TimerQueue>    _timer;
    std::chrono::milliseconds      _timeout{0};
    bool                           _enabled{false};
};