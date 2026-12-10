
    // scan_timer.hpp —— 定时器实现 ①：全表扫描

    // 结构：std::unordered_map<Id, TimerPoint>
    // 每次 advance(now) 遍历整张表，deadline <= now 的全部摘掉。

#pragma once

#include "timer_base.hpp"

#include <unordered_map>
#include <utility>
#include <vector>

class ScanTimer final : public TimerQueue {
public:
    ScanTimer() = default;

    void add(Id id, TimerPoint when) override {
        // 同 id 重复 add 就是刷新：operator[] 覆盖值，不会多出一条记录
        _map[id] = when;
    }

    bool cancel(Id id) override {
        return _map.erase(id) > 0;
    }

    std::size_t advance(TimerPoint now, const Callback& cb) override {
        if (_map.empty()) return 0;

        // ---- 阶段 1：持锁外的只读收集 ----
        // 用局部 vector 而不是在遍历中直接删，见文件头「两阶段摘除」
        std::vector<Id> fired;
        for (const auto& kv : _map) {
            if (kv.second <= now) fired.push_back(kv.first);
        }
        if (fired.empty()) return 0;

        // ---- 阶段 2：全部摘除，之后再也不会被扫到 ----
        for (Id id : fired) _map.erase(id);

        // ---- 阶段 3：逐个回调。此时 cb 里 add/cancel 任意 id 都安全 ----
        for (Id id : fired) cb(id);

        return fired.size();
    }

    std::size_t size() const noexcept override { return _map.size(); }

    void clear() noexcept override { _map.clear(); }

    const char* name() const noexcept override { return "scan"; }

private:
    std::unordered_map<Id, TimerPoint> _map;
};