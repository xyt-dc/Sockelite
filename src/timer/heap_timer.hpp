#pragma once

#include "timer_base.hpp"

#include <queue>
#include <unordered_map>
#include <utility>
#include <vector>

class HeapTimer final : public TimerQueue {
public:
    HeapTimer() = default;

    void add(Id id, TimerPoint when) override {
        _latest[id] = when;              // 同 id 覆盖 = 刷新；旧记录留在堆里当幽灵
        _heap.push(Node{when, id});
        compact_if_needed();
    }

    bool cancel(Id id) override {
        // ★ 惰性删除：只抹真值表。堆里那条等它自己浮上来时被判幽灵
        return _latest.erase(id) > 0;
    }

    std::size_t advance(TimerPoint now, const Callback& cb) override {
        std::vector<Id> fired;

        // ---- 阶段 1+2：一边弹一边判幽灵，有效项立刻从真值表摘除 ----
        // 摘除发生在任何 cb 之前，所以 cb 里 add/cancel 任意 id 都安全。
        while (!_heap.empty() && _heap.top().when <= now) {
            const Node top = _heap.top();
            _heap.pop();

            auto it = _latest.find(top.id);
            // 幽灵判据：真值表里没有它，或者它的 deadline 已经被刷新过
            if (it == _latest.end() || it->second != top.when) continue;

            _latest.erase(it);
            fired.push_back(top.id);
        }

        // ---- 阶段 3：回调 ----
        for (Id id : fired) cb(id);
        return fired.size();
    }

    /** @brief 精确值（真值表就是有效记录全集，幽灵不算） */
    std::size_t size() const noexcept override { return _latest.size(); }

    void clear() noexcept override {
        _heap = decltype(_heap){};
        _latest.clear();
    }

    const char* name() const noexcept override { return "heap"; }

    /** @brief 仅供观测：堆里连幽灵一共多少条（泄漏排查用） */
    std::size_t capacity_with_ghosts() const noexcept { return _heap.size(); }

private:
    struct Node {
        TimerPoint when;
        Id         id;
    };

    struct Later {                       // priority_queue 默认大根 → 反过来就是小根
        bool operator()(const Node& a, const Node& b) const noexcept {
            if (a.when != b.when) return a.when > b.when;
            return a.id > b.id;          // 同一时刻按 id 定序，结果可复现
        }
    };

    void compact_if_needed() {
        if (_heap.size() <= _latest.size() * 2 + 64) return;

        std::priority_queue<Node, std::vector<Node>, Later> fresh;
        for (const auto& kv : _latest) fresh.push(Node{kv.second, kv.first});
        _heap = std::move(fresh);
    }

    std::priority_queue<Node, std::vector<Node>, Later> _heap;
    std::unordered_map<Id, TimerPoint>                  _latest;
};