
#pragma once

#include "timer_base.hpp"

#include <map>
#include <unordered_map>
#include <vector>

class RbtreeTimer final : public TimerQueue {
public:
    RbtreeTimer() = default;

    void add(Id id, TimerPoint when) override {
        // ★ 刷新语义：先把旧记录摘掉，保证同 id 只有一份
        auto p = _pos.find(id);
        if (p != _pos.end()) {
            _tree.erase(p->second);
            _pos.erase(p);
        }
        auto it = _tree.emplace(when, id);
        _pos.emplace(id, it);
    }

    bool cancel(Id id) override {
        auto p = _pos.find(id);
        if (p == _pos.end()) return false;
        _tree.erase(p->second);          // iterator 直接定位，O(log n) 摊还
        _pos.erase(p);
        return true;
    }

    std::size_t advance(TimerPoint now, const Callback& cb) override {
        std::vector<Id> fired;

        // ---- 阶段 1+2：从最小端开始摘，摘到第一条未到期就停 ----
        // 「有序」的价值就在这：不需要看那些没到期的记录。
        while (!_tree.empty() && _tree.begin()->first <= now) {
            auto it = _tree.begin();
            const Id id = it->second;
            _pos.erase(id);              // 先摘索引，避免 dangling iterator
            _tree.erase(it);             // 再摘树
            fired.push_back(id);
        }

        // ---- 阶段 3：回调 ----
        for (Id id : fired) cb(id);
        return fired.size();
    }

    /** @brief _pos 与 _tree 应当恒等，取 _tree 为准 */
    std::size_t size() const noexcept override { return _tree.size(); }

    void clear() noexcept override {
        _tree.clear();
        _pos.clear();
    }

    const char* name() const noexcept override { return "rbtree"; }

private:
    std::multimap<TimerPoint, Id>                 _tree;//按时间索引
    std::unordered_map<Id, std::multimap<TimerPoint, Id>::iterator> _pos;//按ID索引
};