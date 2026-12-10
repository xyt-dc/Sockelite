

#pragma once

#include "timer_base.hpp"

#include <algorithm>
#include <cstddef>
#include <unordered_map>
#include <vector>

class WheelTimer final : public TimerQueue {
public:
    /**
     * @param slots 槽数（必须 > 0）
     * @param tick  一个槽代表多长时间
     */
    explicit WheelTimer(std::size_t slots = 512,
                        std::chrono::milliseconds tick = std::chrono::milliseconds{100})
        : _slots(slots == 0 ? 1 : slots)
        , _tick(tick.count() > 0 ? tick : std::chrono::milliseconds{1})
        , _buckets(_slots)
        , _last(TimerClock::now())
    {}

    void add(Id id, TimerPoint when) override {
        _latest[id] = when;                  // 同 id 覆盖 = 刷新；旧条目留桶里当幽灵

        // ★ 槽号用 floor 不用 ceil。
        //   ceil 会把「100.002ms 后到期」算成 2 个 tick，正好卡在 0.75× 边界上翻车。
        //   floor 可能把条目放「早一格」，但那条路有 advance 里的水位检查兜底：
        //     rounds==0 且 when <= now → 真到期；rounds==0 但 when > now → 挪到下一格再说。
        std::size_t delta = 1;
        const auto diff = std::chrono::duration_cast<std::chrono::milliseconds>(when - _last);
        if (diff.count() > 0) {
            const long long d = diff.count() / _tick.count();
            delta = static_cast<std::size_t>(d > 0 ? d : 1);
        }

        const std::size_t slot   = (_cur + delta) % _slots;
        const std::size_t rounds = (delta - 1) / _slots;
        _buckets[slot].push_back(Entry{id, rounds, when});
    }

    bool cancel(Id id) override {
        // 惰性：只抹真值表，桶里那条等指针转过来时判幽灵
        return _latest.erase(id) > 0;
    }

    std::size_t advance(TimerPoint now, const Callback& cb) override {
        const auto span = std::chrono::duration_cast<std::chrono::milliseconds>(now - _last);
        long long ticks = span.count() / _tick.count();
        if (ticks <= 0) return 0;             // 一个 tick 都没走完，指针不动

        std::vector<Id> fired;

        for (long long t = 0; t < ticks; ++t) {
            _cur = (_cur + 1) % _slots;
            _last += _tick;                   // ★ 累加而不是 = now：避免取整误差越滚越大
            if (_buckets[_cur].empty()) continue;

            std::vector<Entry> stay;          // 还没绕够圈
            std::vector<Entry> retry;         // 圈数够了，但 when > now（指针来早了）
            stay.reserve(_buckets[_cur].size());

            for (const Entry& e : _buckets[_cur]) {
                if (e.rounds > 0) {
                    stay.push_back(Entry{e.id, e.rounds - 1, e.when});
                    continue;
                }
                auto it = _latest.find(e.id);
                // 幽灵：真值表里没有它（cancel 过）或 when 已被刷新
                if (it == _latest.end() || it->second != e.when) continue;

                // ★ 水位检查：floor 取整可能让条目提早一格到达
                if (e.when > now) { retry.push_back(e); continue; }

                _latest.erase(it);
                fired.push_back(e.id);
            }

            _buckets[_cur].swap(stay);

            if (!retry.empty()) {
                auto& next = _buckets[(_cur + 1) % _slots];
                for (auto& e : retry) next.push_back(e);
            }
        }

        // 回调统一放到所有 tick 处理完之后：cb 里 add/cancel 任意 id 都安全
        for (Id id : fired) cb(id);
        return fired.size();
    }

    /** @brief 精确值（真值表就是有效记录全集） */
    std::size_t size() const noexcept override { return _latest.size(); }

    void clear() noexcept override {
        for (auto& b : _buckets) b.clear();
        _latest.clear();
        // 指针重置到当前时刻：否则清空前的「超前指针」会把后续新条目算得太远
        _cur  = 0;
        _last = TimerClock::now();
    }

    const char* name() const noexcept override { return "wheel"; }

    /** @brief 仅供观测：桶里连幽灵一共多少条 */
    std::size_t entries_with_ghosts() const noexcept {
        std::size_t n = 0;
        for (const auto& b : _buckets) n += b.size();
        return n;
    }

    std::size_t slot_count() const noexcept { return _slots; }

private:
    struct Entry {
        Id          id;
        std::size_t rounds;   // 还要绕几圈
        TimerPoint  when;     // 声明时刻，用于识别幽灵
    };

    std::size_t              _slots;
    std::chrono::milliseconds _tick;
    std::vector<std::vector<Entry>> _buckets;
    std::size_t              _cur  = 0;
    TimerPoint               _last;
    std::unordered_map<Id, TimerPoint> _latest;
};