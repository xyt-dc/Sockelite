/**
    timer_factory.hpp —— --timer= 真切换的唯一入口

    为什么必须集中在这里：
      四种实现都实现同一个 TimerQueue 接口，但【构造参数不同】
      （WheelTimer 要槽数和 tick，其他要空构造）。
      如果调用方自己 new，那 --timer= 就散落在各处，加第五种实现要改 N 处。
      集中成一个字符串 -> unique_ptr 的函数，加实现只改这个文件。

    ★ 不认识的字符串要【显式失败】而不是静默退回 scan
      静默退回是压测里最恶心的坑：你以为在测 wheel，其实在测 scan，
      数据看起来「正常」，但结论全错。所以返回 nullptr，让调用方报错退出。
*/

#pragma once

#include "timer_base.hpp"
#include "scan_timer.hpp"
#include "heap_timer.hpp"
#include "rbtree_timer.hpp"
#include "wheel_timer.hpp"

#include <memory>
#include <string_view>

/**
 * @brief 按名字创建定时器实现
 * @return nullptr = 名字不认识（调用方必须报错，不能当 scan 用）
 */
inline std::unique_ptr<TimerQueue> make_timer(std::string_view name) noexcept {
    try {
        if (name == "scan")   return std::make_unique<ScanTimer>();
        if (name == "heap")   return std::make_unique<HeapTimer>();
        if (name == "rbtree") return std::make_unique<RbtreeTimer>();
        if (name == "wheel")  return std::make_unique<WheelTimer>();
    } catch (...) {
        return nullptr;
    }
    return nullptr;
}

/** @brief 所有可用实现名，供 usage / 错误提示拼接 */
inline constexpr const char* kTimerNames[] = {"scan", "heap", "rbtree", "wheel"};