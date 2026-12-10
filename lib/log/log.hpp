
#pragma once

#include "async_logger.hpp"

#include <cstdio>
#include <cstdarg>
#include <cstdlib>
#include <cstring>
#include <memory>

#include <fcntl.h>
#include <unistd.h>

namespace logging {

/** @brief 全局唯一实例（函数内静态，C++11 起初始化是线程安全的） */
inline std::unique_ptr<AsyncLogger>& logger_slot() {
    static std::unique_ptr<AsyncLogger> inst;
    return inst;
}

inline AsyncLogger* logger() noexcept { return logger_slot().get(); }

/**
 * @brief 初始化日志
 *
 * @param path    文件路径；nullptr 或 "-" = 写到 stderr
 * @param level   阈值
 * @param flush_ms 多久 fsync 一次；-1 = 不主动 fsync
 * @return false = 文件打不开
 *
 * ★ 用 O_APPEND：多进程/多线程追加时不覆盖。
 *   不用 O_TRUNC：崩溃重启不应该清空上一次的日志，那正是最需要的证据。
 *   要不要切分由外部 logrotate 负责（发 SIGUSR1 或直接改文件名），
 *   日志库自己不做轮转 —— 轮转要 rename + 重开 fd，会把 flush 路径搞复杂。
 */
inline bool init(const char* path = nullptr, Level level = Level::Info, int flush_ms = 1000) {
    int fd = STDERR_FILENO;
    if (path != nullptr && std::strcmp(path, "-") != 0) {
        fd = ::open(path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
        if (fd < 0) return false;
    }
    auto inst = std::make_unique<AsyncLogger>(fd, level, flush_ms);
    logger_slot() = std::move(inst);
    return true;
}

inline void shutdown() {
    if (auto* l = logger()) l->shutdown();
    logger_slot().reset();
}

/** @brief 在信号处理器里安全调用：只 flush 现有数据 */
inline void flush_from_signal() {
    if (auto* l = logger()) l->flush();
}

inline bool enabled(Level lv) noexcept {
    auto* l = logger();
    // ★ 未调用 init() 时不能「静默吞掉」：那些多半是启动失败的关键错误。
    //   回落到「同步写 stderr，阈值 Info」，行为上和 std::cerr 一样，
    //   但格式统一。这样库可以零配置使用，接上 init() 后再变成异步。
    if (l == nullptr) return static_cast<int>(lv) >= static_cast<int>(Level::Info);
    return l->enabled(lv);
}

/** @brief 未初始化时的回落路径：同步 fprintf 到 stderr（伪前缀，不含微秒） */
inline void stderr_log(Level lv, const char* fmt, ...) noexcept {
    std::fprintf(stderr, "[%-5s] ", level_name(lv));
    va_list ap;
    va_start(ap, fmt);
    std::vfprintf(stderr, fmt, ap);
    va_end(ap);
    std::fputc('\n', stderr);
}

} // namespace logging

// ============================================================================
//  宏
// ============================================================================
// do{...}while(0)：让宏在 if/else 里当成单条语句用，不会吞掉 else。
#define LOG_AT(lv, fmt, ...)                                                  \
    do {                                                                      \
        if (::logging::enabled(lv)) {                                          \
            if (auto* _lg = ::logging::logger()) {                             \
                _lg->log(lv, fmt, ##__VA_ARGS__);                              \
            } else {                                                           \
                ::logging::stderr_log(lv, fmt, ##__VA_ARGS__);                 \
            }                                                                  \
        }                                                                      \
    } while (0)

#define LOG_TRACE(fmt, ...) LOG_AT(::logging::Level::Trace, fmt, ##__VA_ARGS__)
#define LOG_DEBUG(fmt, ...) LOG_AT(::logging::Level::Debug, fmt, ##__VA_ARGS__)
#define LOG_INFO(fmt, ...)  LOG_AT(::logging::Level::Info,  fmt, ##__VA_ARGS__)
#define LOG_WARN(fmt, ...)  LOG_AT(::logging::Level::Warn,  fmt, ##__VA_ARGS__)
#define LOG_ERROR(fmt, ...) LOG_AT(::logging::Level::Error, fmt, ##__VA_ARGS__)

/**
 * @brief Fatal：写完立刻 abort
 *
 * ★ 为什么要 abort：Fatal 意味着「继续跑下去状态已经不可信」，
 *   比如监听 fd 拿不到、内存分配失败。此时继续运行只会产生更难查的次生错误。
 *   先 flush 再 abort，保证最后一行日志一定落盘。
 *   （用 _exit 会让 atexit 有机会再跑一遍，可能二次崩溃）
 */
#define LOG_FATAL(fmt, ...)                                                   \
    do {                                                                      \
        LOG_AT(::logging::Level::Fatal, fmt, ##__VA_ARGS__);                   \
        ::logging::flush_from_signal();                                        \
        ::abort();                                                             \
    } while (0)

/** 带文件名 + 行号（调试期用，压测时别开） */
#define LOG_DEBUG_AT(fmt, ...)                                                \
    LOG_AT(::logging::Level::Debug, "%s:%d " fmt, __FILE__, __LINE__, ##__VA_ARGS__)
