

#pragma once

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <ctime>

#include <sys/syscall.h>
#include <unistd.h>

namespace logging {

// ============================================================================
//  级别
// ============================================================================
enum class Level : int {
    Trace = 0,
    Debug = 1,
    Info  = 2,
    Warn  = 3,
    Error = 4,
    Fatal = 5,
    Off   = 6,   // 只当阈值用，永远不会作为某条日志的级别
};

/** @brief 级别名（固定长度便于对齐，Trace/Debug 用缩写保持列宽一致） */
inline const char* level_name(Level lv) noexcept {
    switch (lv) {
        case Level::Trace: return "TRACE";
        case Level::Debug: return "DEBUG";
        case Level::Info:  return "INFO ";
        case Level::Warn:  return "WARN ";
        case Level::Error: return "ERROR";
        case Level::Fatal: return "FATAL";
        default:           return "?????";
    }
}

/** @brief 解析 "trace|debug|info|warn|error|fatal|off"，不认识返回 Off */
inline Level level_from_name(const char* s) noexcept {
    if (!s) return Level::Off;
    auto eq = [s](const char* lit) {
        return std::strncmp(s, lit, std::strlen(lit) + 1) == 0;
    };
    if (eq("trace")) return Level::Trace;
    if (eq("debug")) return Level::Debug;
    if (eq("info"))  return Level::Info;
    if (eq("warn"))  return Level::Warn;
    if (eq("error")) return Level::Error;
    if (eq("fatal")) return Level::Fatal;
    if (eq("off"))   return Level::Off;
    return Level::Off;
}

// ============================================================================
//  线程号：缓存一次
// ============================================================================
/**
 * @brief 当前线程的内核 tid（不是 pthread_t，那个是地址，看不出顺序）
 *
 * ★ gettid 是系统调用，约 50ns。日志里每条都要它，
 *   而线程号在线程生命周期内不变 → 缓存到 thread_local，只取一次。
 *   glibc 2.30+ 有 ::gettid()，但为了兼容旧环境统一走 syscall()。
 */
inline unsigned long thread_id_cached() noexcept {
    static thread_local const unsigned long tid =
        static_cast<unsigned long>(::syscall(SYS_gettid));
    return tid;
}

// ============================================================================
//  时间戳：按秒缓存
// ============================================================================
namespace detail {

struct SecCache {
    std::int64_t sec  = -1;
    int          len  = 0;
    char         text[24] = {};   // "2026-11-28 12:00:00"  = 19 字节
};

/** @brief 把 epoch 秒格式化成 "YYYY-MM-DD HH:MM:SS"，返回长度 */
inline int format_sec(std::int64_t sec, char* out, std::size_t cap) noexcept {
    std::tm tm{};
    const std::time_t t = static_cast<std::time_t>(sec);
    // localtime_r 是可重入版本；localtime 用静态缓冲区，多线程直接数据竞争
    if (::localtime_r(&t, &tm) == nullptr) return 0;
    const int n = std::snprintf(out, cap, "%04d-%02d-%02d %02d:%02d:%02d",
                                tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
                                tm.tm_hour, tm.tm_min, tm.tm_sec);
    return (n > 0) ? n : 0;
}

/** @brief 取当前时间的 (秒, 微秒) 分量，一次 now() 只调一次 */
inline void now_parts(std::int64_t& sec, int& micro) noexcept {
    using namespace std::chrono;
    const auto us = duration_cast<microseconds>(
        system_clock::now().time_since_epoch()).count();
    sec   = us / 1000000;
    micro = static_cast<int>(us % 1000000);
}

} // namespace detail

/**
 * @brief 拼出 "[2026-11-28 12:00:00.123456] [INFO ] [12345] "
 *
 * @param out 输出长度（已写入的字节数），函数内部累加
 *
 * 全部手写拼接，不用 snprintf：
 *   微秒/线程号只是 6 位和若干位十进制，snprintf 每次 ~150ns，
 *   手写 ~15ns。一条日志要拼 3 段，差距是 400ns/条 —— 在 100 万行/秒
 *   的量级上这就是 40% 的 CPU。
 */
inline void format_prefix(char* dst, int& out, Level lv) noexcept {
    std::int64_t sec = 0;
    int micro = 0;
    detail::now_parts(sec, micro);

    static thread_local detail::SecCache cache;
    if (cache.sec != sec) {
        cache.sec = sec;
        cache.len = detail::format_sec(sec, cache.text, sizeof(cache.text));
    }

    int n = out;
    dst[n++] = '[';
    std::memcpy(dst + n, cache.text, static_cast<std::size_t>(cache.len));
    n += cache.len;

    // ".123456"
    dst[n++] = '.';
    for (int div = 100000; div >= 1; div /= 10) {
        dst[n++] = static_cast<char>('0' + (micro / div) % 10);
    }

    dst[n++] = ']';
    dst[n++] = ' ';
    dst[n++] = '[';
    std::memcpy(dst + n, level_name(lv), 5);
    n += 5;
    dst[n++] = ']';
    dst[n++] = ' ';

    // "[tid] "
    dst[n++] = '[';
    unsigned long tid = thread_id_cached();
    char tmp[24];
    int  tn = 0;
    if (tid == 0) {
        tmp[tn++] = '0';
    } else {
        while (tid > 0) { tmp[tn++] = static_cast<char>('0' + tid % 10); tid /= 10; }
        for (int i = 0; i < tn / 2; ++i) { char c = tmp[i]; tmp[i] = tmp[tn-1-i]; tmp[tn-1-i] = c; }
    }
    std::memcpy(dst + n, tmp, static_cast<std::size_t>(tn));
    n += tn;
    dst[n++] = ']';
    dst[n++] = ' ';

    out = n;
}

} // namespace logging