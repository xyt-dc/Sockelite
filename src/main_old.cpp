/**
 * main_old.cpp —— 旧架构（静态 shard 绑定）对照组入口
 *
 * ★ 存在的唯一理由：给 bench_decouple.py 一个可对比的二进制。
 *   新架构说「解耦了」，得有人证明旧架构「没解耦」，否则自说自话。
 *
 * 旧架构的构造签名是 OLPT_OldServer(port, n_sub, pool_threads, queue_cap)，
 * 与新架构的 (io_threads, worker_threads, mailbox_cap) 语义完全不同，
 * 所以必须单独一个 main，不能用宏在同一份代码里切换 ——
 * 那样只会让「到底是哪个变量在起作用」变得不可知。
 *
 * 参数刻意做成与新二进制一一对应，压测脚本才能用同一套命令跑两边：
 *
 *   新： --io=N  --workers=N   （N 个独立 io reactor + N 个共享池 worker）
 *   旧： 用 --io=N 当 shards，用 --workers=N 当每 shard 池线程数
 *
 * 这个映射本身就是旧架构的病根：旧版没有「全局 worker 池」这个概念，
 * 只有「每个 shard 自己的池」，所以业务并发度 = shards × pool_per_sub，
 * 且某条连接的业务只能落在它 shard 的池里 —— 无法跨 shard 借线程。
 */

#include "mthread/OLPT_old.hpp"
#include "log/log.hpp"

#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <string>
#include <thread>

namespace {

OLPT_OldServer* g_server = nullptr;

void on_signal(int) {
    if (g_server != nullptr) {
        g_server->stop();
    }
}

bool parse_int(const char* text, int& value) {
    char* end = nullptr;
    const long parsed = std::strtol(text, &end, 10);
    if (end == text || *end != '\0' ||
        parsed < std::numeric_limits<int>::min() ||
        parsed > std::numeric_limits<int>::max()) {
        return false;
    }
    value = static_cast<int>(parsed);
    return true;
}

logging::Level parse_level(const std::string& name) {
    if (name == "trace") return logging::Level::Trace;
    if (name == "debug") return logging::Level::Debug;
    if (name == "warn")  return logging::Level::Warn;
    if (name == "error") return logging::Level::Error;
    return logging::Level::Info;
}

} // namespace

int main(int argc, char** argv) {
    int port = 6003;
    int shards = 2;
    int pool_threads = 1;
    int idle_ms = 30000;
    int slow_ms = 0;
    std::string timer_kind = "scan";
    std::string log_level = "info";

    int positional = 0;
    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];

        if (arg.rfind("--", 0) == 0) {
            const size_t eq = arg.find('=');
            if (eq == std::string::npos) {
                std::cerr << "option needs a value: " << arg << '\n';
                return 2;
            }
            const std::string name = arg.substr(2, eq - 2);
            const std::string value = arg.substr(eq + 1);

            if (name == "timer")      { timer_kind = value; continue; }
            if (name == "log-level")  { log_level = value;  continue; }

            int n = 0;
            if (!parse_int(value.c_str(), n)) {
                std::cerr << "bad value for --" << name << '\n';
                return 2;
            }
            // ★ --io 映射到 shards，--workers 映射到每 shard 池线程数。
            //   这正是旧架构的语义：没有一个全局池可以调。
            if (name == "io")            shards = (n <= 0 ? 1 : n);
            else if (name == "workers")  pool_threads = (n <= 0 ? 1 : n);
            else if (name == "slow-ms")  slow_ms = n;
            else if (name == "mailbox-cap") { /* 旧架构没有 mailbox，忽略 */ }
            else {
                std::cerr << "unknown option: --" << name << '\n';
                return 2;
            }
            continue;
        }

        // 位置参数：port / timer / idle-ms —— 与 main.cpp 保持同一套约定
        if (positional == 0) {
            if (!parse_int(arg.c_str(), port)) {
                std::cerr << "bad port: " << arg << '\n';
                return 2;
            }
        } else if (positional == 1) {
            timer_kind = arg;
        } else if (positional == 2) {
            if (!parse_int(arg.c_str(), idle_ms)) {
                std::cerr << "bad idle-ms: " << arg << '\n';
                return 2;
            }
        } else {
            std::cerr << "too many positional arguments\n";
            return 2;
        }
        ++positional;
    }

    if (!logging::init("-", parse_level(log_level))) {
        std::cerr << "failed to initialize logger\n";
        return 1;
    }

    OLPT_OldServer server(port,
                          static_cast<size_t>(shards),
                          static_cast<size_t>(pool_threads));
    if (!server.set_timer_kind(timer_kind)) {
        std::cerr << "unknown timer: " << timer_kind << '\n';
        return 2;
    }
    server.set_idle_timeout(std::chrono::milliseconds(idle_ms));

    // ★ 与新二进制保持完全一致的业务语义：只有 "slow" 前缀才 sleep。
    //   对照组和实验组的业务代码必须一字不差，否则测出的差异不可信。
    server.set_message_callback([&server, slow_ms](int fd, const char* data, size_t len) {
        if (slow_ms > 0 && len >= 4 &&
            std::char_traits<char>::compare(data, "slow", 4) == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(slow_ms));
        }
        server.send(fd, data, len);
    });

    g_server = &server;
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    std::signal(SIGPIPE, SIG_IGN);

    LOG_INFO("socketlight OLD-shard listening on port=%d shards=%d pool_per_sub=%d",
             port, shards, pool_threads);
    server.start();
    g_server = nullptr;
    logging::shutdown();
    return 0;
}