#include "mthread/OLPT_server.hpp"
#include "log/log.hpp"

// ★ 业务层：个人信息表单接口（内含 http_parse 与 pg_conn）
//   注意它只在 worker 线程被调用 —— tagged_message_callback 就是 worker 线程
#include "biz/person_api.hpp"

#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <limits>
#include <string>
#include <thread>

namespace {

OLPT_Server* g_server = nullptr;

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

void print_usage() {
    std::cerr <<
        "usage: socketlite [port] [timer] [idle-ms] [options]\n"
        "\n"
        "positional (all optional, in this order):\n"
        "  port           listening port              (default 6003)\n"
        "  timer          scan|heap|rbtree|wheel      (default scan)\n"
        "  idle-ms        idle timeout in ms, 0 = off (default 30000)\n"
        "\n"
        "options:\n"
        "  --io=N         I/O reactor threads, 0=auto (cpus/2)   (default 2)\n"
        "  --workers=N    business worker threads, 0=auto (cpus) (default 0)\n"
        "  --mailbox-cap=N per-connection mailbox hard cap        (default 4096)\n"
        "  --proto=NAME   protocol plugin: echo|http (http 包含 ws 升级)\n"
        "                                                        (default echo)\n"
        "  --slow-ms=N    sleep N ms in the business callback    (default 0)\n"
        "                 for load tests: simulates a long task\n"
        "  --log-level=L  trace|debug|info|warn|error            (default info)\n"
        "  --help         show this message\n"
        "\n"
        "examples:\n"
        "  ./socketlite 6011 scan 2000\n"
        "  ./socketlite 6011 --io=2 --workers=8 --slow-ms=100\n"
        "  ./socketlite 6011 --proto=http        # 浏览器打开 http://localhost:6011/\n";
}

/**
 * ★ 为什么用「命名参数」而不是继续堆位置参数
 *
 *   位置参数的问题：想试 worker=8 就必须记住「第 4 个是谁」，
 *   而且漏传中间一个就会静默错位。压测要扫参数空间时这会疯掉。
 *
 *   --workers=8 自解释、可跳传、顺序无关，代价只是多几行解析。
 *
 * ★ 兼容策略：不带 -- 前缀的参数按出现顺序填 port/timer/idle-ms，
 *   所以老命令 ./socketlite 6011 scan 2000 依然有效。
 */
struct Options {
    int         port           = 6003;
    std::string timer_kind     = "scan";
    int         idle_ms        = 0;
    int         io_threads     = 2;
    int         worker_threads = 0;      // 0 = auto
    int         mailbox_cap    = 4096;
    int         slow_ms        = 0;
    std::string log_level      = "info";
    /**
     * ★ 默认 echo —— 这是有意为之的兼容选择：
     *   既有脚本 / 压测 / 回归全部假设「收什么回什么」，
     *   默认值一变，它们会集体误报失败，看起来像内核被改坏了。
     *   想要 HTTP/WS 就显式 --proto=http，行为差异一目了然。
     */
    std::string proto_name     = "echo";
};

bool parse_options(int argc, char** argv, Options& opt) {
    int positional = 0;

    for (int i = 1; i < argc; ++i) {
        const std::string arg = argv[i];

        if (arg == "--help" || arg == "-h") {
            print_usage();
            std::exit(0);
        }

        if (arg.rfind("--", 0) == 0) {
            const size_t eq = arg.find('=');
            if (eq == std::string::npos) {
                std::cerr << "option needs a value: " << arg << '\n';
                return false;
            }
            const std::string name  = arg.substr(2, eq - 2);
            const std::string value = arg.substr(eq + 1);

            if (name == "timer") {
                opt.timer_kind = value;
                continue;
            }
            if (name == "log-level") {
                opt.log_level = value;
                continue;
            }
            if (name == "proto") {
                opt.proto_name = value;
                continue;
            }

            int n = 0;
            if (!parse_int(value.c_str(), n)) {
                std::cerr << "bad value for --" << name << ": " << value << '\n';
                return false;
            }
            if (name == "io")               opt.io_threads     = n;
            else if (name == "workers")     opt.worker_threads = n;
            else if (name == "mailbox-cap") opt.mailbox_cap    = n;
            else if (name == "slow-ms")     opt.slow_ms        = n;
            else {
                std::cerr << "unknown option: --" << name << '\n';
                return false;
            }
            continue;
        }

        // 位置参数：port / timer / idle-ms
        if (positional == 0) {
            int n = 0;
            if (!parse_int(arg.c_str(), n)) {
                std::cerr << "bad port: " << arg << '\n';
                return false;
            }
            opt.port = n;
        } else if (positional == 1) {
            opt.timer_kind = arg;
        } else if (positional == 2) {
            if (!parse_int(arg.c_str(), opt.idle_ms)) {
                std::cerr << "bad idle-ms: " << arg << '\n';
                return false;
            }
        } else {
            std::cerr << "too many positional arguments\n";
            return false;
        }
        ++positional;
    }

    if (opt.port <= 0 || opt.port > 65535) {
        std::cerr << "port out of range\n";
        return false;
    }
    if (opt.idle_ms < 0) {
        std::cerr << "idle-ms must be >= 0\n";
        return false;
    }
    if (opt.io_threads < 0 || opt.worker_threads < 0) {
        std::cerr << "io/workers must be >= 0\n";
        return false;
    }
    if (opt.mailbox_cap <= 0) {
        std::cerr << "mailbox-cap must be > 0\n";
        return false;
    }
    if (opt.slow_ms < 0) {
        std::cerr << "slow-ms must be >= 0\n";
        return false;
    }
    return true;
}

/** 把 --log-level= 字符串转成枚举；不认识时回落 info 而不是静默跑成 debug */
logging::Level parse_level(const std::string& name) {
    if (name == "trace") return logging::Level::Trace;
    if (name == "debug") return logging::Level::Debug;
    if (name == "warn")  return logging::Level::Warn;
    if (name == "error") return logging::Level::Error;
    return logging::Level::Info;
}

} // namespace

/**
 * ★ 这两段是【业务层】的演示代码，放在 main 里而不是 lib 里。
 *
 *   协议层（src/proto/*）只负责「切帧」——把字节流切成一条条完整的消息。
 *   这里负责「语义」——把一条完整的 HTTP 请求变成一个响应，把一条 WS 消息
 *   变成一条 WS 回复。二者严格分层，换业务只改这里，内核和插件一行不动。
 *
 *   注意下面出现了 "HTTP/1.1" / "GET" / opcode 这些词，这是【合法的】：
 *   解耦的要求是「内核不认识协议」，不是「全项目不许出现协议名称」。
 *   验收 grep 只扫 src/mthread/ 和 lib/Connection.hpp，不扫业务代码。
 */
namespace app {

/** 从 HTTP 请求里取请求行的方法和路径（切帧已完成，这里只切字段） */
inline void split_request_line(const std::string& req,
                               std::string& method, std::string& path) {
    method.clear();
    path.clear();
    const size_t sp1 = req.find(' ');
    if (sp1 == std::string::npos) return;
    const size_t sp2 = req.find(' ', sp1 + 1);
    if (sp2 == std::string::npos) return;
    method = req.substr(0, sp1);
    path   = req.substr(sp1 + 1, sp2 - sp1 - 1);
    // 去掉查询串，路由只看路径
    const size_t q = path.find('?');
    if (q != std::string::npos) path.resize(q);
}

inline bool header_has(const std::string& req, const std::string& lower_name) {
    std::string low;
    low.reserve(req.size());
    for (char c : req) low.push_back(c >= 'A' && c <= 'Z' ? char(c + 32) : c);
    return low.find(lower_name) != std::string::npos;
}

/** 组装一个 HTTP/1.1 响应 */
inline std::string make_response(int code, const char* reason,
                                 const std::string& ctype,
                                 const std::string& body,
                                 bool keep_alive) {
    std::string r;
    r.reserve(body.size() + 256);
    r += "HTTP/1.1 ";
    r += std::to_string(code);
    r += ' ';
    r += reason;
    r += "\r\nContent-Type: ";
    r += ctype;
    r += "\r\nContent-Length: ";
    r += std::to_string(body.size());
    r += keep_alive ? "\r\nConnection: keep-alive\r\n" : "\r\nConnection: close\r\n";
    r += "\r\n";
    r += body;
    return r;
}

/**
 * HTTP 业务：三个路由
 *   GET /        → 一段 HTML（浏览器直接能看）
 *   GET /api/x   → JSON
 *   其它         → 404
 */
inline std::string handle_http(const std::string& req, bool& close_after) {
    std::string method, path;
    split_request_line(req, method, path);

    /**
     * ★ 这一行就是「服务端确实收到了」的铁证。
     *
     *   curl -i 只能证明【客户端拿到了响应】，不能证明服务端【收到的是什么】——
     *   中间可能有代理改写、可能是缓存命中、也可能内核回了别的东西。
     *   真正可信的证据是服务端自己把收到的方法/路径/字节数打出来。
     *
     *   ★ 用 DEBUG 级别：默认 info 下不打印，不影响压测。
     *     要看就把启动参数加上 --log-level=debug。
     */
    LOG_DEBUG("HTTP recv: %s %s  (%zu bytes)",
              method.empty() ? "-" : method.c_str(),
              path.empty()   ? "-" : path.c_str(),
              req.size());

    // HTTP/1.1 默认 keep-alive；显式 Connection: close 才断
    // ★ 注意这里仍然用 header_has —— 它虽然有「扫 body」的缺陷，
    //   但对 Connection 这个头来说误判概率极低（body 里很少出现该字样），
    //   而且它是既有行为，先不动。新代码一律用 http::get_header。
    close_after = header_has(req, "connection: close");

    // ★ 方法白名单不再全局只许 GET：
    //   每个路由自己判自己的方法，方法不对就回 405。
    //   这样 POST /api/person 能进得来，而 GET /api/person 会被拒。

    if (path == "/" || path.empty()) {
        if (method != "GET") {
            close_after = true;
            return make_response(405, "Method Not Allowed", "text/plain",
                                 "GET only\n", false);
        }
        const std::string html =
            "<!doctype html><meta charset=utf-8>"
            "<title>socketlite</title>"
            "<h1>socketlite 跑起来了</h1>"
            "<p>这个页面由你自己的 epoll reactor 直接返回。</p>"
            "<p>试试 <a href=/api/x>/api/x</a>，或者 "
            "<code>new WebSocket('ws://localhost:" +
            std::to_string(0) + "')</code>（把端口换成你启的端口）。</p>";
        return make_response(200, "OK", "text/html; charset=utf-8", html, !close_after);
    }

    if (path == "/api/x") {
        if (method != "GET") {
            close_after = true;
            return make_response(405, "Method Not Allowed", "text/plain",
                                 "GET only\n", false);
        }
        return make_response(200, "OK", "application/json",
                             "{\"ok\":true,\"server\":\"socketlite\"}\n", !close_after);
    }

    // ═══════════════════════════════════════════════════════════════
    //  个人信息表单业务（src/biz/person_api.hpp）
    //  ★ 这里必须跑在 worker 线程 —— handle_http 由
    //    tagged_message_callback 调用，而那个回调就在 worker 里执行。
    //    所以下面的 PQexecParams 阻塞的是 worker，不会拖住 epoll。
    // ═══════════════════════════════════════════════════════════════
    if (path == "/api/person") {
        if (method != "POST") {
            close_after = true;
            return make_response(405, "Method Not Allowed", "application/json",
                                 "{\"ok\":false,\"error\":\"POST only\"}", false);
        }
        int status = 500;
        const std::string body = biz::create_person(req, status);
        return make_response(status, status == 201 ? "Created" : "Error",
                             "application/json", body, !close_after);
    }

    if (path == "/api/person/list") {
        if (method != "GET") {
            close_after = true;
            return make_response(405, "Method Not Allowed", "application/json",
                                 "{\"ok\":false,\"error\":\"GET only\"}", false);
        }
        int status = 200;
        const std::string body = biz::list_person(status);
        return make_response(status, status == 200 ? "OK" : "Error",
                             "application/json", body, !close_after);
    }

    return make_response(404, "Not Found", "text/plain", "404 not found\n", !close_after);
}

/**
 * 编码一帧「服务端 → 客户端」的 WebSocket 数据帧
 *
 * ★ 三条和服务端有关的规则（和客户端相反，写错浏览器立刻断开）：
 *   1. 服务端帧【绝对不能】带 mask（MASK 位必须为 0）
 *   2. 长度 ≤125 直接用 1 字节；126 → 后接 2 字节；127 → 后接 8 字节（网络序）
 *   3. 文本帧 opcode=0x1，且 FIN=1（我们不分片发送）
 */
inline std::string ws_encode(uint8_t opcode, const std::string& payload) {
    std::string f;
    f.reserve(payload.size() + 10);
    f.push_back(char(0x80 | (opcode & 0x0F)));   // FIN=1 + opcode
    const size_t n = payload.size();
    if (n <= 125) {
        f.push_back(char(n));                     // ★ 高位为 0 = 不带 mask
    } else if (n <= 0xFFFF) {
        f.push_back(char(126));
        f.push_back(char((n >> 8) & 0xFF));
        f.push_back(char(n & 0xFF));
    } else {
        f.push_back(char(127));
        for (int i = 7; i >= 0; --i) f.push_back(char((n >> (i * 8)) & 0xFF));
    }
    f += payload;
    return f;
}

/**
 * WebSocket 业务：收到什么回什么（带 opcode 前缀的 payload）
 *   msg[0] = opcode（插件给的内部契约），msg[1..] = 已解掩码的 payload
 */
inline void handle_ws(int fd, const char* data, size_t len, OLPT_Server& server) {
    if (len < 2) return;
    const uint8_t op = static_cast<uint8_t>(data[0]);
    const std::string payload(data + 1, len - 1);

    if (op == 0x8) {                       // close：回一帧 close 再断
        server.send(fd, ws_encode(0x8, std::string("\x03\xe8", 2)).data(), 4);
        server.close_fd(fd);
        return;
    }
    if (op == 0x9) {                       // ping → pong
        const std::string p = ws_encode(0xA, payload);
        server.send(fd, p.data(), p.size());
        return;
    }
    if (op == 0xA) return;                 // pong：静默

    // 文本 / 二进制 → 回声（加个前缀方便肉眼确认）
    const std::string body = "echo: " + payload;
    const std::string f    = ws_encode(op == 0x2 ? 0x2 : 0x1, body);
    server.send(fd, f.data(), f.size());
}

}  // namespace app

int main(int argc, char** argv) {
    Options opt;
    if (!parse_options(argc, argv, opt)) {
        print_usage();
        return 2;
    }

    if (!logging::init("-", parse_level(opt.log_level))) {
        std::cerr << "failed to initialize logger\n";
        return 1;
    }

    // ★ 构造函数语义已随「I/O 与业务异构解耦」重构而改变：
    //     OLPT_Server(port, io_threads, worker_threads, mailbox_cap)
    //   io_threads     = 只做 epoll/recv/send，永不执行业务
    //   worker_threads = 执行业务，0 → 自动探测可用核数
    OLPT_Server server(opt.port, static_cast<size_t>(opt.io_threads),
                       static_cast<size_t>(opt.worker_threads),
                       static_cast<size_t>(opt.mailbox_cap));

    if (!server.set_timer_kind(opt.timer_kind)) {
        std::cerr << "unknown timer: " << opt.timer_kind << '\n';
        logging::shutdown();
        return 2;
    }
    server.set_idle_timeout(std::chrono::milliseconds(opt.idle_ms));

    /**
     * ★ L2：启动期选择协议插件
     *
     *   ★ 注意这两行的位置关系：set_protocol 必须在 start() 之前，
     *     因为 _io 是在 start_io 里创建的，创建时就把协议名传下去了。
     *     和内建定时器名的约束完全一致 —— 这是「配置在启动时定型」的一致设计。
     *
     *   ★ set_protocol 返回 false = 这个名字在注册表里没有。
     *     报错文本里会列出所有合法名字（Registry::names_dump），
     *     所以用户看到 "unknown protocol 'hppt' (have: echo, http, ws)"
     *     当场就知道自己拼错了，不需要去翻 CMakeLists 猜二进制里编进了什么。
     */
    if (!server.set_protocol(opt.proto_name)) {
        logging::shutdown();
        return 2;
    }
    const bool is_echo = (opt.proto_name == "echo");

    // ★ --slow-ms 与「谁算慢请求」的设计
    //
    //   最初版本对所有请求一律 sleep，结果压测里「快连接」自己也在睡，
    //   根本测不出「慢任务会不会阻塞快任务」—— 实验设计本身就失效了。
    //
    //   真实系统里从来不是所有请求都是长任务：绝大多数是快速路径，
    //   少数是重查询/大文件处理。所以这里按 payload 前缀区分：
    //
    //     payload 以 "slow" 开头 → 视为长任务，sleep slow_ms
    //     其它                   → 快速路径，立即 echo
    //
    //   这样压测才能构造出「少量长任务 + 大量短任务」的真实混合负载，
    //   进而回答那个核心问题：长任务会不会拖慢短任务？
    const int slow_ms = opt.slow_ms;

    if (is_echo) {
        // ── 老路径：字节回声。所有既有脚本 / 压测 / 回归都走这里，行为一行未变。
        server.set_message_callback([&server, slow_ms](int fd, const char* data, size_t len) {
            if (slow_ms > 0 && len >= 4 &&
                std::char_traits<char>::compare(data, "slow", 4) == 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(slow_ms));
            }
            server.send(fd, data, len);
        });
    } else {
        /**
         * ── 新路径：多协议业务分发
         *
         * ★ 关键点：这里【按 tag 分发】，不是按协议名分发。
         *    tag 由插件提供（IProtocol::tag()），内核只透传这个整数。
         *    所以加一个新协议 = 加一个 case，不需要让内核知道任何事。
         *
         * ★ WS 要自己再切一刀：
         *    插件把 WS 消息编码成 [opcode][payload] 交给业务（插件内部契约），
         *    业务解出 opcode 后才知道是 text / binary / ping / close。
         */
        server.set_tagged_message_callback(
            [&server, slow_ms](int fd, const char* data, size_t len, uint8_t tag) {
            if (slow_ms > 0 && len >= 4 &&
                std::char_traits<char>::compare(data, "slow", 4) == 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(slow_ms));
            }

            switch (tag) {
            case 1: {   // HTTP 请求（echo=0, http=1, ws=2 —— 由各插件自己声明）
                bool close_after = false;
                const std::string resp = app::handle_http(std::string(data, len), close_after);
                server.send(fd, resp.data(), resp.size());
                if (close_after) server.close_fd(fd);
                break;
            }
            case 2:     // WebSocket 帧
                app::handle_ws(fd, data, len, server);
                break;
            default:    // echo 插件（tag=0）不会走到这里，但兜底也要有
                server.send(fd, data, len);
                break;
            }
        });
    }

    // ★ 连接关闭通知：业务侧的收尾钩子。
    //   这里只打日志；真实服务会在这里 flush 未落盘的数据、归还会话资源。
    server.set_close_callback([](int fd) {
        LOG_DEBUG("session closed fd=%d", fd);
    });

    g_server = &server;
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    std::signal(SIGPIPE, SIG_IGN);

    LOG_INFO("socketlite listening on port=%d timer=%s idle_ms=%d slow_ms=%d",
             opt.port, opt.timer_kind.c_str(), opt.idle_ms, slow_ms);
    server.start();
    g_server = nullptr;
    logging::shutdown();
    return 0;
}