// ============================================================================
//  wbuf_perf.cpp —— 量化 _woff 带来的收益
//
//  模拟 handle_write 的真实循环：缓冲区里有 N 字节待发，socket 每次只吃 W 字节
//  （客户端读得慢 = W 很小），直到排空。
// ============================================================================
#include "Connection.hpp"

#include <chrono>
#include <cstdio>
#include <string>
#include <sys/socket.h>
#include <unistd.h>

static double now_ms() {
    using namespace std::chrono;
    return duration<double, std::milli>(steady_clock::now().time_since_epoch()).count();
}

struct FdPair {
    int a{-1}, b{-1};
    FdPair()  { int sv[2]; if (::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0) { a = sv[0]; b = sv[1]; } }
    ~FdPair() { if (a >= 0) ::close(a); if (b >= 0) ::close(b); }
};

// 旧实现：erase(0,n)
static double bench_erase(size_t total, size_t chunk) {
    std::string buf(total, 'x');
    const double t0 = now_ms();
    while (!buf.empty()) {
        const size_t n = buf.size() < chunk ? buf.size() : chunk;
        buf.erase(0, n);
    }
    return now_ms() - t0;
}

// 新实现：Connection 的 _woff
static double bench_offset(size_t total, size_t chunk) {
    FdPair fp;
    Connection conn(fp.a);
    // ★ 源数据按需生成，不能写死 4MB —— 16MB 场景会越界读导致段错误
    const std::string src(total, 'x');
    conn.append_wbuf(src.data(), total);

    const double t0 = now_ms();
    while (!conn.wbuf_empty()) {
        const size_t n = conn.wbuf_size() < chunk ? conn.wbuf_size() : chunk;
        conn.wbuf_retrieve(n);
    }
    return now_ms() - t0;
}

int main() {
    struct Case { const char* name; size_t total; size_t chunk; };
    const Case cases[] = {
        { "64KB  / 1460B (MSS)",        64 * 1024,  1460 },
        { "1MB   / 1460B (MSS)",       1024 * 1024, 1460 },
        { "16MB  / 64KB  (批量)",      16 * 1024 * 1024, 64 * 1024 },
    };

    std::printf("%-24s %12s %12s %10s\n", "场景", "erase(ms)", "_woff(ms)", "加速");
    std::printf("%s\n", std::string(64, '-').c_str());
    for (const auto& c : cases) {
        const double e = bench_erase(c.total, c.chunk);
        const double o = bench_offset(c.total, c.chunk);
        const double sp = (o > 1e-9) ? (e / o) : 0.0;
        if (sp > 0)
            std::printf("%-24s %12.3f %12.3f %9.0fx\n", c.name, e, o, sp);
        else
            std::printf("%-24s %12.3f %12.3f %9s\n", c.name, e, o, ">1e6x");
    }
    std::printf("\n注：新实现每次 retrieve 只做 _woff += len；\n"
                "    搬移只发生在 append_wbuf 的摊销压缩里（死数据 >= 4KB 且占一半以上）。\n");
    return 0;
}