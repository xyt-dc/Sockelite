// ============================================================================
//  wbuf_offset_test.cpp —— 验证 Connection 的 _woff 偏移实现
//
//  ★ 这个测试要证明三件事，缺一不可：
//    1) 语义等价：偏移版与 erase 版产出的字节流【逐字节相同】
//    2) 不变量：任意操作序列后 _woff <= _wbuf.size()，且待发内容无损
//    3) 压缩有效：死前缀不会无限增长（有上界）
//
//  ★ 为什么必须有 1)：_woff 最容易出的 bug 不是崩溃，是「悄悄重发」或
//    「悄悄吞掉」。这类 bug 在 echo 测试里可能被掩盖（发了 2 遍 "hello"
//    恰好对上），必须用逐字节比对 + 随机切分才能钉死。
// ============================================================================
#include "Connection.hpp"

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <random>
#include <string>
#include <vector>

static int g_fail = 0;

#define CHECK(cond, fmt, ...)                                              \
    do {                                                                   \
        if (!(cond)) {                                                     \
            std::printf("  \033[31mFAIL\033[0m " fmt "\n", ##__VA_ARGS__); \
            ++g_fail;                                                      \
        }                                                                  \
    } while (0)

// ---------------------------------------------------------------------------
//  参照实现：完全照旧版 erase 写法，作为「正确答案」的金标准
// ---------------------------------------------------------------------------
class RefBuf {
public:
    void append(const char* d, size_t n) { _b.append(d, n); }
    bool empty() const { return _b.empty(); }
    const char* data() const { return _b.data(); }
    size_t size() const { return _b.size(); }
    void retrieve(size_t n) {
        if (n >= _b.size()) _b.clear();
        else                _b.erase(0, n);
    }
private:
    std::string _b;
};

// 用真实 fd 不太方便（Connection 析构会 close），所以这里用一个
// 「假的 fd」= -1 之外的合法值；我们只测缓冲逻辑，不真的收发。
// 用 socketpair 造一个真 fd，保证 ~Connection 的 close 不会误关 0/1/2。
#include <sys/socket.h>
#include <unistd.h>

struct FdPair {
    int a{-1}, b{-1};
    FdPair()  { int sv[2]; if (::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0) { a = sv[0]; b = sv[1]; } }
    ~FdPair() { if (a >= 0) ::close(a); if (b >= 0) ::close(b); }
};

// ---------------------------------------------------------------------------
//  T1: 逐字节等价（随机切分）
// ---------------------------------------------------------------------------
static void t1_random_equivalence() {
    std::printf("[T1] 随机切分逐字节等价\n");

    std::mt19937 rng(20261210);
    for (int round = 0; round < 200; ++round) {
        FdPair fp;
        if (fp.a < 0) { std::printf("  socketpair failed\n"); ++g_fail; return; }

        Connection conn(fp.a);
        RefBuf     ref;

        // 随机总量 1B ~ 300KB（跨过 kCompactMin=4096 与多次压缩）
        std::uniform_int_distribution<size_t> total_dist(1, 300 * 1024);
        const size_t total = total_dist(rng);

        std::string payload(total, '\0');
        for (size_t i = 0; i < total; ++i)
            payload[i] = static_cast<char>('a' + (i * 7 + round) % 26);

        size_t written = 0;     // 已 append 的字节
        size_t consumed = 0;    // 已 retrieve 的字节
        std::string got;        // 实际「发出去」（被 retrieve 掉）的字节

        // 随机交替 append / retrieve，模拟真实 send 的推进
        while (consumed < total) {
            if (written < total) {
                std::uniform_int_distribution<size_t> app_dist(1, 8000);
                size_t n = std::min(app_dist(rng), total - written);
                conn.append_wbuf(payload.data() + written, n);
                ref.append(payload.data() + written, n);
                written += n;
            }
            if (conn.wbuf_empty() != ref.empty()) {
                CHECK(false, "round=%d empty 不一致 conn=%d ref=%d",
                      round, (int)conn.wbuf_empty(), (int)ref.empty());
                break;
            }
            if (conn.wbuf_empty()) break;

            // 检查「待发内容的头部」两者一致（这是最核心的等价性）
            const size_t sz = std::min(conn.wbuf_size(), ref.size());
            if (conn.wbuf_size() != ref.size()) {
                CHECK(false, "round=%d size 不一致 conn=%zu ref=%zu",
                      round, conn.wbuf_size(), ref.size());
                break;
            }
            if (std::memcmp(conn.wbuf_data(), ref.data(), sz) != 0) {
                CHECK(false, "round=%d data 不一致 (size=%zu)", round, sz);
                break;
            }

            // 随机消费 1 ~ size+1 字节（故意包含「一次全吃完」）
            std::uniform_int_distribution<size_t> ret_dist(1, conn.wbuf_size() + 1);
            size_t take = std::min(ret_dist(rng), conn.wbuf_size());
            got.append(conn.wbuf_data(), take);
            conn.wbuf_retrieve(take);
            ref.retrieve(take);
            consumed += take;
        }

        // 最终：发出去的字节必须与原始 payload 逐字节相同
        if (got != payload) {
            CHECK(false, "round=%d 输出流不一致 got=%zu payload=%zu", round, got.size(), payload.size());
        }
    }
}

// ---------------------------------------------------------------------------
//  T2: 不变量 —— 死前缀有上界（压缩真的在生效）
// ---------------------------------------------------------------------------
static void t2_compact_bound() {
    std::printf("[T2] 死前缀上界（压缩生效）\n");

    FdPair fp;
    Connection conn(fp.a);

    // 持续「进 1KB / 出 1KB」，跑很多轮。若压缩失效，_wbuf 会线性膨胀。
    const std::string chunk(1024, 'x');
    size_t peak = 0;
    for (int i = 0; i < 20000; ++i) {
        conn.append_wbuf(chunk.data(), chunk.size());
        size_t sz = conn.wbuf_size();
        if (sz > peak) peak = sz;
        conn.wbuf_retrieve(chunk.size());
    }
    // 稳态下待发量应该是 1KB（这一轮刚 append 未消费），而不是 20000KB
    CHECK(conn.wbuf_size() <= 2048, "稳态待发量 %zu 过大（压缩失效？）", conn.wbuf_size());
    CHECK(peak <= 4096, "峰值待发量 %zu 过大", peak);
    std::printf("      稳态待发=%zu  峰值=%zu\n", conn.wbuf_size(), peak);
}

// ---------------------------------------------------------------------------
//  T3: 边界 —— 一次吃光 / 空缓冲 / clear
// ---------------------------------------------------------------------------
static void t3_edges() {
    std::printf("[T3] 边界条件\n");

    FdPair fp;
    Connection conn(fp.a);

    // 空缓冲
    CHECK(conn.wbuf_empty(), "新建连接应为空");
    CHECK(conn.wbuf_size() == 0, "新建连接 size 应为 0");

    // 一次吃光
    conn.append_wbuf("hello", 5);
    CHECK(!conn.wbuf_empty() && conn.wbuf_size() == 5, "append 后 size=5");
    CHECK(std::memcmp(conn.wbuf_data(), "hello", 5) == 0, "内容正确");
    conn.wbuf_retrieve(5);
    CHECK(conn.wbuf_empty(), "全吃完应为空");
    CHECK(conn.wbuf_size() == 0, "全吃完 size=0");

    // 吃完后再 append，不能残留旧数据
    conn.append_wbuf("world", 5);
    CHECK(conn.wbuf_size() == 5, "二次 append size=5");
    CHECK(std::memcmp(conn.wbuf_data(), "world", 5) == 0, "二次 append 内容正确，无旧残留");

    // 超量 retrieve 不应崩，也不该留下负 size（size_t 回绕）
    conn.wbuf_retrieve(10000);
    CHECK(conn.wbuf_empty(), "超量 retrieve 应视为清空");
    CHECK(conn.wbuf_size() == 0, "超量 retrieve 后 size=0");

    // clear_wbuf 必须同时归零 _woff
    conn.append_wbuf("abc", 3);
    conn.wbuf_retrieve(1);
    conn.clear_wbuf();
    CHECK(conn.wbuf_empty() && conn.wbuf_size() == 0, "clear_wbuf 后应为空");
    conn.append_wbuf("xyz", 3);
    CHECK(conn.wbuf_size() == 3, "clear 后 append size=3（_woff 已归零）");
    CHECK(std::memcmp(conn.wbuf_data(), "xyz", 3) == 0, "clear 后内容正确");
}

// ---------------------------------------------------------------------------
//  T4: 压缩触发点 —— 死数据够大才搬，且搬完内容不变
// ---------------------------------------------------------------------------
static void t4_compact_semantics() {
    std::printf("[T4] 压缩触发与内容保真\n");

    FdPair fp;
    Connection conn(fp.a);

    // 造一段能被认出来的数据
    std::string big(65536, 'A');
    for (size_t i = 0; i < big.size(); ++i) big[i] = static_cast<char>('0' + i % 10);

    conn.append_wbuf(big.data(), big.size());
    // 消费掉大部分，留下尾部 —— 此刻 _woff 很大，下次 append 会触发压缩
    const size_t keep = 1000;
    conn.wbuf_retrieve(big.size() - keep);
    CHECK(conn.wbuf_size() == keep, "剩余 %zu 应为 %zu", conn.wbuf_size(), keep);

    // 触发压缩
    conn.append_wbuf("TAIL", 4);
    CHECK(conn.wbuf_size() == keep + 4, "压缩 + append 后 size=%zu", conn.wbuf_size());
    // 前 keep 字节必须还是原来那段的尾部
    CHECK(std::memcmp(conn.wbuf_data(), big.data() + (big.size() - keep), keep) == 0,
          "压缩后前段内容错乱");
    CHECK(std::memcmp(conn.wbuf_data() + keep, "TAIL", 4) == 0, "压缩后尾部内容错乱");
}

int main() {
    t1_random_equivalence();
    t2_compact_bound();
    t3_edges();
    t4_compact_semantics();

    if (g_fail == 0) {
        std::printf("\n\033[32mALL PASSED\033[0m\n");
        return 0;
    }
    std::printf("\n\033[31m%d CHECK(S) FAILED\033[0m\n", g_fail);
    return 1;
}