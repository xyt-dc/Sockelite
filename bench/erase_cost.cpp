// 量化 std::string::erase(0,n) 开头的搬移成本
// 对比「移位 vs 偏移」，模拟 handle_write 里的 wbuf_retrieve
#include <chrono>
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

static double now_ms(){
    using namespace std::chrono;
    return duration<double, std::milli>(steady_clock::now().time_since_epoch()).count();
}

int main(){
    // 场景：wbuf 里有 1MB 待发，socket 每次只吃 1460 字节（一个 MSS）
    // 这就是「客户端读得慢」的真实情况
    const size_t TOTAL = 1024 * 1024;
    const size_t CHUNK = 1460;
    const size_t ROUNDS = 5;

    for (size_t r = 0; r < ROUNDS; ++r){
        // ---- A. erase 版（当前实现）----
        std::string buf(TOTAL, 'x');
        double t0 = now_ms();
        while (!buf.empty()){
            size_t n = buf.size() < CHUNK ? buf.size() : CHUNK;
            buf.erase(0, n);                       // ← memmove 整个剩余部分
        }
        double t_erase = now_ms() - t0;

        // ---- B. 偏移版（原地不动，只推进指针）----
        std::string buf2(TOTAL, 'x');
        size_t off = 0;
        double t1 = now_ms();
        while (off < buf2.size()){
            size_t n = (buf2.size() - off) < CHUNK ? (buf2.size() - off) : CHUNK;
            off += n;                              // ← 只加一个整数
        }
        double t_offset = now_ms() - t1;

        printf("round %zu:  erase=%.1f ms   offset=%.3f ms   倍数=%.0fx\n",
               r, t_erase, t_offset, t_erase / (t_offset > 0 ? t_offset : 0.001));
    }

    // ---- 放大：16MB 一次发完 ----
    const size_t BIG = 16 * 1024 * 1024;
    {
        std::string buf(BIG, 'x');
        double t0 = now_ms();
        while (!buf.empty()){
            size_t n = buf.size() < 65536 ? buf.size() : 65536;
            buf.erase(0, n);
        }
        printf("\n16MB / 64KB-chunk  erase : %.1f ms\n", now_ms() - t0);
    }
    {
        std::string buf(BIG, 'x');
        size_t off = 0;
        double t0 = now_ms();
        while (off < buf.size()){
            size_t n = (buf.size() - off) < 65536 ? (buf.size() - off) : 65536;
            off += n;
        }
        printf("16MB / 64KB-chunk  offset: %.3f ms  (纯 memcpy 一遍约 %.1f ms 作对照)\n",
               now_ms() - t0, [&]{ std::string d(BIG, 'x'); std::string s(BIG,'x');
                                  double a=now_ms(); d = s; return now_ms()-a; }());
    }
    return 0;
}