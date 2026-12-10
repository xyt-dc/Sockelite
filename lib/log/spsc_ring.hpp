
#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <new>

namespace logging {

class SpscRing {
public:
    /**
     * @param capacity 必须是 2 的幂。原因：取模用 & (capacity-1)，
     *                 比 % 快一个数量级（% 在除数是变量时是除法指令，~20 周期）
     */
    explicit SpscRing(std::size_t capacity)
        : _cap(round_up_pow2(capacity))
        , _mask(_cap - 1)
        , _buf(static_cast<char*>(::operator new(_cap)))
    {}

    ~SpscRing() { ::operator delete(_buf); }

    SpscRing(const SpscRing&)            = delete;
    SpscRing& operator=(const SpscRing&) = delete;

    std::size_t capacity() const noexcept { return _cap; }

    /**
     * @brief 生产者：写入一段变长记录
     *
     * @param data 整行文本（含换行或空结尾都行）
     * @param len  字节数
     * @return false = 空间不够，本次丢弃（调用方应累加丢弃计数）
     *
     * ★ 记录【不允许跨环边界】。若剩余空间在环尾放不下一整条，
     *   就写一个「填充记录」（len = 0xFFFFFFFF 表示跳过）然后绕回开头。
     *   如果允许跨界，消费者就要处理「一半在这头一半在那头」的拼接，
     *   代码复杂度翻倍，而收益只是多利用几十字节。
     */
    bool write(const char* data, std::size_t len) noexcept {
        if (len == 0 || len > kMaxPayload) return false;

        const std::size_t need_rec = round_up4(len + kHdrSize);
        if (need_rec > _cap) return false;   // 单条比整个环还大，永远写不进去

        const std::size_t head = _head.load(std::memory_order_relaxed);   // 只有我写它
        const std::size_t tail = _tail.load(std::memory_order_acquire);   // ① 看消费者读到哪

        const std::size_t used  = head - tail;          // 无符号差值，天然处理回绕
        const std::size_t freeb = _cap - used;          // 空闲字节

        const std::size_t hoff   = head & _mask;        // head 的物理位置（4 对齐）
        const std::size_t to_end = _cap - hoff;         // 到物理末尾还剩多少（4 的倍数）

        if (to_end >= need_rec) {
            // 尾部放得下：整条连续写
            if (freeb < need_rec) return false;
            write_u32(_buf + hoff, static_cast<std::uint32_t>(len));
            std::memcpy(_buf + hoff + kHdrSize, data, len);
            _head.store(head + need_rec, std::memory_order_release);   // ④ 发布
            return true;
        }

        // 尾部放不下（to_end 一定是 4 的倍数，所以填充标记一定写得下）
        //   → 写跳过标记 → 绕回物理 0 → 整条写在开头
        //   本次实际消耗 = 尾部剩余(to_end) + 整条(need_rec)
        if (freeb < to_end + need_rec) return false;
        write_u32(_buf + hoff, kSkipMark);
        write_u32(_buf, static_cast<std::uint32_t>(len));
        std::memcpy(_buf + kHdrSize, data, len);
        _head.store(head + to_end + need_rec, std::memory_order_release);
        return true;
    }

    /**
     * @brief 消费者：把环里所有完整记录搬进 dst（调用方给的一块连续内存）
     *
     * @param dst     目标缓冲
     * @param cap     dst 容量
     * @param offsets 输出：每条记录的 [起始偏移, 长度]，供 writev 用
     * @param max_rec offsets 能放几条
     * @param total_bytes 输出：本次搬出的总字节数
     * @return 搬出的记录条数；0 = 环空
     *
     * ★ 为什么不直接返回 iovec 指针指向环内？
     *   环是循环使用的，一旦 _tail 推进，那部分内存随时可能被生产者覆盖。
     *   writev 是异步的（内核可能在返回后还持有 pages），
     *   所以必须先把数据拷到一块「本次循环内不会被改」的缓冲。
     *   这次 memcpy 是必要的，不是浪费。
     */
    std::size_t read(char* dst, std::size_t cap,
                     std::uint32_t* offsets, std::size_t max_rec,
                     std::size_t& total_bytes) noexcept {
        total_bytes = 0;

        const std::size_t tail = _tail.load(std::memory_order_relaxed);   // 只有我写它
        const std::size_t head = _head.load(std::memory_order_acquire);   // ② 生产者写到哪
        if (head == tail) return 0;

        std::size_t t    = tail;
        std::size_t nrec = 0;
        std::size_t out  = 0;

        while (t != head && nrec < max_rec) {
            const std::size_t   off = t & _mask;
            const std::uint32_t len = read_u32(_buf + off);

            if (len == kSkipMark) {
                // 填充记录：这段只是把位置对齐到物理 0，直接跳过
                t += (_cap - off);
                continue;
            }
            if (len == 0 || len > kMaxPayload) break;   // 数据损坏，保守停下
            if (out + len > cap) break;                 // 目标缓冲满，下一轮再读

            std::memcpy(dst + out, _buf + off + kHdrSize, len);

            offsets[nrec * 2]     = static_cast<std::uint32_t>(out);
            offsets[nrec * 2 + 1] = len;
            out  += len;
            ++nrec;
            t += round_up4(kHdrSize + len);             // 跳过 pad
        }

        if (nrec == 0) return 0;

        // ③ 发布消费进度：生产者看到 _tail 前进后，那部分空间才可复用
        _tail.store(t, std::memory_order_release);
        total_bytes = out;
        return nrec;
    }

    /** @brief 已用字节数（调试/水位监控用，非精确值） */
    std::size_t used() const noexcept {
        return _head.load(std::memory_order_acquire) - _tail.load(std::memory_order_acquire);
    }

    bool empty() const noexcept {
        return _head.load(std::memory_order_acquire) == _tail.load(std::memory_order_acquire);
    }

    static constexpr std::uint32_t kSkipMark   = 0xFFFFFFFFu;
    static constexpr std::uint32_t kMaxPayload = 1u << 20;   // 单条上限 1MB
    static constexpr std::size_t   kHdrSize    = 4;

private:
    static constexpr std::size_t round_up4(std::size_t v) noexcept {
        return (v + 3u) & ~static_cast<std::size_t>(3u);
    }

    static constexpr std::size_t round_up_pow2(std::size_t v) noexcept {
        if (v < 64) v = 64;
        std::size_t p = 1;
        while (p < v) p <<= 1;
        return p;
    }

    static void write_u32(char* p, std::uint32_t v) noexcept {
        std::memcpy(p, &v, 4);
    }
    static std::uint32_t read_u32(const char* p) noexcept {
        std::uint32_t v = 0;
        std::memcpy(&v, p, 4);
        return v;
    }

    const std::size_t _cap;
    const std::size_t _mask;
    char* const       _buf;

    // 两个下标分处不同 cache line，避免伪共享：
    // 生产者只写 _head，消费者只写 _tail。若在同一行，
    // 每次一方更新都会让另一方的 cache line 失效。
    alignas(64) std::atomic<std::size_t> _head{0};
    alignas(64) std::atomic<std::size_t> _tail{0};
};

} // namespace logging