#pragma once

/**
 *  这个类我们实现的目的只有一个，就是让close（） 出现在析构函数里，走RAII的设计模式
 *  别的地方一律不close
 * 
 */

#include <iostream>
#include <thread>
#include <mutex>          // std::mutex / std::lock_guard（原先靠外部包含顺序，单独 include 本文件就报错）
#include <atomic>         // std::atomic<bool>：逻辑关闭标志（与 _fd 生命周期解耦）
#include <sys/socket.h>
#include <netinet/in.h>
#include <unistd.h>
#include <string>
#include <memory>         // shared_ptr<IProtocol>
#include "timer/timer_types.hpp"   // TimerPoint / TimerClock：_last_active 的类型来源
#include "protocol/i_protocol.hpp" // ★ 只认识「协议接口」，不认识任何具体协议
#include <chrono>



class Connection{
public:
    explicit Connection(int fd) noexcept:_fd(fd),_last_active(TimerClock::now()){}
    ~Connection(){
        closed_fd();
    }

    /**
     *   资源管理：对于管理如动态分配的内存、文件句柄、网络连接等资源的类，禁止拷贝可以确保资源不会被意外复制，从而避免资源泄露、重复释放等问题。
     *   保证唯一性：某些对象设计为全局唯一或单例模式时，禁止拷贝可以确保整个程序中只有一个实例。
     *   避免浅拷贝问题：如果类包含指针成员，默认的拷贝构造函数和赋值运算符会导致浅拷贝，即拷贝的对象和原对象共享相同的指针成员，这可能引起数据不一致或资源释放错误。禁用它们可以促使开发者实现深拷贝或使用智能指针等技术来管理资源。
     *   提高代码安全性：通过禁用拷贝构造函数和赋值函数，可以减少因不当复制引起的错误和资源泄露问题。
     *   简化设计：在某些设计模式中，如单例模式或工厂模式，对象的拷贝是不被允许的，禁用这些函数可以使类的设计更加直观和简洁。
     *   增强类的封装性：通过控制对象的复制行为，可以更好地封装类的内部实现细节，保护对象的完整性。
     */
    Connection (const Connection&) = delete;
    Connection& operator = (const Connection&) = delete;


    /** @brief
     * 设置物理端真实端口号和主机IP地址
     * @param std::string 包含ip地址和端口号信息
     */
    bool set_peer(std::string ip,uint16_t port){
        if(ip.empty())return false;
        _peer_ip = ip;
        _peer_port = port;
        return true;
    }

    // 写缓冲区：send 遇 EAGAIN 时数据存这里，等 EPOLLOUT 再冲刷。
    // ★ 这是 TLS 的硬前置条件，不能跳过。
    // 阶段 2 后半段实现。
    // std::vector<uint8_t> wbuf;

    // ------------------------------------------------------------------
    //  读缓冲区 + 协议状态
    // ------------------------------------------------------------------
    /**
     * ★ 为什么 rbuf 必须存在：
     *   TCP 是字节流，没有消息边界。一次 recv 可能拿到「半条消息」
     *   或者「三条半消息」—— 必须自己攒、自己切。
     *
     * ★ 为什么放在 Connection 上而不是全局：
     *   rbuf 只被【连接属主 io 线程】读写，和 _conns / _scanner 一样
     *   是本线程独占资源 → 零锁。这是「one loop per thread」的红利：
     *   不是锁变快了，是锁根本不存在。
     *
     * ★ 绝不能放进 worker：
     *   io 线程还在 append、worker 同时在读 → 立刻需要一把 per-connection 锁，
     *   整套无锁模型当场破功。
     */
    void append_rbuf(const char* data, size_t len){
        if (data != nullptr && len > 0) _rbuf.append(data, len);
    }

    const std::string& rbuf() const noexcept { return _rbuf; }

    /** @brief 消费掉已切出的字节（v1 用 erase，v2 可换成读偏移避免搬移） */
    void rbuf_consume(size_t n){
        if (n >= _rbuf.size()) _rbuf.clear();
        else                   _rbuf.erase(0, n);
    }

    /** @brief 协议切换后丢弃残留（★ 一般【不要】调：WS 升级后 rbuf 里可能有第一个数据帧） */
    void rbuf_clear() { _rbuf.clear(); }

    // ---- 协议插件（★ 内核只持有接口指针，不解释内容）----
    const proto::ProtocolPtr& proto() const noexcept { return _proto; }
    void set_proto(proto::ProtocolPtr p, std::unique_ptr<proto::IProtoState> st){
        _proto = std::move(p);
        _pstate = std::move(st);
    }

    proto::IProtoState* pstate() const noexcept { return _pstate.get(); }

    // ------------------------------------------------------------------
    //  写缓冲区：读偏移（_woff）而不是每次 erase(0, n)
    // ------------------------------------------------------------------
    /**
     * ★ 为什么必须改成偏移：
     *   std::string::erase(0,n) 的语义是「把 [n,size) 整块 memmove 左移」，
     *   所以排空 N 字节、每次搬 W 字节时，总搬移量 ≈ N²/(2W) —— 是二次的。
     *   bench/erase_cost.cpp 实测：1MB / 1460B = 8.9ms，16MB / 64KB = 113ms。
     *
     *   而这个函数跑在 io 线程的 handle_write 里。也就是说：
     *   一个读得慢的客户端，能把同一个 reactor 上其余所有连接一起拖住 8.9ms。
     *   偏移版每次只做 _woff += len，一个整数加法。
     *
     * ★ 不变量：_woff <= _wbuf.size()
     *     [0, _woff)              已发送的死数据（等压缩时再回收）
     *     [_woff, _wbuf.size())   待发送的活数据
     *   排空时一律 clear() 且 _woff 归零 ⇒ _woff 永远不可能越过 size。
     *
     * ★ 存储代价：死前缀上限 ≈ 2 × kCompactMin = 8KB/连接，换来 8.9ms → 0。
     */
    static constexpr size_t kCompactMin = 4096;   // 死数据少于 4KB 不值得搬

    /**
     * @brief 向发送缓冲区追加数据
     */
    void append_wbuf(const char* data, size_t len){
        if (data == nullptr || len == 0) return;

        // ★ 摊销压缩：两个条件都满足才搬一次
        //   ① 死数据 >= kCompactMin —— 搬一次至少回收 4KB，否则成本不划算
        //   ② 死数据 >= 活数据     —— 搬一次能回收一半以上，否则搬完还是碎片
        //   满足时每次至少回收一半 ⇒ 累计搬移量 O(N) 而不是 O(N²)。
        if (_woff >= kCompactMin && _woff * 2 >= _wbuf.size()){
            _wbuf.erase(0, _woff);
            _woff = 0;
        }
        _wbuf.append(data, len);
    }

    /**
     * @brief 是否还有待发送字节
     * ★ 必须用偏移判断，不能只看 _wbuf.empty()：
     *   若写成 _wbuf.empty()，在「已全部发出但还没 clear」的瞬间会误判为
     *   非空，让 flush() 走 append 分支而不是直发，并且在 data+_woff 与
     *   append 之后的位置之间错位，发出乱码。
     *   （当前 retrieve 在全排空时会 clear，两者恰好等价；仍按不变量写，防未来改坏。）
     */
    bool wbuf_empty() const{
        return _woff >= _wbuf.size();
    }

    /**
     * @brief 待发送数据的首地址
     * ★ 必须是 _wbuf.data() + _woff —— 裸 .data() 指向的是已发送的死数据，
     *   那样每次 send 都会把已经发过的字节重发一遍。
     */
    const char* wbuf_data() const{
        // 空串时不取 &_wbuf[0]（UB）；调用方保证只有非空才走到这里
        return _wbuf.data() + _woff;
    }

    /**
     * @brief 待发送字节数（不含已发送的死前缀）
     */
    size_t wbuf_size() const{
        return _wbuf.size() - _woff;
    }

    /**
     * @brief 核心更新函数：成功发送 len 字节后推进读游标
     * @param len 成功写入内核的字节数
     * ★ O(1)。搬移只发生在 append_wbuf 的摊销压缩里，热路径上零 memmove。
     */
    void wbuf_retrieve(size_t len){
        _woff += len;
        if (_woff >= _wbuf.size()){      // 全发完：归还内存并把游标归零
            _wbuf.clear();
            _woff = 0;
        }
    }

    void clear_wbuf(){
        _wbuf.clear();
        _woff = 0;                       // ★ 必须一起归零，否则下次 append 会算错
    }

    int fd() const noexcept{return _fd;}
    void shutdown_rdwr() noexcept {
        if (_fd >= 0){
            ::shutdown(_fd,SHUT_RDWR);
        }
    }

    /**
     * @brief 标记「这条连接刚刚活跃过」
     *
     * ★ 调用点必须是「读写真的成功了」的那一刻，不是「准备去读写」：
     *   recv > 0 / send > 0 / wbuf_retrieve 之后。
     *   只在 recv 刷 → 「只推不读」的订阅类连接会被误杀。
     *
     * ★ 本函数不是线程安全的（_last_active 是普通 time_point）。
     *   跨线程刷新必须由连接所属的 reactor/worker 串行执行，
     *   不能指望这里加锁 —— 加锁只能保证不撕裂，保证不了「谁最后写」。
     */
    void touch() noexcept{
        _last_active = TimerClock::now();
    }

    /** @brief 上次活跃时刻，仅供 IdleScanner 的所属线程读取 */
    TimerPoint last_active() const noexcept{
        return _last_active;
    }

    /**
     * @brief 判断一个连接是否被关闭
     *
     * ★ 为什么必须看 _closed 标志而不是只看 _fd < 0：
     *   actor 模型下 worker 会握着一份 shared_ptr，因此 reactor 把连接从
     *   连接表摘除后，~Connection 并不会立刻执行，_fd 仍然是有效值。
     *   这时若只判断 _fd，worker 会以为连接还活着，继续为它跑业务、回包。
     *   _closed 是「逻辑关闭」，_fd 是「字节通道」，两者必须分开。
     */
    bool closed() const noexcept{
        if (_closed.load(std::memory_order_acquire)) return true;
        std::lock_guard<std::mutex> lk (_wmtx);
        return _fd < 0;
    }

    /**
     * @brief 逻辑关闭：由连接属主线程（io 线程）在摘除连接时调用
     *
     * ★ 不 close(fd)：fd 可能还被 worker 持有的消息引用着。
     *   真正的 ::close 只发生在析构里（RAII）——这就是本类存在的唯一目的。
     *   需要让对端立刻收到 FIN 时，另行调用 shutdown_rdwr()。
     */
    void mark_closed() noexcept{
        _closed.store(true, std::memory_order_release);
    }

    bool logically_closed() const noexcept{
        return _closed.load(std::memory_order_acquire);
    }

    std::mutex& wmtx() const {return _wmtx;}

private:
    int _fd;
    /**
     * 写缓冲的读游标（已发送字节数），对应 muduo Buffer 的 readerIndex_。
     * ★ 此前它只被声明、从未被引用 —— 是个半成品字段。现在接上了。
     * 默认初始化必须为 0，否则第一次 wbuf_data()/wbuf_size() 越界。
     */
    size_t _woff = 0;
    std::string _wbuf;
    std::string _rbuf;                          // 读缓冲：只由属主 io 线程访问
    proto::ProtocolPtr _proto;                  // 当前协议（接口指针，内核不认识具体类型）
    std::unique_ptr<proto::IProtoState> _pstate; // 协议私有状态（内核只持有，不解释）
    TimerPoint _last_active;   // 用 TimerPoint(=steady_clock) 而不是自己写一遍类型：
                               // 一旦有人改成 system_clock，NTP 校时会集体误杀
    mutable std::mutex _wmtx;
    std::atomic<bool> _closed{false};   // 逻辑关闭标志：与 _fd 的生命周期解耦

    uint16_t _peer_port;  //物理对端端口
    std::string _peer_ip; //物理对端ip


    /** @brief 关闭一个连接，预留手动关闭接口，同时析构函数处在连接结束会自动调用该函数释放fd */
    void closed_fd() noexcept{
        std::lock_guard<std::mutex> lk(_wmtx);
        if(_fd >= 0){::close(_fd);_fd = -1;}
    }
};
