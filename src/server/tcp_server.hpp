#pragma once

#include <atomic>
#include <iostream>
#include <sys/socket.h>
#include <netinet/in.h>
#include <cstring>
#include <functional>
#include <string>
#include <unistd.h>
#include <chrono>

class TcpServerBase{
public:
    // 初始化列表顺序必须与成员声明顺序一致（_listen_fd 声明在 _port 之前），
    // 否则 -Wreorder 告警；这里两个都是平凡 int 所以无害，但成员间有依赖时就是 UB。
    TcpServerBase(int port): _listen_fd(-1),_port(port),_running(false){}
    virtual ~TcpServerBase(){stop();}

    void start(){
        create_socket();
        set_reuse_addr();
        do_bind();
        do_listen();
        _running = true;
        run_loop();
    }
    void stop(){
        /**
            两个线程交错执行时可能 close 两次同一个 fd，
            而第二次 close 时这个号可能已经被别的线程复用成客户端连接了 —— 那是灾难性的。
            解决方式：改成原子操作 这样exchange只有一方能拿到旧值
            我目前没改，等我看完多线程第五章后改
        */

        _running = false;
        if (_idle_fd >= 0) {::close(_idle_fd);_idle_fd = -1;}
        if(_listen_fd >= 0){close(_listen_fd);_listen_fd = -1;}
    }

    //设置业务
    using MessageCallback = std::function<void(int fd,const char* data,size_t len)>;
    void set_message_callback(MessageCallback cb){
        _msg_cb = std::move(cb);
    }

    /**
     * @brief 带协议标签的消息回调（多协议共存时用这个）
     *
     * ★ 为什么需要第二个回调而不是改 MessageCallback 的签名：
     *   既有代码（bench、main 的 echo demo）都是 (fd,data,len) 三参数，
     *   改签名会强迫它们全部改一遍，而且它们确实不关心协议。
     *
     * ★ tag 从哪来：插件自己给的（IProtocol::tag()）。内核只透传，
     *   绝不在内核里写 `if (tag == 1) ...` —— 那就又焊死了。
     *   业务侧自己建 tag → 处理函数 的映射表。
     */
    using TaggedMessageCallback = std::function<void(int fd,const char* data,size_t len,uint8_t tag)>;
    void set_tagged_message_callback(TaggedMessageCallback cb){
        _tagged_cb = std::move(cb);
    }

    /**
     * @brief 连接关闭通知（业务侧收尾：落盘 / 记账 / 通知下游）
     *
     * ★ 为什么需要立的钩子：MSG 语义下「最后一条数据」和「连接结束」是两件事。
     *   业务光看数据流永远不知道对端是走了还是只是暂不发数据了。
     *   在 actor 形态里 io 线程拆连接时会投一条 Close 消息，最终落到这里。
     *
     * ★ 回调里【不要用 fd 回包】，它已经 shutdown 了；可以用 fd 做 key 查自己的表。
     */
    using CloseCallback = std::function<void(int fd)>;
    void set_close_callback(CloseCallback cb){
        _close_cb = std::move(cb);
    }

    virtual void set_idle_timeout(std::chrono::milliseconds ms){
        _idle_ms = ms;
    }

    /**
     * @brief 选定时器实现：scan | heap | rbtree | wheel
     *
     * ★ 必须在 start() 之前调用（扫描器在 run_loop / start_subs 里才创建）。
     *   名字不认识时保留旧值不动，并返回 false —— 由调用方决定报错退出。
     *   不要在这里退回 scan，否则 --timer= 拼错会变成「静默测错东西」。
     */
    virtual bool set_timer_kind(const std::string& kind){
        static const char* kKnown[] = {"scan", "heap", "rbtree", "wheel"};
        for (const char* n : kKnown){
            if (kind == n){ _timer_kind = kind; return true; }
        }
        return false;
    }

    const std::string& timer_kind() const noexcept{ return _timer_kind; }

    /**
     * @brief 选协议插件：echo | http | ws ...（由注册表决定有哪些名字）
     *
     * ★ 这是 L2（启动期选择）的入口。
     *   ★ 注意基类【不认识】任何具体协议名 —— 它只把字符串转交给
     *     派生类，派生类再问 proto::Registry。加一个新协议不用改这里。
     *   ★ 名字不认识时返回 false 且不改旧值，由调用方决定是否退出。
     *     绝不能静默退回 echo，否则 --proto=hppt 拼错就变成「测错东西」。
     */
    virtual bool set_protocol(const std::string& name){
        _proto_name = name;
        return true;
    }

    const std::string& protocol_name() const noexcept{ return _proto_name; }

    /**
     * @brief 关闭一条连接（业务侧主动断连用）
     *
     * ★ HTTP 的 `Connection: close`、WS 的 close 帧，都是业务层决定的。
     *   但 worker 不能碰 fd / epoll / _conns —— 那些只在属主 io 线程里合法。
     *   所以这里是「投递意图」的门面，由派生类路由回属主线程执行。
     *   基类默认什么都不做（阻塞式模型直接 shutdown 即可，无需队列）。
     */
    virtual void close_fd(int /*fd*/) {}

    /**
     * @brief 空闲超时是否【真的会生效】
     *
     * ★ 缺陷 C：不能用「有没有 set_idle_timeout 方法」来探测能力。
     *   基类从一开始就有这个方法（而且还会老实把值存进 _idle_ms），
     *   所以「方法存在」这个探测恒为真 —— 服务端接受了参数、却什么都没做，
     *   测试拿到的是「参数被接受」而不是「行为存在」，结果就是假绿。
     *
     * 正确的探测必须问「有没有东西在真的扫描超时」：
     *   · thread / pool / base 这三种模型没有定时器 → false
     *   · epoll  看 _scanner 是否创建
     *   · olpt   看从 Reactor 是否都有扫描器
     * 没接线的实现返回 false，脚本才能真的红。
     */
    virtual bool supports_idle_timeout() const noexcept{ return false; }

    /**
     * @brief 发送门面（供业务回调 / 外部调用）
     *
     * 为什么需要它：派生类的 send_wbuf 语义差异很大（线程模型是阻塞 send，
     * epoll 模型是「直发 + EAGAIN 进 wbuf 等 EPOLLOUT」），但调用方只持有
     * TcpServerBase*。而 send_wbuf 在基类里是 protected，静态类型检查会拦住
     * 外部调用，所以这里开一个 public 门面转调虚函数。
     */
    void send(int fd, const char* data, size_t len){
        if (fd >= 0 && data != nullptr && len > 0){
            send_wbuf(fd, data, len);
        }
    }
protected:

    /**
    纯虚函数
    1.在基类中抽象出一个方法，且该基类只能被继承，不能被实例化    
    2.这个方法必须被派生类实现
    满足这两个条件我们将其定义为纯虚函数
    写法：virtual void func() = 0;
    普通虚函数必须提供默认实现，然后子类再override重写
    */ 

    enum class AcceptStatus{
        Accept,
        RetryNow,
        Backoff,
        Stopped,
        Fatal
    };

    struct AcceptOutCome{
        AcceptStatus status;
        int fd;
        int err;
    };

    virtual void run_loop() = 0;//三种方法的核心差异

    
    //公共工具
    void create_socket();
    void set_reuse_addr();
    void do_bind();
    void do_listen();
    int accept_once(struct sockaddr_in& server_addr);
    //send with buf
    virtual void send_wbuf (int __fd,const void* __data,size_t __n){
        size_t sented = 0;
        //size_t __n = 1024;
        //char buf[__n];
        while (sented < __n){
            ssize_t n = ::send(__fd,static_cast<const char*>(__data) + sented,__n - sented,MSG_NOSIGNAL);
            if(n <= 0){
                if (n < 0 && errno == EINTR)
                {
                    continue;
                }else{
                    return;
                }
            }
            sented += static_cast<size_t>(n);
        }
    }

    
    //client 处理
    void handle_client_read(int client_fd);

    int _listen_fd;
    int _port;
    std::atomic<bool> _running; // 被信号处理函数、accept 循环、工作线程同时访问，必须原子
    MessageCallback _msg_cb;
    TaggedMessageCallback _tagged_cb;   // 多协议场景优先于 _msg_cb
    CloseCallback _close_cb;
    //Ping_task ptask;

    //预留fd
    int _idle_fd = -1;
    std::chrono::milliseconds _idle_ms{30000};

    // 定时器实现名。默认 scan（500~5000 连接区间它其实最优，见 scan_timer.hpp 注释）
    std::string _timer_kind{"scan"};

    // 协议插件名。默认 echo：保证所有既有测试与 demo 行为完全不变。
    std::string _proto_name{"echo"};

};

