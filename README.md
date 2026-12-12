# socketlite

一个精简的 Linux C++ TCP 服务端示例，包含 OLPT 主从 Reactor、空闲连接定时器和异步日志；不包含 TLV 协议和测试套件。

## 构建

依赖 CMake 3.16+、支持 C++20 的 GCC/Clang 和 pthread。

```sh
cmake -S . -B build
cmake --build build -j
```

## 运行

```sh
./build/socketlite [port] [scan|heap|rbtree|wheel] [idle-ms]
```

例如：

```sh
./build/socketlite 6003 scan 30000
```

服务端是原始字节 echo 示例，默认启动 2 个从 Reactor，每个从 Reactor 配置 1 个业务线程。`MessageCallback` 每次收到 `recv()` 的字节块就调用一次；TCP 不提供消息边界，应用层需要自行缓存并解析自己的协议。把每个从 Reactor 的业务线程数改为大于 1 时，业务层还应考虑同一连接上的任务顺序。

## 目录

- `src/mthread/OLPT_server.hpp`：主从 Reactor 实现。
- `src/server/`：TCP 服务基类和 socket 初始化。
- `src/timer/`：定时器接口、工厂、四种实现及空闲扫描器。
- `lib/`：连接对象、epoll 封装和有界业务线程池。
- `lib/log/`：异步日志实现。

此项目面向 Linux，使用 `epoll`、`eventfd` 和 `accept4`。

## 架构总览

```mermaid
flowchart TD
    subgraph L0["① 物理 / 内核层（Linux 内核，不用你做）"]
        K1["网卡 → 硬件中断 → NAPI 轮询"]
        K2["TCP/IP 协议栈<br/>重传 / 排序 / 流控 / 拥塞控制"]
        K3["socket 接收缓冲区"]
        K1 --> K2 --> K3
    end

    subgraph L1["② 服务器层（✅ 你已实现）"]
        S1["Acceptor<br/>epoll_wait + accept4"]
        S2["IoReactor × N<br/>recv / send / wbuf / EPOLLOUT"]
        S3["Mailbox（每连接一个）<br/>背压 + 串行化令牌"]
        S4["WorkerPool<br/>全局 ready 队列 + M worker"]
        S1 --> S2 --> S3 --> S4
    end

    subgraph L2["③ 消息边界层（⬜ 待建 —— 第一个卡点）"]
        M1["每连接读缓冲区 rbuf"]
        M2["增量解析状态机<br/>不完整就等下次 recv"]
        M1 --> M2
    end

    subgraph L3["④ 协议层（⬜ 待建）"]
        P1["HTTP/1.1 解析<br/>请求行 / 头 / body / keep-alive"]
        P2["WebSocket 升级<br/>Upgrade 握手 + 帧编解码"]
        P3["自定义协议<br/>长度前缀 / protobuf"]
        P1 ~~~ P2 ~~~ P3
    end

    subgraph L4["⑤ 网关逻辑层（⬜ 待建 —— nginx 的本职）"]
        G1["路由匹配 location"]
        G2["限流 / 连接数限制"]
        G3["上游连接池<br/>复用 TCP，避免三次握手"]
        G4["负载均衡<br/>轮询 / 最少连接"]
    end

    subgraph L5["⑥ 业务层（Go，独立进程）"]
        B1["Go 服务<br/>Gin / net/http / gorilla/websocket"]
        B2["DB / Redis / 消息队列"]
        B1 --> B2
    end

    K3 --> S2
    S4 --> M1
    M2 --> P1
    P1 --> G1
    P2 --> G1
    P3 --> G1
    G2 --> G3 --> G4
    G4 -->|"unix socket<br/>或 HTTP 回环"| B1

    style L1 fill:#d4edda,stroke:#28a745
    style L2 fill:#fff3cd,stroke:#ffc107
    style L3 fill:#fff3cd,stroke:#ffc107
    style L4 fill:#fff3cd,stroke:#ffc107
    style L5 fill:#cce5ff,stroke:#004085
```

## 线程模型

```mermaid
flowchart TB
    CLIENT["客户端 × 1000+"]

    subgraph MAIN["主线程 · Acceptor —— 只做 accept"]
        direction TB
        A1["epoll_wait<br/>监听的只有 listen_fd"]
        A2["accept4<br/>SOCK_NONBLOCK | SOCK_CLOEXEC"]
        A3["round-robin 选一个 io"]
    end

    subgraph IOG["io 线程 × N · IoReactor —— 只做 I/O，永不跑业务"]
        direction TB
        I0["loop()"]
        I1["epoll_wait<br/>kWaitMs = 100"]
        I2["handle_read<br/>recv → 组 Msg → 入队"]
        I3["handle_write<br/>EPOLLOUT 刷 wbuf"]
        I4["do_pending<br/>跨线程任务（仅 adopt / send）"]
        I5["evict_idle<br/>每 100ms 扫空闲连接"]
        I0 --> I1
        I1 --> I2
        I1 --> I3
        I1 --> I4
        I1 --> I5
    end

    subgraph BLACK["业务黑盒 —— 不认识 fd / epoll / wbuf"]
        direction TB
        MB["Mailbox × 每连接一个<br/>deque&lt;Msg&gt; + _in_ready 令牌"]
        RD["全局 ready 队列<br/>deque&lt;shared_ptr&lt;Mailbox&gt;&gt;"]
        subgraph POOL["WorkerPool × M 线程"]
            direction LR
            W1["worker#0"]
            W2["worker#1"]
            W3["worker#..."]
        end
        MB -->|"首次入队才挂入"| RD
        RD -->|"pop 即独占"| POOL
        POOL -->|"release() 后还有活"| RD
    end

    CLIENT -->|"TCP 三次握手"| A1
    A1 --> A2 --> A3
    A3 -->|"run_in_loop(adopt)"| I4
    I2 -->|"仅此一条出路"| MB
    POOL -.->|"回包走 send(fd)"| I4
```
