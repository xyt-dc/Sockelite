# socketlite

从零手写的 Linux C++20 高并发服务端。**actor 形态的主从 Reactor + 可插拔协议层 + 真实业务**，不依赖任何网络框架。

单进程稳定持有 **10 万并发连接**，纯解析路径 **5.0 万 QPS**（P50 0.80ms，与同机 nginx 静态服务相差 10%）。核心代码 7,888 行。

**想直接跑起来看效果** → [二、部署](#二部署) → [三、个人信息收集页面](#三个人信息收集页面可运行的-demo)。那是一个完整闭环：浏览器表单 → HTTP/1.1 → 协议插件 → 业务线程 → PostgreSQL → 列表回显。

> 前身 [socket_server](https://github.com/xyt-dc/socket_server) 完成了五种并发模型的量化对比与 TLV 协议回归网。本项目保留其主从 Reactor 骨架，重做为「协议插件 + 真实业务」方向，新增 HTTP/WebSocket 与 C100k 验证。

---

## 一、整体结构

项目的核心是把**四件事彻底分开**，每件事由一个角色独占，互不越界：

| 角色 | 线程数 | 只做什么 | 绝不做什么 |
|---|---|---|---|
| **Acceptor** | 1 | `epoll_wait(listen_fd)` + `accept4` + 轮询分发 | 不碰任何已建立连接 |
| **IoReactor** | N（默认核数/2） | `recv` / `send` / wbuf / EPOLLOUT | **不执行业务代码** |
| **协议插件** | 被 io 线程调用 | 字节流 → 完整消息 | 不碰 fd、不碰线程 |
| **WorkerPool** | M（默认核数） | 业务逻辑、DB 访问 | 不碰 socket、不碰 epoll |

四条设计原则：

**1. 依赖倒置 —— 内核不认识协议。**
`lib/protocol/i_protocol.hpp` 是唯一物理边界。网络内核只 include 这个文件，永远不知道 HTTP / WebSocket 是什么。可客观验证：

```sh
grep -rinE "http|websocket|upgrade|opcode" \
     src/mthread/OLPT_server.hpp lib/Connection.hpp | grep -vE "★|//|\*" | wc -l
# → 0
```

改之前是 `OLPT_server.hpp → http_parser.hpp`（内核认识协议，一旦焊死无法替换），改之后是 `http_protocol.hpp → i_protocol.hpp`（协议认识内核）。**依赖方向反过来了，这就是全部。**

**2. 算法共享，状态不共享。**
`IProtocol` 是全局共享对象，被多个 io 线程同时调用 `cut()`，所以只能放**无状态算法**。解析进度（chunked 到哪了、WS 分片攒了多少）放进每连接私有的 `IProtoState`。放错位置的后果是三条连接的解析进度互相污染 —— 而且只在并发下出现、单线程测试 100% 通过。

**3. 切帧在 io 线程，不在 worker。**
`cut_and_enqueue` 把完整消息切好再投递，业务层**永远拿不到半条消息**。业务函数拿到的是 `(fd, data, size, proto_tag)`，里面没有任何 socket、epoll、wbuf 字段。

**4. 任何一层都不阻塞 io 线程。**
非阻塞 fd、`try_push` 入队、异步日志 —— 三者是同一个设计约束的三个体现。一次阻塞调用会让这个 reactor 上的所有连接一起等。

### 协议热插拔

新增一个协议 = 加一个 `.cpp` + 一行 `PROTO_REGISTER("ws", WsProtocol)`，内核 0 行改动、0 个 `switch` 要加。因为内核里的协议标识只是个不透明整数 `tag()`，它不解释 `2` 是 WS。

支持运行中切换：HTTP 请求带 `Upgrade: websocket` 时，`http_protocol` 返回 `Cut::Switched`，内核在同一 fd、同一线程、同一 `Connection` 对象上换掉解析器，**不需要网关层**。

### 背压

四级防御，从内到外：

1. **连接级** `Mailbox` 容量 4096，`_in_ready` 独占令牌保证同一连接永不并发进入业务回调
2. **全局就绪队列** 用 `try_push` 永不阻塞（调用方是 io 线程），满了降级并记录 `ready queue full`
3. **读配额** 单连接一次最多消耗 N 字节，防快客户端饿死他人
4. **客户端侧** 表现为 QPS 恒定 + 延迟线性上升，是明确的容量上限信号，而非丢包或崩溃

---

## 二、部署

### 依赖

| 依赖 | 版本 | 必需 | 说明 |
|---|---|---|---|
| CMake | ≥ 3.16 | ✅ | `find_package(PostgreSQL)` 需要 |
| GCC | ≥ 11 | ✅ | 需完整 C++20 支持 |
| pthread | 系统自带 | ✅ | |
| **libpq** | PostgreSQL 客户端库 | ⚠️ | 只有业务接口需要 |
| PostgreSQL | ≥ 12 | ⚠️ | 只有 `/api/person*` 需要 |

第三方库只有三个单头文件（`lib/third_party/`，已入库，无需下载）：moodycamel `ConcurrentQueue` / `BlockingConcurrentQueue` / `LightweightSemaphore`。

**Ubuntu / Debian 安装：**

```sh
sudo apt install build-essential cmake libpq-dev postgresql
```

### 构建

```sh
cmake -S . -B build && cmake --build build -j
```

产出三个可执行文件：

- `build/socketlite` —— 主程序
- `build/socketlite_old` —— 旧架构对照组（证明解耦不是自说自话）
- `build/socketlite_racetest` —— 回归测试，验证 per-connection 串行化不变式

### 启动

```sh
./build/socketlite [port] [timer] [idle-ms] [选项]
```

**位置参数**（按顺序，可全省）

| 参数 | 默认 | 含义 |
|---|---|---|
| `port` | 6003 | 监听端口 |
| `timer` | scan | 定时器：`scan`/`heap`/`rbtree`/`wheel` |
| `idle-ms` | 0 | 空闲超时毫秒，0 关闭 |

**命名参数**（顺序无关）

| 参数 | 默认 | 含义 |
|---|---|---|
| `--io=N` | 2 | io reactor 线程数，0=自动（核数/2） |
| `--workers=N` | 0 | 业务线程数，0=自动（核数） |
| `--mailbox-cap=N` | 4096 | 每连接 mailbox 上限，溢出即断连 |
| `--proto=NAME` | echo | `echo` 或 `http`（http 含 ws 升级） |
| `--slow-ms=N` | 0 | 业务回调 sleep N 毫秒，压测用 |
| `--log-level=L` | info | trace/debug/info/warn/error |

```sh
./build/socketlite                                   # echo 模式，6003
./build/socketlite 6011 --proto=http --workers=4     # HTTP + WebSocket
./build/socketlite 6011 --io=2 --workers=8 --slow-ms=100
```

> **4 核机器上 `--io=2 --workers=4` 是实测最优。** worker 加到 16 会抢核，reactor 吞吐从 5.0 万降到 2.6 万。

### 数据库（可选，仅 `/api/person*` 需要）

建表脚本已随仓库提供，见 `web/schema.sql`。

```sh
# 1. 建角色和库
sudo -u postgres psql -c "CREATE ROLE socketlite LOGIN PASSWORD 'socketlite';"
sudo -u postgres psql -c "CREATE DATABASE socketlite OWNER socketlite;"

# 2. 建表 + 索引
PGPASSWORD=socketlite psql -h 127.0.0.1 -U socketlite -d socketlite -f web/schema.sql
```

表结构（服务端和 DB 两侧都做校验，DB 的 CHECK 是最后一道防线；`created_at` 永远由 DB 生成，不接受客户端传入）：

```sql
CREATE TABLE person (
    id         bigserial   PRIMARY KEY,
    name       text        NOT NULL CHECK (length(name) BETWEEN 1 AND 64),
    class_name text        NOT NULL CHECK (length(class_name) BETWEEN 1 AND 64),
    gender     text        NOT NULL CHECK (gender IN ('male','female','other')),
    age        int         NOT NULL CHECK (age BETWEEN 1 AND 150),
    created_at timestamptz NOT NULL DEFAULT now()
);
```

连接串可用环境变量覆盖，不写死：

```sh
export PG_CONNINFO="host=127.0.0.1 port=5432 dbname=socketlite user=socketlite password=socketlite connect_timeout=2"
```

> `connect_timeout=2` 是刻意的：PG 挂掉时不让 worker 线程永久卡在连接上。

### 接口

`--proto=http` 后可用：

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/` | 首页（服务端直接返回一段 HTML） |
| GET | `/api/x` | 连通性探测，不碰数据库 |
| POST | `/api/person` | 新建记录，支持 form 与 JSON |
| GET | `/api/person/list` | 最新 50 条 |

```sh
curl -X POST http://127.0.0.1:6003/api/person \
     -H 'Content-Type: application/json' \
     -d '{"name":"张三","class_name":"一班","gender":"male","age":20}'
# {"ok":true,"id":1}

curl -X POST http://127.0.0.1:6003/api/person \
     -d 'name=李四&class_name=二班&gender=female&age=21'
# {"ok":true,"id":2}

curl http://127.0.0.1:6003/api/person/list
```

---

## 三、个人信息收集页面（可运行的 demo）

`web/person.html` 是本项目唯一的完整业务闭环：**表单 → HTTP → C++ 业务层 → PostgreSQL → 列表回显**。它存在的意义是把前面几层真正串起来跑一遍 —— 协议解析对不对、JSON 转义有没有漏、SQL 参数绑定是不是实打实的、`created_at` 有没有真的由 DB 生成，这些只有真接一个页面才看得出来。

### 三个字段和一个页面做了什么

表单字段与后端 `CHECK` 约束严格对齐（两边都校验：前端给友好提示，DB 做最后一道防线）：

| 字段 | 约束 | 说明 |
|---|---|---|
| `name` | 1–64 字符 | 姓名 |
| `class_name` | 1–64 字符 | 班级 |
| `gender` | `male` / `female` / `other` | 单选 |
| `age` | 1–150 整数 | 年龄 |
| `created_at` | — | **由 DB 生成，不接受客户端传入**（防伪造 / 防时钟不一致） |

页面功能：提交表单、实时错误提示、刷新列表（最新 50 条）、行入场动画。

### 提交格式可切换

页面顶部脚本里有一行开关：

```js
const SEND_MODE = 'form';   // 'form' 或 'json'
```

- `'form'` → `Content-Type: application/x-www-form-urlencoded`，body 为 `name=张三&age=20`
- `'json'` → `Content-Type: application/json`，body 为 JSON 对象

两种后端都支持（`parse_person` 按 `Content-Type` 分派）。可以在浏览器里改这一行、刷新，观察 Network 面板里请求体的差异 —— 这是理解「同一份业务语义、两种编码方式」最直接的实验。

### 怎么打开这个页面

页面里的 `API_BASE` 会自动判断部署方式：

```js
const API_BASE = location.protocol === 'file:' ? 'http://127.0.0.1:6003' : '';
```

**推荐：同源部署（零 CORS）。** 让页面和 API 由同一个源提供，此时 `API_BASE` 为空，请求走相对路径。

启动后端：

```sh
./build/socketlite 6003 --proto=http --workers=4
```

放到静态目录，用 nginx 提供页面（本仓库的 `web/` 里只有页面本身，nginx 配置不在版本库内）：

```sh
sudo mkdir -p /srv/socketlite/static
sudo cp web/person.html /srv/socketlite/static/informations.html
sudo chown www-data:www-data /srv/socketlite/static/informations.html
```

nginx 侧用 `alias` + `default_type` 暴露一个无后缀 URL（完整配置示例见下）：

```nginx
location = /informations {
    alias /srv/socketlite/static/informations.html;
    default_type "text/html";   # URI 无扩展名，不写这行浏览器会当文件下载
    charset utf-8;
    expires -1;
}
location /api/ {
    proxy_pass http://socketlite_backend;
    proxy_http_version 1.1;
    proxy_set_header Connection "";   # 复用上游 keepalive，见下节
}
```

然后访问 `http://<你的IP>/informations` 即可。页面与 `/api/` 同源，**不需要任何跨域头**。

> **不要用 `file://` 双击打开。** 虽然代码里有 `file:` 分支会退回 `http://127.0.0.1:6003`，但那是**跨域请求**，而后端**不发送任何 `Access-Control-Allow-Origin` 头**，浏览器的预检和实际请求都会被拦下，提交必然失败。这个分支只是留了个位置，没有真正可用性。

**只在本机试又不想装 nginx？** 把页面内容直接塞进服务端返回即可：`src/main.cpp` 里 `GET /` 目前返回一小段硬编码 HTML，把 `web/person.html` 的内容替换进去，再访问 `http://127.0.0.1:6003/` 就是同源的了。适合调试，不适合生产（每次改页面都要重新编译）。

### 页面对应的数据库

页面用到的表就是上面 `web/schema.sql` 建的那张。跑通的最小验证：

```sh
# 1. 后端起来
./build/socketlite 6003 --proto=http

# 2. 造一条数据
curl -X POST http://127.0.0.1:6003/api/person \
     -d 'name=张三&class_name=计科2301&gender=male&age=20'

# 3. 确认落库（不是只回了 200，是真的进了 PG）
PGPASSWORD=socketlite psql -h 127.0.0.1 -U socketlite -d socketlite \
     -X -A -t -c "SELECT count(*) FROM person;"

# 4. 读回来
curl -s http://127.0.0.1:6003/api/person/list | python3 -m json.tool
```

想看这条链路能扛多少并发，见「六、实测数据」（压测用的是 wrk + 脚本，不是页面）。

---

## 四、架构图

### 分层总览

```mermaid
flowchart TD
    subgraph L0["① 物理 / 内核层（Linux 内核，不用你做）"]
        K1["网卡 → 硬件中断 → NAPI 轮询"]
        K2["TCP/IP 协议栈<br/>重传 / 排序 / 流控 / 拥塞控制"]
        K3["socket 接收缓冲区"]
        K1 --> K2 --> K3
    end

    subgraph L1["② 服务器层 ✅"]
        S1["Acceptor<br/>epoll_wait + accept4"]
        S2["IoReactor × N<br/>recv / send / wbuf / EPOLLOUT"]
        S3["Mailbox（每连接一个）<br/>背压 + 串行化令牌"]
        S4["WorkerPool<br/>全局 ready 队列 + M worker"]
        S1 --> S2 --> S3 --> S4
    end

    subgraph L2["③ 消息边界层 ✅"]
        M1["每连接读缓冲区 rbuf"]
        M2["增量解析状态机<br/>不完整就等下次 recv"]
        M1 --> M2
    end

    subgraph L3["④ 协议层 ✅（插件，被 io 线程调用）"]
        P1["echo（tag=0）"]
        P2["HTTP/1.1（tag=1）<br/>请求行 / 头 / body / keep-alive"]
        P3["WebSocket（tag=2）<br/>Upgrade 握手 + 帧编解码"]
        P1 ~~~ P2 ~~~ P3
    end

    subgraph L4["⑤ 网关逻辑层 ❌ 不由本项目承担"]
        G1["路由 / 限流 / 上游池 / 负载均衡<br/>由外部 nginx 承担"]
    end

    subgraph L5["⑥ 业务层 ✅（同进程 C++）"]
        B1["biz::person_api<br/>校验 / JSON / SQL"]
        B2["libpq → PostgreSQL 16"]
        B1 --> B2
    end

    K3 --> S2
    S4 --> M1
    M2 --> P1
    M2 --> P2
    M2 --> P3
    P1 --> B1
    P2 --> B1
    P3 --> B1
    G1 -.->|"可选前置（nginx 反向代理）"| S1

    style L1 fill:#d4edda,stroke:#28a745
    style L2 fill:#d4edda,stroke:#28a745
    style L3 fill:#d4edda,stroke:#28a745
    style L4 fill:#f8d7da,stroke:#dc3545
    style L5 fill:#cce5ff,stroke:#004085
```

### 线程模型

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
        I2["handle_read<br/>recv → 切帧 → 组 Msg → 入队"]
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
    POOL -.->|"回包走 send_wbuf(fd)"| I4
```

---

## 五、目录

**核心代码 7,888 行**（不含 `third_party` 与 `bench`）。

```
socketlite/
├── lib/                       通用基础设施（2,505 行，协议无关）
│   ├── epoll.hpp              epoll 的 RAII 封装：add/mod/del + 错误处理
│   ├── Connection.hpp         连接对象：rbuf / wbuf（读偏移 + 摊销压缩）/ 逻辑关闭标志
│   ├── blocking_queue.hpp     有界阻塞队列（条件变量 + 关闭语义）
│   ├── Iothread_pool.hpp      io 线程池
│   ├── protocol/              ★ 解耦的物理边界
│   │   ├── i_protocol.hpp     IProtocol / IProtoState / Cut 四态枚举
│   │   ├── registry.hpp       名字 → 工厂注册表 + PROTO_REGISTER 自注册宏
│   │   └── sha1_base64.hpp    WS 握手用的 SHA1 + base64
│   ├── http/http_parse.hpp    请求行 / 头 / body 偏移 / URL 解码 / 平铺 JSON 提取
│   ├── pg/pg_conn.hpp         libpq 的 RAII 封装：Conn / Result / thread_local 连接
│   ├── log/                   异步日志：SPSC 无锁环形队列 + 分级
│   └── third_party/           moodycamel 三个单头文件（已入库）
│
├── src/                       服务端实现（4,690 行）
│   ├── main.cpp               装配层：解析参数、把 tag → handler 绑起来
│   ├── main_old.cpp           旧架构对照组入口
│   ├── mthread/               ★ 并发内核
│   │   ├── OLPT_server.hpp    主从 Reactor 本体（1,088 行）
│   │   ├── OLPT_old.hpp       旧版：静态 shard 绑定 + per-shard 池（对照用）
│   │   └── mailbox.hpp        Mailbox 串行化令牌 + WorkerPool 全局就绪队列
│   ├── proto/                 ★ 协议插件
│   │   ├── echo_protocol.*    收什么回什么（默认，供既有脚本兼容）
│   │   ├── http_protocol.*    HTTP/1.1 + 检测 Upgrade 后返回 Cut::Switched
│   │   └── ws_protocol.*      WS 帧编解码 + 分片 + 101 握手
│   ├── server/                TCP 基类：socket → bind → listen 的公共部分
│   ├── timer/                 定时器四种实现可切换 + 空闲连接扫描器
│   └── biz/person_api.hpp     ★ 业务层：表单校验 / JSON / SQL（唯一业务文件）
│
├── bench/                     性能实验（1,587 行，不参与构建）
│   ├── race_serial.cpp        回归测试：撞出 per-connection 串行化破坏（0=PASS）
│   ├── queue_semantics.cpp    队列语义验证
│   ├── wbuf_offset_test.cpp   wbuf 读偏移的正确性
│   ├── wbuf_perf.cpp          erase(0,n) 与偏移版的性能对比
│   ├── erase_cost.cpp         O(N²) 搬移的量化
│   ├── bench_decouple.py      解耦效果对比
│   └── ws_client.py           WebSocket 客户端
│
├── tools/                     辅助脚本
│   ├── loc/                   代码行数统计器（含自测）
│   ├── send.py                原始 socket 发包工具
│   └── env.sh                 本地环境变量（不入库，见 .gitignore）
│
├── web/                       前端 + 建表脚本
│   ├── person.html            个人信息收集前端（表单 + 列表，含动画）
│   └── schema.sql             PostgreSQL 建表脚本（含 CHECK 约束与索引）
├── CMakeLists.txt             三个 target：主程序 / 对照组 / 回归测试
├── RUNNING.md                 启动参数速查
├── LICENSE                    MIT
└── README.md                  本文件
```

---

## 六、实测数据

4 核 Intel Xeon Gold 6133 @2.5GHz / 7.9GB / GCC 13.3 / PostgreSQL 16.16，`--io=2 --workers=4`，wrk 固定 4 线程。

| 场景 | 并发 | QPS | P50 | P99 |
|---|---|---|---|---|
| nginx 静态（基线） | 50 | 56,017 | 0.72ms | 3.30ms |
| **socketlite 纯解析（无 DB）** | 50 | **50,413** | 0.80ms | 3.71ms |
| GET `/api/person/list` | 200 | 5,053 | 18.87ms | 347ms |
| POST `/api/person` | 200 | 3,854 | 25.36ms | 48.90ms |

**C100k：** 单进程 100,000/100,000 连接建立成功，20 秒后 100% 存活（fd=46，RSS 126MB，8 线程）。已持有 10 万连接时仍在正常服务。

**零丢包：** 单次压测 41,148 完成 + 29 客户端超时，数据库实际入库 41,195 行，严丝合缝 —— 超时是响应慢被判超时，不是写失败。

**已知瓶颈（诚实记录）：** 带数据库路径只有 3.9k–5.0k QPS，且不随 worker 数扩展。根因是 libpq 同步阻塞会占满 worker 线程（PG 自身 10.3k TPS、查询执行 0.24ms，不是 PG 的锅）。修法是改事件驱动（`PQsendQuery`）或引入连接池 + 批处理。

---

## 七、Roadmap

- ✅ 主从 Reactor + actor 消息传递 + 背压
- ✅ 协议插件层（echo / HTTP / WS）+ 运行中协议切换
- ✅ 写路径闭环（wbuf 读偏移 + 摊销压缩，消除 O(N²)）
- ✅ 空闲超时 + 定时器四实现
- ✅ 真实业务（表单 → PostgreSQL）+ C100k 验证
- ⏳ **单元测试补齐**（当前是端到端 + 压测验证，无 gtest/catch2）
- ⏳ Redis 读缓存 + 写队列
- ⏳ libpq 异步化（消除 worker 阻塞）
- 🔜 TLS（`SSL_ERROR_WANT_READ/WRITE`，依赖现有 wbuf）
- 🔜 HTTP/2

---

## 八、License

**Copyright © 2026 xyt-dc. All rights reserved.**

这是**个人学习项目**，用于展示服务端设计与实现能力。以 MIT License 发布（见 `LICENSE`），你可以自由使用、修改、分发，但请注意：

**允许**
- 学习、阅读、fork、在你自己的项目里复用代码
- 二次开发、改造、用于教学或作业（请遵守你所在机构的学术规范）
- 商用（MIT 允许），但记得保留版权声明

**期望**
- 如果你从中学到了东西，欢迎点个 ⭐ 或提 issue 交流
- **不要把本项目直接当作你的作品提交或写入简历。** 这既是诚信问题，也对你没好处 —— 面试官一追问细节就会露馅
- 发现问题欢迎开 issue，比直接抄走更有价值

**免责**
本项目为学习用途，未经生产环境检验，不提供任何明示或暗示的担保。若用于生产环境，请自行完成充分测试与安全审计。

---

## 参考

- [前身项目 socket_server](https://github.com/xyt-dc/socket_server) —— 五种并发模型量化对比 + TLV 协议回归网
- Linux `epoll(7)` / `tcp(7)`
- RFC 6455（WebSocket）、RFC 7230（HTTP/1.1）
