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
