# 起服务

## 构建

```sh
cmake -S . -B build && cmake --build build -j
```

## 启动

```sh
./build/socketlite [port] [timer] [idle-ms] [选项]
```

## 位置参数（按顺序，可全省）

| 参数 | 默认 | 含义 |
|---|---|---|
| `port` | 6003 | 监听端口 |
| `timer` | scan | 定时器实现：`scan`/`heap`/`rbtree`/`wheel` |
| `idle-ms` | 0 | 空闲超时毫秒，0 关闭 |

## 命名参数（顺序无关）

| 参数 | 默认 | 含义 |
|---|---|---|
| `--io=N` | 2 | io reactor 线程数，0=自动（核数/2） |
| `--workers=N` | 0 | 业务线程数，0=自动（核数） |
| `--mailbox-cap=N` | 4096 | 每连接 mailbox 容量上限，溢出即断连（背压） |
| `--proto=NAME` | echo | 协议插件：`echo` 或 `http`（http 含 ws 升级） |
| `--slow-ms=N` | 0 | 业务回调里 sleep N 毫秒，压测用 |
| `--log-level=L` | info | trace/debug/info/warn/error |

## 例子

```sh
./build/socketlite                                    # echo，6003
./build/socketlite 6011 --proto=http --workers=4      # HTTP + WS
./build/socketlite 6011 --io=2 --workers=8 --slow-ms=100
```

`--proto=http` 后的路由：`GET /`、`GET /api/x`、`POST /api/person`、`GET /api/person/list`（后两个需 PostgreSQL，连接串见 `PG_CONNINFO` 环境变量）。

**4 核机器上 `--io=2 --workers=4` 是实测最优**，worker 加到 16 会抢核，reactor 吞吐从 5.0 万降到 2.6 万。