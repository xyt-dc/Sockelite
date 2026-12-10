#!/usr/bin/env python3
"""
验证旧架构（静态 shard + per-shard 池）的【顺序性缺陷】

原理：
  旧架构 dispatch_data() 为【每一个 recv 分块】单独 submit 一个 task。
  当 shard 的池线程数 >= 2 时，同一个连接的相邻分块会变成两个互相独立的
  task，被两个不同的 worker 同时 pop 出来执行 —— 业务回调因此
  ① 并发，② 乱序。

判据：单连接连发大量带序号的消息，回包必须严格递增。
"""
import socket
import sys

HOST = "127.0.0.1"


def run(port, n_msgs, label):
    s = socket.create_connection((HOST, port))
    s.settimeout(10)

    # 每条固定 16 字节，方便按块解析，同时制造足够多的 recv 分块
    payload = b"".join(b"%015d|" % i for i in range(n_msgs))
    assert len(payload) == n_msgs * 16

    s.sendall(payload)

    buf = b""
    while buf.count(b"|") < n_msgs:
        chunk = s.recv(65536)
        if not chunk:
            break
        buf += chunk
    s.close()

    parts = buf.split(b"|")[:-1]
    seq = [int(p) for p in parts]

    in_order = all(seq[i] < seq[i + 1] for i in range(len(seq) - 1))
    missing = n_msgs - len(seq)

    print("  %-10s 收到=%d/%d  缺失=%d  严格递增=%s"
          % (label, len(seq), n_msgs, missing, in_order))

    if not in_order:
        # 找出第一处逆序，量化乱序程度
        bad = [i for i in range(len(seq) - 1) if seq[i] >= seq[i + 1]]
        print("            首处逆序位置=%d  (%d -> %d), 逆序点共 %d 处"
              % (bad[0], seq[bad[0]], seq[bad[0] + 1], len(bad)))
    return in_order and missing == 0


if __name__ == "__main__":
    port = int(sys.argv[1])
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 2000
    label = sys.argv[3] if len(sys.argv) > 3 else "result"
    ok = run(port, n, label)
    sys.exit(0 if ok else 1)