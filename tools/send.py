#!/usr/bin/env python3
"""
send.py —— 手动发消息的最小客户端。

为什么不用 nc：
  nc 拿不到「发完之后等多久再关」的控制权，
  也打印不出它到底收到了几个字节、内容是什么。
  调试一个消息驱动的服务器，这几件事全都需要看得见。

用法：
  python3 tools/send.py                          # 默认 6011 端口，echo 一条
  python3 tools/send.py -p 6011 -m "hello"       # 指定端口和内容
  python3 tools/send.py -p 6011 -m "slow-test" --slow-ms 2000
                                                 # 配合服务器 --slow-ms 观察长任务
  python3 tools/send.py -p 6011 -n 5 -m "msg{0}" # 连发 5 条，编号占位
  python3 tools/send.py -p 6011 -m "order" -n 20 # 验证同连接保序

关键参数：
  --hold N   发完不立刻关，等 N 秒（默认 0.5）。
             服务器日志里的 "close fd" 要等这里才出现，
             你要在 gdb 里看 close_conn 的话不要设 0。
  --nodelay  设 TCP_NODELAY。默认开着——
             Nagle 算法会把小包攒起来，调试时看日志会莫名延迟 40ms。
"""

import argparse
import socket
import sys
import time


def parse_args():
    p = argparse.ArgumentParser(description="socketlite manual client")
    p.add_argument("-p", "--port", type=int, default=6011)
    p.add_argument("-H", "--host", default="127.0.0.1")
    p.add_argument("-m", "--message", default="hello socketlite")
    p.add_argument("-n", "--count", type=int, default=1,
                   help="send N messages (message may contain {0} placeholder)")
    p.add_argument("--hold", type=float, default=0.5,
                   help="seconds to wait before closing (default 0.5)")
    p.add_argument("--timeout", type=float, default=5.0,
                   help="socket read timeout (default 5.0)")
    p.add_argument("--nodelay", dest="nodelay", action="store_true", default=True)
    p.add_argument("--no-nodelay", dest="nodelay", action="store_false")
    return p.parse_args()


def main():
    a = parse_args()

    s = socket.create_connection((a.host, a.port), timeout=a.timeout)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1 if a.nodelay else 0)
    print("[+] connected %s:%d  (nodelay=%s)" % (a.host, a.port, a.nodelay))

    sent = 0
    for i in range(a.count):
        text = a.message.format(i) if "{0}" in a.message else a.message
        payload = text.encode()
        s.sendall(payload)
        sent += len(payload)
        print("[>] send %3d bytes: %r" % (len(payload), payload))

    # 收满 count 条回复就停，或者超时就报出来
    s.settimeout(a.timeout)
    got = 0
    replies = []
    while len(replies) < a.count:
        try:
            chunk = s.recv(4096)
        except socket.timeout:
            print("[!] recv timeout, got %d/%d replies" % (len(replies), a.count))
            break
        if not chunk:
            print("[!] peer closed")
            break
        got += len(chunk)
        replies.append(chunk)
        print("[<] recv %3d bytes: %r" % (len(chunk), chunk))

    print("[=] sent=%d bytes  recv=%d bytes  replies=%d/%d"
          % (sent, got, len(replies), a.count))

    if a.hold > 0:
        print("[*] holding %.2fs so the server-side close is visible in logs" % a.hold)
        time.sleep(a.hold)

    s.close()
    print("[-] closed")
    return 0


if __name__ == "__main__":
    sys.exit(main())