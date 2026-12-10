#!/usr/bin/env python3
"""
手工实现的 WebSocket 客户端 —— 只为了验证 socketlite 的 ws 插件。

★ 为什么不用 websocket-client 库：
   用库验证等于「相信库的解析器和我的解析器看法一致」，
   它可能容忍我的错误。手写一遍，RFC 6455 的每条规则都显式检查，
   错在哪一步一目了然。

用法:
   python3 bench/ws_client.py [port]        # 默认 6022
"""
import base64
import hashlib
import os
import socket
import struct
import sys

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def make_frame(payload: bytes, opcode: int = 0x1, fin: bool = True) -> bytes:
    """构造【客户端 → 服务端】帧。客户端帧必须 mask。"""
    mask = os.urandom(4)
    masked = bytes(b ^ mask[i % 4] for i, b in enumerate(payload))
    n = len(payload)
    b0 = (0x80 if fin else 0x00) | (opcode & 0x0F)
    if n <= 125:
        hdr = bytes([b0, 0x80 | n])
    elif n <= 0xFFFF:
        hdr = bytes([b0, 0x80 | 126]) + struct.pack(">H", n)
    else:
        hdr = bytes([b0, 0x80 | 127]) + struct.pack(">Q", n)
    return hdr + mask + masked


def recv_exact(s: socket.socket, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            raise EOFError("peer closed while reading %d bytes (got %d)" % (n, len(buf)))
        buf += chunk
    return buf


def read_frame(s: socket.socket):
    """读【服务端 → 客户端】帧。服务端帧必须不带 mask。"""
    b0, b1 = recv_exact(s, 2)
    fin = bool(b0 & 0x80)
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    ln = b1 & 0x7F

    if masked:
        raise AssertionError("RFC 6455 violation: server frame MUST NOT be masked")

    if ln == 126:
        ln = struct.unpack(">H", recv_exact(s, 2))[0]
    elif ln == 127:
        ln = struct.unpack(">Q", recv_exact(s, 8))[0]

    return fin, opcode, recv_exact(s, ln) if ln else b""


def handshake(port: int):
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    key = base64.b64encode(os.urandom(16)).decode()
    req = (
        "GET /ws HTTP/1.1\r\n"
        f"Host: 127.0.0.1:{port}\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Key: {key}\r\n"
        "Sec-WebSocket-Version: 13\r\n"
        "\r\n"
    )
    s.sendall(req.encode())

    resp = b""
    while b"\r\n\r\n" not in resp:
        chunk = s.recv(4096)
        if not chunk:
            raise EOFError("server closed during handshake")
        resp += chunk

    expect = base64.b64encode(hashlib.sha1((key + GUID).encode()).digest()).decode()
    text = resp.decode("latin-1")
    ok = ("101" in text.split("\r\n")[0]) and (expect in text)
    return s, key, text, expect, ok


def main() -> int:
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 6022
    s, key, text, expect, ok = handshake(port)

    print("=== 1. handshake ===")
    print(text.strip())
    print("key        :", key)
    print("expect     :", expect)
    print("RESULT     :", "PASS" if ok else "FAIL")
    if not ok:
        return 1

    print("\n=== 2. text frame (<=125 bytes) ===")
    s.sendall(make_frame(b"hello ws"))
    fin, op, data = read_frame(s)
    print("fin=%s op=%d payload=%r" % (fin, op, data))
    assert fin and op == 0x1 and data == b"echo: hello ws", "text echo mismatch"

    print("\n=== 3. long frame (126 -> 2-byte extended length) ===")
    s.sendall(make_frame(b"x" * 300))
    fin, op, data = read_frame(s)
    print("fin=%s op=%d len=%d prefix=%r" % (fin, op, len(data), data[:16]))
    # 300 + len("echo: ")=6 -> 306
    assert op == 0x1 and len(data) == 306, "long echo length mismatch"

    print("\n=== 4. fragmentation (text + 2 continuations) ===")
    s.sendall(make_frame(b"AB", opcode=0x1, fin=False))
    s.sendall(make_frame(b"CD", opcode=0x0, fin=False))
    s.sendall(make_frame(b"EF", opcode=0x0, fin=True))
    fin, op, data = read_frame(s)
    print("fin=%s op=%d payload=%r" % (fin, op, data))
    assert fin and op == 0x1 and data == b"echo: ABCDEF", "fragment reassembly mismatch"

    print("\n=== 5. ping -> pong ===")
    s.sendall(make_frame(b"ping!", opcode=0x9))
    fin, op, data = read_frame(s)
    print("fin=%s op=%d (0xA=pong) payload=%r" % (fin, op, data))
    assert op == 0xA and data == b"ping!", "pong mismatch"

    print("\n=== 6. close ===")
    s.sendall(make_frame(struct.pack(">H", 1000), opcode=0x8))
    fin, op, data = read_frame(s)
    print("fin=%s op=%d payload=%r" % (fin, op, data))
    assert op == 0x8, "close echo missing"

    s.close()
    print("\nALL PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())