#!/usr/bin/env python3
"""
bench_compare.py —— 新旧架构正面对照

────────────────────────────────────────────────────────────────────────
为什么必须有这个脚本
────────────────────────────────────────────────────────────────────────
只跑新架构说明「它自己还行」，不能说明「重构有意义」。
唯一可信的论证方式：同一份业务代码、同一套压测客户端、
同一台机器，分别打新旧两个二进制，比较尾延迟。

两个二进制：
  socketlite      新：actor 形态（IoReactor 只做 I/O，worker 池共享队列）
  socketlite_old  旧：静态 shard 绑定（每连接固定落在某 shard 的私有池）

实验设计的关键：让「慢请求」和「快请求」同时存在
  服务端约定 payload "slow" 前缀 → sleep；其它 → 立即返回。
  于是每个 shard 上都会混有长任务和短任务。

  ★ 旧架构的病灶就在这：短任务只要和长任务落在同一个 shard，
    就要排在长任务后面 —— 它没有别的线程可以借。
    新架构没有这个问题：短任务的 mailbox 被任意空闲 worker 接走。

────────────────────────────────────────────────────────────────────────
判据
────────────────────────────────────────────────────────────────────────
关注 p99（尾延迟），而非均值：
  旧架构 p99 ≈ slow_ms × 该 shard 上排队的慢任务数
  新架构 p99 ≈ 基线（只要 worker 池没被慢任务占满）

如果两者接近，说明重构没解决任何真实问题；
如果旧架构 p99 显著劣化，重构的价值就被量化了。
"""

import argparse
import os
import socket
import subprocess
import sys
import threading
import time


def wait_port(port, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def percentile(values, p):
    if not values:
        return float("nan")
    ordered = sorted(values)
    k = (len(ordered) - 1) * (p / 100.0)
    lo, hi = int(k), min(int(k) + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


class SlowLoad:
    """持续制造慢请求的长连接（payload 带 slow 前缀触发服务端 sleep）"""

    def __init__(self, port, count, period=0.02):
        self.port, self.count, self.period = port, count, period
        self._stop = threading.Event()
        self._threads = []
        self.done = 0

    def _run(self, idx):
        payload = b"slow-%03d" % idx
        while not self._stop.is_set():
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=15) as s:
                    s.settimeout(15)
                    while not self._stop.is_set():
                        s.sendall(payload)
                        got = b""
                        while len(got) < len(payload):
                            chunk = s.recv(65536)
                            if not chunk:
                                raise ConnectionError("closed")
                            got += chunk
                        self.done += 1
                        time.sleep(self.period)
            except OSError:
                if not self._stop.is_set():
                    time.sleep(0.05)

    def start(self):
        for i in range(self.count):
            t = threading.Thread(target=self._run, args=(i,), daemon=True)
            t.start()
            self._threads.append(t)
        time.sleep(0.4)

    def stop(self):
        self._stop.set()
        for t in self._threads:
            t.join(timeout=2.0)


def measure_fast(port, count, timeout=15.0):
    """串行测短请求 RTT —— 测的是「我这一条要等多久」"""
    lat = []
    errors = 0
    for _ in range(count):
        t0 = time.perf_counter()
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
                s.settimeout(timeout)
                s.sendall(b"ping-000")
                got = b""
                while len(got) < 8:
                    chunk = s.recv(65536)
                    if not chunk:
                        raise ConnectionError("closed")
                    got += chunk
            lat.append((time.perf_counter() - t0) * 1000.0)
        except OSError:
            errors += 1
        time.sleep(0.005)
    return lat, errors


def run_case(binary, port, args, slow_conns, samples, label, old_mode=False):
    # ★★ 公平性的全部要害就在这几行。
    #
    #   新架构：--workers N  = 【全局】worker 总数
    #   旧架构：--workers N  = 【每个 shard】的池线程数
    #
    #   所以旧架构的真实总并发 = shards × workers。
    #   如果两边都直传 args.workers，旧架构会白得 shards 倍线程，
    #   比较的就不是「架构」而是「谁线程多」—— 实验彻底失效。
    #
    #   这里统一以【总业务线程数】 args.workers 为准：
    #     新：直接给 args.workers
    #     旧：args.workers / shards，向上取整（总数守恒）
    #   于是两边总线程数相同，唯一变量变成：
    #     「一条慢连接能不能借到别的 shard 的线程」
    if old_mode:
        per_shard = max(1, -(-args.workers // args.shards))
    else:
        per_shard = args.workers

    cmd = [binary, str(port),
           "--io=%d" % args.shards,
           "--workers=%d" % per_shard,
           "--slow-ms=%d" % args.slow_ms]
    log = open("/tmp/cmp_%s.log" % label, "w")
    proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
    if not wait_port(port):
        proc.kill(); log.close()
        raise RuntimeError("server %s failed to start" % label)

    load = SlowLoad(port, slow_conns)
    try:
        load.start()
        lat, errors = measure_fast(port, samples)
    finally:
        load.stop()
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()

    return {
        "label":  label,
        "n":      len(lat),
        "errors": errors,
        "p50":    percentile(lat, 50),
        "p95":    percentile(lat, 95),
        "p99":    percentile(lat, 99),
        "max":    max(lat) if lat else float("nan"),
        "slow_done": load.done,
        "threads": per_shard if old_mode else args.workers,
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--new",  default="./socketlite")
    ap.add_argument("--old",  default="./socketlite_old")
    ap.add_argument("--shards", type=int, default=2,
                    help="新=io 线程数，旧=shard 数（两边都传，保持可比）")
    ap.add_argument("--workers", type=int, default=4,
                    help="【总】业务线程数；旧架构会按 shards 均分")
    ap.add_argument("--slow-ms", type=int, default=50)
    ap.add_argument("--slow-conns", type=int, default=4,
                    help="慢连接数；> 每 shard 池容量时旧架构必然排队")
    ap.add_argument("--samples", type=int, default=200)
    ap.add_argument("--repeat", type=int, default=3,
                    help="每个架构重复几次，取 p99 中位数，抵消抖动")
    args = ap.parse_args()

    for b in (args.new, args.old):
        if not os.path.exists(b):
            sys.exit("binary not found: %s" % b)

    print("=" * 78)
    total = args.workers
    old_per = max(1, -(-args.workers // args.shards))
    print("配置：shards/io=%d  slow_ms=%d  slow_conns=%d  samples=%d  repeat=%d"
          % (args.shards, args.slow_ms, args.slow_conns,
             args.samples, args.repeat))
    print("总业务线程数对齐为 %d：新架构 --workers=%d（全局池），"
          "旧架构 --workers=%d（每 shard，%d shards × %d = %d）"
          % (total, total, old_per, args.shards, old_per, old_per * args.shards))
    print("=" * 78)

    port = 6400
    new_runs, old_runs = [], []

    print("\n[新架构] actor 形态：IoReactor 只做 I/O，worker 共享全局队列")
    for i in range(args.repeat):
        r = run_case(args.new, port + i, args, args.slow_conns, args.samples,
                     "new%d" % i)
        new_runs.append(r)
        print("  第%d次: p50=%7.2f  p95=%7.2f  p99=%7.2f  max=%8.2f  "
              "errors=%d  slow_done=%d"
              % (i + 1, r["p50"], r["p95"], r["p99"], r["max"],
                 r["errors"], r["slow_done"]))
    port += args.repeat

    print("\n[旧架构] 静态 shard：每连接固定归属一个 shard 的私有池")
    for i in range(args.repeat):
        r = run_case(args.old, port + i, args, args.slow_conns, args.samples,
                     "old%d" % i, old_mode=True)
        old_runs.append(r)
        print("  第%d次: p50=%7.2f  p95=%7.2f  p99=%7.2f  max=%8.2f  "
              "errors=%d  slow_done=%d"
              % (i + 1, r["p50"], r["p95"], r["p99"], r["max"],
                 r["errors"], r["slow_done"]))
    port += args.repeat

    def med(runs, key):
        vals = sorted(r[key] for r in runs)
        return vals[len(vals) // 2]

    new_p99, old_p99 = med(new_runs, "p99"), med(old_runs, "p99")
    new_tot_err = sum(r["errors"] for r in new_runs)
    old_tot_err = sum(r["errors"] for r in old_runs)

    print()
    print("=" * 78)
    print("结论（p99 取 %d 次中位数）" % args.repeat)
    print("=" * 78)
    print("  新架构 p99 = %8.2f ms   (errors=%d)" % (new_p99, new_tot_err))
    print("  旧架构 p99 = %8.2f ms   (errors=%d)" % (old_p99, old_tot_err))
    if new_p99 > 0:
        print("  旧/新 倍数 = %.1fx" % (old_p99 / new_p99))

    print()
    slow_ms = args.slow_ms
    if old_p99 > slow_ms * 0.7:
        print("  ★ 旧架构 p99 已经接近 slow_ms(%d ms) —— 短请求被长请求堵住了，"
              % slow_ms)
        print("    因为同 shard 内没有可以借用的线程。")
    if new_p99 < slow_ms * 0.3:
        print("  ★ 新架构 p99 远低于 slow_ms —— 短请求绕过了排队的慢请求，")
        print("    被池里其它空闲 worker 立刻接走。")


if __name__ == "__main__":
    main()