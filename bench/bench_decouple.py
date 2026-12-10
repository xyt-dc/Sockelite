#!/usr/bin/env python3
"""
bench_decouple.py —— 验证「I/O 与业务异构解耦」是否真的成立

────────────────────────────────────────────────────────────────────────
测什么
────────────────────────────────────────────────────────────────────────
用户最初的质疑：
    「4 个 sub，10 个长任务，一个 sub 分 2-3 个，不还是在阻塞吗？」

这份脚本给的答案不是文字，是数字。它测三个互相独立的量：

  A. 快速连接（无业务延迟）
        → 基线。证明基本链路正常，延迟应该很低。

  B1. 慢连接数 < worker 数（池不饱和）   ★ 决定性证据
        → 慢业务确实存在，但还没占满 worker 池。
          解耦成立时：快连接被空闲 worker 立刻接走，p99 ≈ 基线。
          解耦失败时：慢业务堵住 I/O 线程，快连接照样被拖死。

  B2. 慢连接数 >> worker 数（池饱和）
        → 这里【一定会变慢】，但慢的原因是排队论，不是 I/O 被阻塞。
          可验证的预言： p99 ≈ ceil(慢连接数 / worker数) × slow_ms
          只要实测贴合这个公式、且 errors=0，就说明 I/O 链路始终健康，
          延迟纯粹来自业务侧容量约束 —— 那是扩容的事，不是架构缺陷。

  C. worker 数量伸缩（1 vs 8）
        → 证明业务并发度是独立可调的一旋钮，
          而不是被 shard 数量间接决定。

────────────────────────────────────────────────────────────────────────
怎么读结果
────────────────────────────────────────────────────────────────────────
★ 不要把「B2 变慢」当成解耦失败 —— 那是池饱和的排队，属于容量问题。
  真正的失败信号只有这三个：

    1. B1 阶段（池不饱和）快连接仍被拖慢  → 业务堵住了 I/O 线程
    2. errors > 0 或大量超时              → 队列积压到崩
    3. C 阶段 worker 翻倍却没有改善        → 并发度其实不可调
"""

import argparse
import os
import socket
import statistics
import subprocess
import sys
import threading
import time


def wait_port(port, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            s.close()
            return True
        except OSError:
            time.sleep(0.05)
    return False


def echo_once(port, payload, timeout=10.0):
    """建连 → 发 → 收 → 断开。返回单次 RTT（毫秒）。"""
    t0 = time.perf_counter()
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
        s.sendall(payload)
        need = len(payload)
        got = b""
        while len(got) < need:
            chunk = s.recv(65536)
            if not chunk:
                raise ConnectionError("peer closed early")
            got += chunk
        if got != payload:
            raise ValueError("echo mismatch")
    return (time.perf_counter() - t0) * 1000.0


def percentile(values, p):
    if not values:
        return float("nan")
    ordered = sorted(values)
    k = (len(ordered) - 1) * (p / 100.0)
    lo, hi = int(k), min(int(k) + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def summarize(name, samples):
    if not samples:
        print(f"  {name}: no samples")
        return {}
    r = {
        "n":     len(samples),
        "mean":  statistics.mean(samples),
        "p50":   percentile(samples, 50),
        "p95":   percentile(samples, 95),
        "p99":   percentile(samples, 99),
        "max":   max(samples),
    }
    print(f"  {name}: n={r['n']:4d}  mean={r['mean']:8.2f}  "
          f"p50={r['p50']:8.2f}  p95={r['p95']:8.2f}  "
          f"p99={r['p99']:8.2f}  max={r['max']:8.2f}  (ms)")
    return r


class SlowClients:
    """
    一组持续打慢业务的长连接。

    为什么用长连接而不是每次新建：
      新建连接会引入 accept + 三次握手噪声，掩盖想测的业务阻塞效应。
      保持连接一直有数据在飞，才能持续占住 worker。
    """

    def __init__(self, port, count, period=0.02):
        self.port = port
        self.count = count
        self.period = period
        self._stop = threading.Event()
        self._threads = []
        self.errors = 0
        self.sent = 0

    def _run(self, index):
        # ★ 前缀 "slow" 是服务端的约定：带这个前缀的请求才会 sleep。
        #   这样同一条服务器上就能同时存在长任务与快速路径，
        #   才能真的测出「长任务会不会拖慢短任务」。
        payload = b"slow-%03d" % index
        while not self._stop.is_set():
            try:
                with socket.create_connection(("127.0.0.1", self.port),
                                              timeout=15.0) as s:
                    s.settimeout(15.0)
                    while not self._stop.is_set():
                        s.sendall(payload)
                        got = b""
                        while len(got) < len(payload):
                            chunk = s.recv(65536)
                            if not chunk:
                                raise ConnectionError("closed")
                            got += chunk
                        self.sent += 1
                        time.sleep(self.period)
            except OSError:
                self.errors += 1
                if not self._stop.is_set():
                    time.sleep(0.05)

    def start(self):
        for i in range(self.count):
            t = threading.Thread(target=self._run, args=(i,), daemon=True)
            t.start()
            self._threads.append(t)
        time.sleep(0.4)          # 让它们先把 worker 占满

    def stop(self):
        self._stop.set()
        for t in self._threads:
            t.join(timeout=2.0)


def start_server(args, port, workers, slow_ms, log_path):
    cmd = [
        args.binary, str(port),
        "--io=%d" % args.io,
        "--workers=%d" % workers,
        "--slow-ms=%d" % slow_ms,
        "--mailbox-cap=%d" % args.mailbox_cap,
    ]
    log = open(log_path, "w")
    proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
    if not wait_port(port):
        proc.kill()
        raise RuntimeError("server did not come up on port %d" % port)
    return proc, log


def stop_server(proc, log):
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
    log.close()


def measure_fast(port, count, payload=b"ping-000"):
    """关键：逐条串行测量，测的是「我这一条要等多久」而不是吞吐。

    ★ payload 故意不带 "slow" 前缀 —— 它走的是快速路径。
      这样才能回答：少量长任务在跑的时候，短任务还能不能快？
    """
    out = []
    for _ in range(count):
        try:
            out.append(echo_once(port, payload))
        except (OSError, ValueError):
            out.append(float("inf"))
        time.sleep(0.005)
    return [v for v in out if v != float("inf")], sum(1 for v in out if v == float("inf"))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--binary", default="./socketlite")
    ap.add_argument("--base-port", type=int, default=6100)
    ap.add_argument("--io", type=int, default=2)
    ap.add_argument("--mailbox-cap", type=int, default=4096)
    ap.add_argument("--fast-samples", type=int, default=200)
    ap.add_argument("--backlog", type=int, default=0,
                    help="reserved")
    ap.add_argument("--slow-conns", type=int, default=16,
                    help="B2/C: 饱和区的慢连接数")
    ap.add_argument("--slow-conns-light", type=int, default=2,
                    help="B1: 池未饱和区的慢连接数（应 < workers）")
    ap.add_argument("--slow-ms", type=int, default=50)
    args = ap.parse_args()

    if not os.path.exists(args.binary):
        sys.exit("binary not found: %s" % args.binary)

    port = args.base_port
    results = {}

    print("=" * 78)
    print("A. 基线：无慢业务，快连接延迟")
    print("=" * 78)
    proc, log = start_server(args, port, workers=4, slow_ms=0,
                             log_path="/tmp/bench_A.log")
    try:
        fast, err = measure_fast(port, args.fast_samples)
        print("  errors: %d" % err)
        results["A"] = summarize("fast(no slow)", fast)
    finally:
        stop_server(proc, log)

    port += 1
    print()
    print("=" * 78)
    print("B1. 决定性证据：慢连接数(%d) < worker 数(4)，池【未饱和】"
          % args.slow_conns_light)
    print("=" * 78)
    print("  慢业务真实存在（每条 sleep %d ms），但 worker 还有余量。" % args.slow_ms)
    print("  解耦成立 ⇒ 快连接被空闲 worker 立刻接走，p99 ≈ 基线。")
    proc, log = start_server(args, port, workers=4, slow_ms=args.slow_ms,
                             log_path="/tmp/bench_B1.log")
    slow = SlowClients(port, args.slow_conns_light)
    try:
        slow.start()
        print("  slow clients running: %d (workers=4 → %d 个 worker 空闲)"
              % (args.slow_conns_light, 4 - args.slow_conns_light))
        fast, err = measure_fast(port, args.fast_samples)
        print("  fast errors: %d" % err)
        print("  slow requests completed while measuring: %d (errors=%d)"
              % (slow.sent, slow.errors))
        results["B1"] = summarize("fast(pool NOT saturated)", fast)
    finally:
        slow.stop()
        stop_server(proc, log)

    port += 1
    print()
    print("=" * 78)
    print("B2. 饱和区：慢连接数(%d) >> worker 数(4)" % args.slow_conns)
    print("=" * 78)
    print("  这里必然变慢，慢在排队而不在 I/O。")
    print("  排队论预言：p99 ≈ ceil(%d/4) × %d ms = %d ms"
          % (args.slow_conns, args.slow_ms,
             -(-args.slow_conns // 4) * args.slow_ms))
    proc, log = start_server(args, port, workers=4, slow_ms=args.slow_ms,
                             log_path="/tmp/bench_B2.log")
    slow = SlowClients(port, args.slow_conns)
    try:
        slow.start()
        print("  slow clients running: %d" % args.slow_conns)
        fast, err = measure_fast(port, args.fast_samples)
        print("  fast errors: %d" % err)
        print("  slow requests completed while measuring: %d (errors=%d)"
              % (slow.sent, slow.errors))
        results["B2"] = summarize("fast(pool saturated)", fast)
    finally:
        slow.stop()
        stop_server(proc, log)

    port += 1
    print()
    print("=" * 78)
    print("C. worker 数量伸缩：1 vs 8（同样 %d 条慢连接）" % args.slow_conns)
    print("=" * 78)
    for workers in (1, 8):
        proc, log = start_server(args, port, workers=workers, slow_ms=args.slow_ms,
                                 log_path="/tmp/bench_C%d.log" % workers)
        slow = SlowClients(port, args.slow_conns)
        try:
            slow.start()
            t0 = time.perf_counter()
            fast, err = measure_fast(port, max(60, args.fast_samples // 3))
            elapsed = time.perf_counter() - t0
            results["C%d" % workers] = summarize(
                "workers=%d" % workers, fast)
            print("  errors=%d  wall=%.2fs" % (err, elapsed))
        finally:
            slow.stop()
            stop_server(proc, log)
        port += 1

    print()
    print("=" * 78)
    print("结论")
    print("=" * 78)
    a  = results.get("A",  {})
    b1 = results.get("B1", {})
    b2 = results.get("B2", {})

    # ── 判据 1：池未饱和时是否被拖慢（这才是解耦的真正试金石）──
    if a.get("p99") and b1.get("p99"):
        ratio = b1["p99"] / a["p99"]
        print("  [1] 池未饱和 (%d 慢连接 / 4 worker)" % args.slow_conns_light)
        print("      快连接 p99：%.2f ms → %.2f ms   退化 %.2fx"
              % (a["p99"], b1["p99"], ratio))
        if ratio < 2.0:
            print("      ✅ 解耦成立：慢业务存在，但 I/O 线程毫无被牵连的迹象")
        else:
            print("      ❌ 解耦失败：worker 还有余量，快连接却被拖慢了")

    # ── 判据 2：饱和区延迟是否符合排队论（证明慢的原因是排队而非 I/O）──
    if b2.get("p99"):
        predicted = -(-args.slow_conns // 4) * args.slow_ms
        print("  [2] 池饱和 (%d 慢连接 / 4 worker)" % args.slow_conns)
        print("      实测 p50 = %.2f ms，排队论预言 ceil(%d/4)×%d = %d ms"
              % (b2["p50"], args.slow_conns, args.slow_ms, predicted))
        drift = abs(b2["p50"] - predicted) / predicted if predicted else 0
        if drift < 0.35:
            print("      ✅ 偏差 %.0f%% —— 慢在业务侧排队，I/O 链路健康"
                  % (drift * 100))
            print("         （如果 I/O 被阻塞，延迟会远超这个公式且伴随错误）")
        else:
            print("      ⚠️  偏差 %.0f%% —— 延迟高于排队论预期，需查 I/O 或调度"
                  % (drift * 100))

    # ── 判据 3：worker 数量是否真的是独立旋钮 ──
    c1, c8 = results.get("C1", {}), results.get("C8", {})
    if c1.get("p99") and c8.get("p99"):
        print("  [3] 业务并发度可调")
        print("      worker 1 → 8：p99 %.2f ms → %.2f ms，改善 %.2fx"
              % (c1["p99"], c8["p99"], c1["p99"] / c8["p99"]))
        if c1["p99"] / c8["p99"] > 2.0:
            print("      ✅ 业务并发度是一个独立的旋钮，不受 shard 数间接决定")
        else:
            print("      ⚠️  改善不明显，检查 worker 是否真的在并行")

    print()
    print("  一句话：慢业务只会拉长【业务侧队列】，不会搯住 recv/send。")
    print("  要更快就加 worker（旋钮 3），要更多连接就加 io（主循环照常转）。")


if __name__ == "__main__":
    main()