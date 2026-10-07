#!/usr/bin/env python3
"""Pipelined throughput benchmark. The client is Python, so numbers are a floor:
the server is mostly waiting for the benchmark client to produce and parse traffic."""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from test_quartz import Client, Server  # noqa: E402

N = int(os.environ.get("BENCH_N", 200_000))
DEPTH = 1000


def run(c, name, build, reply_len):
    t0 = time.perf_counter()
    for start in range(0, N, DEPTH):
        batch = b"".join(build(i) for i in range(start, min(start + DEPTH, N)))
        c.sock.sendall(batch)
        need = sum(reply_len(i) for i in range(start, min(start + DEPTH, N)))
        while need:
            chunk = c.sock.recv(min(need, 1 << 20))
            if not chunk:
                raise ConnectionError("server closed during benchmark")
            need -= len(chunk)
    dt = time.perf_counter() - t0
    print(f"  {name:<8} {N / dt:>10,.0f} ops/sec   ({dt:.2f}s for {N:,} ops, pipeline depth {DEPTH})")


def main():
    s = Server()
    c = s.client()
    print(f"quartz benchmark: {N:,} operations per test, 1 connection")
    val = b"v" * 32
    run(c, "SET", lambda i: Client.encode("SET", f"key:{i}", val), lambda i: 5)
    run(c, "GET", lambda i: Client.encode("GET", f"key:{i}"), lambda i: len(b"$32\r\n") + 32 + 2)
    run(c, "INCR", lambda i: Client.encode("INCR", f"ctr:{i % 1000}"), lambda i: len(b":\r\n") + len(str(i // 1000 + 1)))
    run(c, "LPUSH", lambda i: Client.encode("LPUSH", "queue", val), lambda i: len(b":\r\n") + len(str(i + 1)))
    print(f"  keys in db: {c.cmd('DBSIZE'):,}")
    c.close()
    s.stop()


if __name__ == "__main__":
    main()
