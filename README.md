# Quartz

A small **Redis-compatible in-memory data store written in C11**: no dependencies,
~1,270 lines of C, single-threaded `epoll` event loop. It speaks RESP2, so real Redis
clients work, and it also understands plain-text commands over `nc` / `telnet`.

    make                       # build ./quartz
    ./quartz -p 7379 -f quartz.dump
    printf 'SET hello "big world"\r\nGET hello\r\n' | nc -q1 127.0.0.1 7379

## Commands

| Group    | Commands |
|----------|----------|
| Strings  | `SET key val [EX s \| PX ms] [NX \| XX]` `GET` `MSET` `MGET` `APPEND` `STRLEN` |
| Counters | `INCR` `DECR` `INCRBY` `DECRBY` (64-bit, overflow-checked, TTL preserved) |
| Lists    | `LPUSH` `RPUSH` `LPOP` `RPOP` `LLEN` `LRANGE` (negative indices; empty lists vanish) |
| Keys     | `DEL` `EXISTS` `TYPE` `KEYS pattern` (`* ? [a-z] [^x]`) `DBSIZE` `FLUSHALL` |
| Expiry   | `EXPIRE` `PEXPIRE` `TTL` `PTTL` `PERSIST` |
| Server   | `PING` `ECHO` `INFO` `SAVE` `QUIT` |

Options: `-b address` (default 127.0.0.1) · `-p port` (default 7379, `0` = any free port) ·
`-f dumpfile` (loaded at start; written by `SAVE` and on SIGINT/SIGTERM).

## How it works

- **Event loop** (`server.c`): level-triggered `epoll`, non-blocking sockets, per-connection
  input/output buffers, `EPOLLOUT` armed only while output is pending. A slow reader is
  buffered (capped at 256 MB) and never blocks other clients.
- **Protocol**: incremental RESP parser that survives any fragmentation (tested byte by byte),
  plus an inline parser with `"quoted \"strings\""`. Malformed input gets a
  `-ERR Protocol error` and the connection is closed. Limits: 1024 args, 64 MB per bulk.
- **Hash table** (`dict.c`): chained, power-of-two sizing, FNV-1a, binary-safe keys, doubles
  at load factor 1. `dict_scan` visits one bucket at a time so the expiry sweeper never
  stalls the loop.
- **Expiry**: lazy (checked on access) + active (64 buckets swept every 100 ms).
- **Persistence**: atomic snapshot (write temp file, `fsync`, `rename`). Corrupt or
  truncated dumps make the server refuse to start rather than silently lose data.
  Expired keys are dropped on load.

## Testing

    make test         # 38 end-to-end tests over real TCP sockets
    make test-asan    # same suite against an AddressSanitizer + UBSan build
    make bench        # pipelined throughput

The tests cover binary-safe keys/values, 4 MB values, fragmented and pipelined requests,
protocol-error handling, abrupt disconnects, a stalled reader, 40 concurrent clients,
glob matching, expiry (lazy and active), type errors, and restart persistence.

Typical result on one core (Python client generating the load, so a lower bound):
SET ~830k ops/s, GET ~1.0M ops/s, INCR ~1.0M ops/s.

## Known limits

Single-threaded by design. No hashes/sets/sorted-sets, pub/sub, transactions, or AUTH.
`SAVE` blocks the loop while it writes. The dump format uses host byte order.
