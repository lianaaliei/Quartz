#!/usr/bin/env python3
"""End-to-end tests: each test talks real RESP over TCP to a real quartz process."""
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.environ.get("QUARTZ_BIN", os.path.join(ROOT, "quartz"))


class RespError(Exception):
    pass


class Client:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=10)
        self.f = self.sock.makefile("rb")

    def close(self):
        self.f.close()
        self.sock.close()

    @staticmethod
    def encode(*args):
        out = [b"*%d\r\n" % len(args)]
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out.append(b"$%d\r\n%s\r\n" % (len(a), a))
        return b"".join(out)

    def send(self, *args):
        self.sock.sendall(self.encode(*args))

    def read(self):
        line = self.f.readline()
        if not line:
            raise ConnectionError("server closed the connection")
        kind, body = line[:1], line[1:-2]
        if kind == b"+":
            return body.decode()
        if kind == b"-":
            return RespError(body.decode())
        if kind == b":":
            return int(body)
        if kind == b"$":
            n = int(body)
            return None if n < 0 else self.f.read(n + 2)[:-2]
        if kind == b"*":
            n = int(body)
            return None if n < 0 else [self.read() for _ in range(n)]
        raise AssertionError(f"bad reply type {line!r}")

    def cmd(self, *args):
        self.send(*args)
        return self.read()


class Server:
    def __init__(self, dumpfile=None):
        argv = [BIN, "-p", "0"] + (["-f", dumpfile] if dumpfile else [])
        self.proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        banner = self.proc.stdout.readline()
        while "listening" not in banner:
            banner = self.proc.stdout.readline()
            if not banner and self.proc.poll() is not None:
                raise RuntimeError("quartz failed to start")
        self.port = int(banner.strip().rsplit(":", 1)[1])

    def client(self):
        return Client(self.port)

    def stop(self):
        self.proc.send_signal(signal.SIGTERM)
        out = self.proc.communicate(timeout=15)[0]
        return self.proc.returncode, out


class QuartzTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = Server()

    @classmethod
    def tearDownClass(cls):
        rc, out = cls.server.stop()
        assert rc == 0, f"server exited with {rc}:\n{out}"

    def setUp(self):
        self.c = self.server.client()
        self.assertEqual(self.c.cmd("FLUSHALL"), "OK")

    def tearDown(self):
        self.c.close()

    # ── basics ──
    def test_ping_echo(self):
        self.assertEqual(self.c.cmd("PING"), "PONG")
        self.assertEqual(self.c.cmd("PING", "hi"), b"hi")
        self.assertEqual(self.c.cmd("ECHO", "x y"), b"x y")
        self.assertEqual(self.c.cmd("ping"), "PONG")  # case-insensitive

    def test_set_get_overwrite_del(self):
        self.assertEqual(self.c.cmd("SET", "k", "v1"), "OK")
        self.assertEqual(self.c.cmd("GET", "k"), b"v1")
        self.c.cmd("SET", "k", "v2")
        self.assertEqual(self.c.cmd("GET", "k"), b"v2")
        self.assertEqual(self.c.cmd("DEL", "k", "missing"), 1)
        self.assertIsNone(self.c.cmd("GET", "k"))

    def test_binary_safe_values_and_keys(self):
        blob = bytes(range(256)) + b"\r\n$5\r\nfake\r\n"
        self.c.cmd("SET", b"k\x00ey", blob)
        self.assertEqual(self.c.cmd("GET", b"k\x00ey"), blob)
        self.assertEqual(self.c.cmd("STRLEN", b"k\x00ey"), len(blob))

    def test_empty_value(self):
        self.c.cmd("SET", "e", "")
        self.assertEqual(self.c.cmd("GET", "e"), b"")
        self.assertEqual(self.c.cmd("EXISTS", "e"), 1)

    def test_nx_xx(self):
        self.assertEqual(self.c.cmd("SET", "k", "1", "NX"), "OK")
        self.assertIsNone(self.c.cmd("SET", "k", "2", "NX"))
        self.assertEqual(self.c.cmd("GET", "k"), b"1")
        self.assertIsNone(self.c.cmd("SET", "other", "x", "XX"))
        self.assertEqual(self.c.cmd("SET", "k", "3", "XX"), "OK")
        self.assertEqual(self.c.cmd("GET", "k"), b"3")

    def test_mset_mget(self):
        self.assertEqual(self.c.cmd("MSET", "a", "1", "b", "2"), "OK")
        self.assertEqual(self.c.cmd("MGET", "a", "nope", "b"), [b"1", None, b"2"])
        self.assertIsInstance(self.c.cmd("MSET", "a", "1", "b"), RespError)

    def test_append_strlen(self):
        self.assertEqual(self.c.cmd("APPEND", "s", "foo"), 3)
        self.assertEqual(self.c.cmd("APPEND", "s", "bar"), 6)
        self.assertEqual(self.c.cmd("GET", "s"), b"foobar")
        self.assertEqual(self.c.cmd("STRLEN", "nokey"), 0)

    # ── counters ──
    def test_incr_family(self):
        self.assertEqual(self.c.cmd("INCR", "n"), 1)
        self.assertEqual(self.c.cmd("INCRBY", "n", 10), 11)
        self.assertEqual(self.c.cmd("DECR", "n"), 10)
        self.assertEqual(self.c.cmd("DECRBY", "n", 15), -5)
        self.assertEqual(self.c.cmd("GET", "n"), b"-5")

    def test_incr_errors(self):
        self.c.cmd("SET", "s", "abc")
        self.assertIsInstance(self.c.cmd("INCR", "s"), RespError)
        self.c.cmd("SET", "big", str(2**63 - 1))
        err = self.c.cmd("INCR", "big")
        self.assertIsInstance(err, RespError)
        self.assertIn("overflow", str(err))
        self.assertIsInstance(self.c.cmd("INCRBY", "n", "1.5"), RespError)
        self.assertIsInstance(self.c.cmd("INCRBY", "n", " 1"), RespError)

    # ── expiry ──
    def test_ttl_and_expire(self):
        self.assertEqual(self.c.cmd("TTL", "none"), -2)
        self.c.cmd("SET", "k", "v")
        self.assertEqual(self.c.cmd("TTL", "k"), -1)
        self.assertEqual(self.c.cmd("EXPIRE", "k", 100), 1)
        self.assertIn(self.c.cmd("TTL", "k"), (99, 100))
        self.assertEqual(self.c.cmd("PERSIST", "k"), 1)
        self.assertEqual(self.c.cmd("TTL", "k"), -1)
        self.assertEqual(self.c.cmd("EXPIRE", "missing", 10), 0)

    def test_keys_really_expire(self):
        self.c.cmd("SET", "short", "v", "PX", 150)
        self.c.cmd("SET", "long", "v", "EX", 100)
        self.assertEqual(self.c.cmd("GET", "short"), b"v")
        time.sleep(0.35)
        self.assertIsNone(self.c.cmd("GET", "short"))
        self.assertEqual(self.c.cmd("GET", "long"), b"v")

    def test_active_expiry_reclaims_untouched_keys(self):
        for i in range(50):
            self.c.cmd("SET", f"tmp{i}", "x", "PX", 100)
        time.sleep(0.8)  # nobody reads them: the background sweep must remove them
        self.assertEqual(self.c.cmd("DBSIZE"), 0)

    def test_expire_non_positive_deletes(self):
        self.c.cmd("SET", "k", "v")
        self.assertEqual(self.c.cmd("EXPIRE", "k", -5), 1)
        self.assertEqual(self.c.cmd("EXISTS", "k"), 0)

    def test_incr_keeps_ttl(self):
        self.c.cmd("SET", "n", "1", "EX", 100)
        self.c.cmd("INCR", "n")
        self.assertGreater(self.c.cmd("TTL", "n"), 0)

    def test_set_option_errors(self):
        for args in (("EX", "0"), ("EX", "-1"), ("EX", "abc"), ("EX",), ("NX", "XX"), ("BOGUS",), ("EX", "1", "PX", "5")):
            self.assertIsInstance(self.c.cmd("SET", "k", "v", *args), RespError, args)

    # ── keys / types ──
    def test_keys_glob(self):
        for k in ("user:1", "user:2", "post:1", "hello", "hallo", "h3llo"):
            self.c.cmd("SET", k, "x")
        self.assertEqual(sorted(self.c.cmd("KEYS", "user:*")), [b"user:1", b"user:2"])
        self.assertEqual(sorted(self.c.cmd("KEYS", "h?llo")), [b"h3llo", b"hallo", b"hello"])
        self.assertEqual(sorted(self.c.cmd("KEYS", "h[ae]llo")), [b"hallo", b"hello"])
        self.assertEqual(sorted(self.c.cmd("KEYS", "h[^e]llo")), [b"h3llo", b"hallo"])
        self.assertEqual(sorted(self.c.cmd("KEYS", "h[a-e]llo")), [b"hallo", b"hello"])
        self.assertEqual(len(self.c.cmd("KEYS", "*")), 6)
        self.assertEqual(self.c.cmd("KEYS", "nomatch*"), [])

    def test_type_dbsize_flushall(self):
        self.c.cmd("SET", "s", "1")
        self.c.cmd("RPUSH", "l", "1")
        self.assertEqual(self.c.cmd("TYPE", "s"), "string")
        self.assertEqual(self.c.cmd("TYPE", "l"), "list")
        self.assertEqual(self.c.cmd("TYPE", "x"), "none")
        self.assertEqual(self.c.cmd("DBSIZE"), 2)
        self.c.cmd("FLUSHALL")
        self.assertEqual(self.c.cmd("DBSIZE"), 0)

    # ── lists ──
    def test_list_push_pop_order(self):
        self.assertEqual(self.c.cmd("RPUSH", "l", "a", "b", "c"), 3)
        self.assertEqual(self.c.cmd("LPUSH", "l", "z"), 4)
        self.assertEqual(self.c.cmd("LRANGE", "l", 0, -1), [b"z", b"a", b"b", b"c"])
        self.assertEqual(self.c.cmd("LPOP", "l"), b"z")
        self.assertEqual(self.c.cmd("RPOP", "l"), b"c")
        self.assertEqual(self.c.cmd("LLEN", "l"), 2)

    def test_lrange_bounds(self):
        self.c.cmd("RPUSH", "l", 0, 1, 2, 3, 4)
        self.assertEqual(self.c.cmd("LRANGE", "l", 1, 2), [b"1", b"2"])
        self.assertEqual(self.c.cmd("LRANGE", "l", -2, -1), [b"3", b"4"])
        self.assertEqual(self.c.cmd("LRANGE", "l", -100, 100), [b"0", b"1", b"2", b"3", b"4"])
        self.assertEqual(self.c.cmd("LRANGE", "l", 3, 1), [])
        self.assertEqual(self.c.cmd("LRANGE", "l", 10, 20), [])
        self.assertEqual(self.c.cmd("LRANGE", "missing", 0, -1), [])

    def test_empty_list_disappears(self):
        self.c.cmd("RPUSH", "l", "only")
        self.assertEqual(self.c.cmd("LPOP", "l"), b"only")
        self.assertEqual(self.c.cmd("EXISTS", "l"), 0)
        self.assertIsNone(self.c.cmd("LPOP", "l"))

    def test_wrongtype(self):
        self.c.cmd("SET", "s", "x")
        self.c.cmd("RPUSH", "l", "x")
        for args in (("LPUSH", "s", "a"), ("LLEN", "s"), ("LRANGE", "s", 0, 1), ("LPOP", "s"),
                     ("GET", "l"), ("INCR", "l"), ("APPEND", "l", "x"), ("STRLEN", "l")):
            err = self.c.cmd(*args)
            self.assertIsInstance(err, RespError, args)
            self.assertTrue(str(err).startswith("WRONGTYPE"), args)

    # ── protocol ──
    def test_unknown_and_arity_errors(self):
        self.assertIn("unknown command", str(self.c.cmd("NOPE")))
        self.assertIn("wrong number of arguments", str(self.c.cmd("GET")))
        self.assertIn("wrong number of arguments", str(self.c.cmd("GET", "a", "b")))
        self.assertEqual(self.c.cmd("PING"), "PONG")  # connection survives command errors

    def test_pipelining(self):
        n = 5000
        self.c.sock.sendall(b"".join(Client.encode("INCR", "ctr") for _ in range(n)))
        self.assertEqual([self.c.read() for _ in range(n)], list(range(1, n + 1)))

    def test_fragmented_request(self):
        data = Client.encode("SET", "frag", "hello world") + Client.encode("GET", "frag")
        for i in range(len(data)):
            self.c.sock.sendall(data[i:i + 1])
            if i % 7 == 0:
                time.sleep(0.001)
        self.assertEqual(self.c.read(), "OK")
        self.assertEqual(self.c.read(), b"hello world")

    def test_large_value_roundtrip(self):
        blob = os.urandom(4 * 1024 * 1024)
        self.assertEqual(self.c.cmd("SET", "big", blob), "OK")
        self.assertEqual(self.c.cmd("GET", "big"), blob)
        self.assertEqual(self.c.cmd("APPEND", "big", b"tail"), len(blob) + 4)

    def test_inline_protocol(self):
        self.c.sock.sendall(b'SET name "Ada Lovelace"\r\nGET name\r\n\r\nPING\n')
        self.assertEqual(self.c.read(), "OK")
        self.assertEqual(self.c.read(), b"Ada Lovelace")
        self.assertEqual(self.c.read(), "PONG")  # blank line is ignored

    def test_inline_quote_escapes(self):
        self.c.sock.sendall(b'SET k "a\\nb\\"c"\r\n')
        self.assertEqual(self.c.read(), "OK")
        self.assertEqual(self.c.cmd("GET", "k"), b'a\nb"c')

    def test_protocol_errors_close_connection(self):
        for bad in (b"*abc\r\n", b"*1\r\nXYZ\r\n", b"*1\r\n$-5\r\n", b"*1\r\n$3\r\nabcde\r\n", b"*99999\r\n",
                    b"*1\r\n$99999999999\r\n", b'SET k "unterminated\r\n'):
            c = self.server.client()
            c.sock.sendall(bad)
            reply = c.read()
            self.assertIsInstance(reply, RespError, bad)
            self.assertIn("Protocol error", str(reply), bad)
            self.assertEqual(c.f.read(), b"", bad)  # server then hangs up
            c.close()
        self.assertEqual(self.c.cmd("PING"), "PONG")  # other clients are unaffected

    def test_quit(self):
        c = self.server.client()
        self.assertEqual(c.cmd("QUIT"), "OK")
        self.assertEqual(c.f.read(), b"")
        c.close()

    def test_abrupt_disconnect_mid_command(self):
        for _ in range(20):
            c = self.server.client()
            c.sock.sendall(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$100\r\npartial")
            c.close()
        self.assertEqual(self.c.cmd("PING"), "PONG")

    def test_slow_reader_does_not_block_others(self):
        # A client pipelines 20 x 1MB replies and stalls: the server must buffer the
        # output without blocking, keep serving others, and deliver every byte later.
        self.c.cmd("SET", "blob", b"x" * 1_000_000)
        slow = self.server.client()
        slow.sock.sendall(b"".join(Client.encode("GET", "blob") for _ in range(20)))
        time.sleep(0.2)
        self.assertEqual(self.c.cmd("PING"), "PONG")
        self.assertEqual(self.c.cmd("STRLEN", "blob"), 1_000_000)
        want = 20 * len(b"$1000000\r\n" + b"x" * 1_000_000 + b"\r\n")
        got = 0
        while got < want:
            chunk = slow.sock.recv(1 << 20)
            self.assertTrue(chunk, f"server hung up after {got} of {want} bytes")
            got += len(chunk)
        self.assertEqual(got, want)
        slow.close()

    def test_many_concurrent_clients(self):
        errors = []

        def worker(i):
            try:
                c = self.server.client()
                for j in range(200):
                    assert c.cmd("SET", f"w{i}:{j}", f"{i}-{j}") == "OK"
                    assert c.cmd("GET", f"w{i}:{j}") == f"{i}-{j}".encode()
                    c.cmd("INCR", "shared")
                c.close()
            except Exception as e:  # noqa: BLE001
                errors.append(repr(e))

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(40)]
        [t.start() for t in threads]
        [t.join() for t in threads]
        self.assertEqual(errors, [])
        self.assertEqual(self.c.cmd("GET", "shared"), b"8000")
        self.assertEqual(self.c.cmd("DBSIZE"), 40 * 200 + 1)

    def test_hash_table_growth_and_deletes(self):
        n = 20000
        self.c.sock.sendall(b"".join(Client.encode("SET", f"key:{i}", i) for i in range(n)))
        [self.c.read() for _ in range(n)]
        self.assertEqual(self.c.cmd("DBSIZE"), n)
        self.c.sock.sendall(b"".join(Client.encode("DEL", f"key:{i}") for i in range(0, n, 2)))
        self.assertEqual(sum(self.c.read() for _ in range(n // 2)), n // 2)
        self.assertEqual(self.c.cmd("DBSIZE"), n // 2)
        self.assertEqual(self.c.cmd("GET", "key:1"), b"1")
        self.assertIsNone(self.c.cmd("GET", "key:0"))

    def test_info(self):
        info = self.c.cmd("INFO").decode()
        for field in ("quartz_version:", "connected_clients:", "total_commands_processed:", "keys:"):
            self.assertIn(field, info)

    def test_save_without_dumpfile_is_an_error(self):
        self.assertIsInstance(self.c.cmd("SAVE"), RespError)


class PersistenceTest(unittest.TestCase):
    def test_data_survives_restart(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "dump.qz")
            s = Server(path)
            c = s.client()
            c.cmd("SET", "plain", "value")
            c.cmd("SET", b"bin\x00key", bytes(range(256)))
            c.cmd("SET", "ttl", "soon", "EX", 1000)
            c.cmd("SET", "gone", "x", "PX", 100)
            c.cmd("RPUSH", "list", "a", "b", "c")
            self.assertEqual(c.cmd("SAVE"), "OK")
            c.cmd("SET", "after_save", "lost?")  # must still be saved by the shutdown snapshot
            c.close()
            rc, _ = s.stop()
            self.assertEqual(rc, 0)
            time.sleep(0.2)

            s2 = Server(path)
            c = s2.client()
            self.assertEqual(c.cmd("GET", "plain"), b"value")
            self.assertEqual(c.cmd("GET", b"bin\x00key"), bytes(range(256)))
            self.assertEqual(c.cmd("LRANGE", "list", 0, -1), [b"a", b"b", b"c"])
            self.assertEqual(c.cmd("GET", "after_save"), b"lost?")
            self.assertIsNone(c.cmd("GET", "gone"))  # expired while down
            self.assertTrue(0 < c.cmd("TTL", "ttl") <= 1000)
            c.close()
            s2.stop()

    def test_corrupt_dump_refuses_to_start(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "bad.qz")
            with open(path, "wb") as f:
                f.write(b"this is not a quartz dump")
            p = subprocess.run([BIN, "-p", "0", "-f", path], capture_output=True, text=True, timeout=10)
            self.assertNotEqual(p.returncode, 0)
            self.assertIn("corrupt", p.stderr)

    def test_truncated_dump_refuses_to_start(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "dump.qz")
            s = Server(path)
            c = s.client()
            for i in range(100):
                c.cmd("SET", f"k{i}", "v" * 50)
            c.cmd("SAVE")
            c.close()
            s.stop()
            with open(path, "rb") as f:
                data = f.read()
            with open(path, "wb") as f:
                f.write(data[: len(data) // 2])
            p = subprocess.run([BIN, "-p", "0", "-f", path], capture_output=True, text=True, timeout=10)
            self.assertNotEqual(p.returncode, 0)


if __name__ == "__main__":
    if not os.path.exists(BIN):
        sys.exit(f"{BIN} not found - run `make` first")
    unittest.main(verbosity=1)
