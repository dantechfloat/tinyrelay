#!/usr/bin/env python3
"""Functional tests for tinyrelay.

Usage: tests/test_relay.py [path/to/tinyrelay] [path/to/tcpbench]
Runs every test in splice mode and in --no-splice mode. IPv6 tests are
skipped when the host cannot bind ::1.
"""
import errno
import hashlib
import os
import queue
import socket
import struct
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RELAY = sys.argv[1] if len(sys.argv) > 1 else os.path.join(ROOT, "build", "tinyrelay")
BENCH = sys.argv[2] if len(sys.argv) > 2 else os.path.join(ROOT, "build", "tcpbench")

def port():
    """A currently free TCP port (bound by nobody on v4 or v6 wildcard)."""
    while True:
        with socket.socket(socket.AF_INET) as s:
            s.bind(("0.0.0.0", 0))
            p = s.getsockname()[1]
        try:
            with socket.socket(socket.AF_INET6) as s6:
                s6.bind(("::", p))
        except OSError as e:
            if e.errno == 98:  # EADDRINUSE
                continue
        return p


def ipv6_ok():
    try:
        s = socket.socket(socket.AF_INET6)
        s.bind(("::1", 0))
        s.close()
        return True
    except OSError:
        return False


HAVE_V6 = ipv6_ok()


class Server:
    """Threaded TCP server running handler(conn) per connection."""

    def __init__(self, handler, host="127.0.0.1", family=socket.AF_INET, bind_port=0):
        self.sock = socket.socket(family, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if family == socket.AF_INET6:
            self.sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
        self.sock.bind((host, bind_port))
        self.sock.listen(1024)
        self.port = self.sock.getsockname()[1]
        self.handler = handler
        threading.Thread(target=self._loop, daemon=True).start()

    def _loop(self):
        while True:
            try:
                c, _ = self.sock.accept()
            except OSError:
                return
            threading.Thread(target=self._run, args=(c,), daemon=True).start()

    def _run(self, c):
        try:
            self.handler(c)
        except OSError:
            pass
        finally:
            c.close()

    def close(self):
        self.sock.close()


def echo_handler(c):
    while True:
        d = c.recv(1 << 16)
        if not d:
            return
        c.sendall(d)


class Relay:
    def __init__(self, rules, extra=()):
        args = [RELAY]
        for frm, to in rules:
            args += ["-f", frm, "-t", to]
        args += ["-n", "2", *extra, *MODE_ARGS]
        self.proc = subprocess.Popen(args, stderr=subprocess.PIPE, text=True)
        self.ports = []
        self.banner = []
        # Wait for the startup banner (printed after listeners are bound).
        while True:
            line = self.proc.stderr.readline()
            if not line:
                last = self.banner[-1] if self.banner else ""
                raise RuntimeError("relay exited: rc=%s: %s" % (self.proc.wait(), last))
            self.banner.append(line.strip())
            if "workers," in line:
                break
        self.log = []  # stderr after the banner (-v error lines, -vv stats)
        threading.Thread(target=self._read_log, daemon=True).start()

    def _read_log(self):
        for line in self.proc.stderr:
            self.log.append(line.strip())

    def fd_count(self):
        return len(os.listdir("/proc/%d/fd" % self.proc.pid))

    def socket_count(self):
        """Open sockets (listeners included); unlike fd_count, ignores pooled pipes."""
        d = "/proc/%d/fd" % self.proc.pid
        n = 0
        for f in os.listdir(d):
            try:
                n += os.readlink(os.path.join(d, f)).startswith("socket:")
            except OSError:
                pass
        return n

    def close(self):
        self.proc.terminate()
        rc = self.proc.wait(5)
        assert rc == 0, "relay exit code %d" % rc

    def __enter__(self):
        return self

    def __exit__(self, *a):
        self.close()


def connect(host, p, timeout=5):
    s = socket.create_connection((host, p), timeout=timeout)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    return s


def recv_all(s):
    out = bytearray()
    while True:
        d = s.recv(1 << 16)
        if not d:
            return bytes(out)
        out += d


# ---------------------------------------------------------------- tests


def test_bulk_integrity():
    srv = Server(echo_handler)
    lp = port()
    with Relay([(":%d" % lp, "127.0.0.1:%d" % srv.port)]):
        payload = os.urandom(64 << 20)
        s = connect("127.0.0.1", lp)
        got = []

        def reader():
            got.append(recv_all(s))

        t = threading.Thread(target=reader)
        t.start()
        s.sendall(payload)
        s.shutdown(socket.SHUT_WR)
        t.join(60)
        s.close()
        assert hashlib.sha256(got[0]).digest() == hashlib.sha256(payload).digest(), \
            "echo mismatch: sent %d got %d" % (len(payload), len(got[0]))
    srv.close()


def test_half_close_client_first():
    # Server reads to EOF, then answers: needs SHUT_WR forwarded upstream
    # while the downstream direction stays open.
    def h(c):
        n = len(recv_all(c))
        c.sendall(b"got %d" % n)

    srv = Server(h)
    lp = port()
    with Relay([(":%d" % lp, "127.0.0.1:%d" % srv.port)]):
        s = connect("127.0.0.1", lp)
        s.sendall(b"x" * 100000)
        s.shutdown(socket.SHUT_WR)
        assert recv_all(s) == b"got 100000"
        s.close()
    srv.close()


def test_half_close_server_first():
    received = queue.Queue()

    def h(c):
        c.sendall(b"banner")
        c.shutdown(socket.SHUT_WR)
        try:
            received.put(len(recv_all(c)))
        except OSError as e:
            received.put(e)

    srv = Server(h)
    lp = port()
    with Relay([(":%d" % lp, "127.0.0.1:%d" % srv.port)]):
        s = connect("127.0.0.1", lp)
        assert recv_all(s) == b"banner"  # EOF arrives, but we can still send
        s.sendall(b"y" * 5000)
        s.shutdown(socket.SHUT_WR)
        # Wait inside the relay's lifetime: upstream must see all of it.
        got = received.get(timeout=5)
        assert got == 5000, got
        s.close()
    srv.close()


def test_upstream_refused():
    dead = port()
    lp = port()
    with Relay([(":%d" % lp, "127.0.0.1:%d" % dead)]):
        s = connect("127.0.0.1", lp)
        t0 = time.time()
        assert s.recv(10) == b""
        assert time.time() - t0 < 1.0
        s.close()


def test_upstream_reset_propagates():
    def h(c):
        c.recv(10)
        c.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))

    srv = Server(h)
    lp = port()
    with Relay([(":%d" % lp, "127.0.0.1:%d" % srv.port)]):
        s = connect("127.0.0.1", lp)
        s.sendall(b"hi")
        try:
            data = s.recv(10)
            assert data == b"", data
            # Relay may have seen the RST after reading EOF; either is fine
        except ConnectionResetError:
            pass
        s.close()
    srv.close()


def find_blackhole():
    """An address whose SYNs go unanswered (some networks intercept TEST-NET)."""
    for host in ("10.255.255.1", "192.0.2.1", "198.51.100.1"):
        s = socket.socket()
        s.settimeout(0.5)
        try:
            s.connect((host, 9))
        except socket.timeout:
            return host
        except OSError:
            pass
        finally:
            s.close()
    return None


def test_connect_timeout():
    host = find_blackhole()
    if not host:
        return "skipped (no blackhole address on this network)"
    lp = port()
    with Relay([(":%d" % lp, "%s:9" % host)], ["--connect-timeout", "1"]):
        s = connect("127.0.0.1", lp)
        t0 = time.time()
        assert s.recv(10) == b""
        dt = time.time() - t0
        assert 0.7 < dt < 2.5, dt
        s.close()


def test_idle_timeout():
    srv = Server(echo_handler)
    lp = port()
    with Relay([(":%d" % lp, "127.0.0.1:%d" % srv.port)], ["--idle-timeout", "1"]):
        idle = connect("127.0.0.1", lp)
        busy = connect("127.0.0.1", lp)
        t0 = time.time()
        while time.time() - t0 < 3:
            busy.sendall(b"ping")
            assert busy.recv(4) == b"ping"
            time.sleep(0.3)
        idle.settimeout(1)
        assert idle.recv(10) == b"", "idle session should be closed"
        busy.sendall(b"live")
        assert busy.recv(4) == b"live"
        idle.close()
        busy.close()
    srv.close()


def flood_handler(c):
    """Streams to the peer forever and discards whatever it sends."""
    def drain():
        try:
            while c.recv(1 << 16):
                pass
        except OSError:
            pass
    threading.Thread(target=drain, daemon=True).start()
    buf = b"z" * (1 << 16)
    while True:
        c.sendall(buf)


def test_stall_timeout_resets_stuck_direction():
    # The client never reads but keeps sending, so the session is never idle;
    # only the stalled downstream direction may end it.
    srv = Server(flood_handler)
    lp = port()
    with Relay([("127.0.0.1:%d" % lp, "127.0.0.1:%d" % srv.port)],
               ["--idle-timeout", "60", "--stall-timeout", "1"]):
        c = connect("127.0.0.1", lp)
        t0 = time.time()
        try:
            while time.time() - t0 < 8:
                c.sendall(b"ping")
                time.sleep(0.1)
            raise AssertionError("stalled session was not reset")
        except (ConnectionResetError, BrokenPipeError):
            pass
        assert time.time() - t0 >= 0.9, "reset before the stall timeout"
        c.close()
    srv.close()


def test_stall_timeout_defaults_to_idle_timeout():
    # Without --stall-timeout both deadlines are equal and expire in the same
    # sweep; the stuck direction must still be handled as a stall (RST).
    srv = Server(flood_handler)
    lp = port()
    with Relay([("127.0.0.1:%d" % lp, "127.0.0.1:%d" % srv.port)], ["--idle-timeout", "1", "-v"]) as r:
        c = connect("127.0.0.1", lp)
        time.sleep(3)  # neither read nor write
        err = c.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
        assert err == errno.ECONNRESET, "expected a reset, SO_ERROR=%d" % err
        assert any("no progress" in l for l in r.log), r.log
        c.close()
    srv.close()


def test_stall_timeout_spares_slow_reader():
    srv = Server(flood_handler)
    lp = port()
    with Relay([("127.0.0.1:%d" % lp, "127.0.0.1:%d" % srv.port)],
               ["--idle-timeout", "60", "--stall-timeout", "1"]):
        c = connect("127.0.0.1", lp)
        t0 = time.time()
        while time.time() - t0 < 3:
            got = 0
            while got < (1 << 20):
                got += len(c.recv(1 << 20))
            time.sleep(0.3)
        c.sendall(b"ping")
        assert c.recv(1), "slow reader should stay connected"
        c.close()
    srv.close()


def test_stall_timeout_spares_small_reads():
    # 1 KiB every 50 ms through an 8 KiB receive buffer: the client's window
    # reopens (ACKs drain the relay's send queue) about twice a second, but
    # the relay is not woken for EPOLLOUT for several seconds at a time.
    srv = Server(flood_handler)
    lp = port()
    with Relay([("127.0.0.1:%d" % lp, "127.0.0.1:%d" % srv.port)],
               ["--idle-timeout", "0", "--stall-timeout", "2", "-v"]) as r:
        c = socket.socket()
        c.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
        c.connect(("127.0.0.1", lp))
        t0 = time.time()
        while time.time() - t0 < 5:
            # Buffered bytes stay readable after a reset; check for the RST.
            assert c.recv(1024) and not c.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR), \
                "relay reset the session: %s" % r.log
            time.sleep(0.05)
        assert not any("no progress" in l for l in r.log), r.log
        c.close()
    srv.close()


def test_stall_timeout_spares_finite_burst():
    # One burst larger than the relay's send queue, then silence, read slowly
    # through a small window. Nothing wakes the worker but its own timers;
    # the queue shrinks between stall checks, so the session must survive.
    size = 185 << 10
    payload = os.urandom(size)
    done = threading.Event()

    def h(c):
        c.sendall(payload)
        done.wait(30)

    srv = Server(h)
    lp = port()
    with Relay([("127.0.0.1:%d" % lp, "127.0.0.1:%d" % srv.port)],
               ["-n", "1", "--idle-timeout", "0", "--stall-timeout", "1", "-v"]) as r:
        c = socket.socket()
        c.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8192)
        c.settimeout(5)
        c.connect(("127.0.0.1", lp))
        got = bytearray()
        try:
            while len(got) < size:
                d = c.recv(2048)
                assert d, "EOF after %d bytes" % len(got)
                got += d
                time.sleep(0.05)
        except ConnectionResetError:
            raise AssertionError("reset after %d bytes: %s" % (len(got), r.log))
        assert bytes(got) == payload
        assert not any("no progress" in l for l in r.log), r.log
        done.set()
        c.close()
    srv.close()


def test_user_timeout_closes_half_closed_session():
    # The client half-closes and stops reading. Its relay socket times out
    # with nothing left for the relay to send or read on that side, so only
    # the error event itself can end the session.
    sent = threading.Event()
    done = threading.Event()

    def handler(c):
        while c.recv(1 << 16):
            pass
        c.sendall(b"y" * (64 << 10))
        sent.set()
        done.wait(10)  # keep the upstream side open

    srv = Server(handler)
    lp = port()
    with Relay([("127.0.0.1:%d" % lp, "127.0.0.1:%d" % srv.port)],
               ["--idle-timeout", "0", "--user-timeout", "1"]) as r:
        base = r.socket_count()
        c = socket.socket()
        c.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        c.connect(("127.0.0.1", lp))
        c.shutdown(socket.SHUT_WR)
        assert sent.wait(5)
        assert r.socket_count() == base + 2
        deadline = time.time() + 6
        while r.socket_count() > base and time.time() < deadline:
            time.sleep(0.1)
        assert r.socket_count() == base, "relay kept the session after the client timed out"
        done.set()
        c.close()
    srv.close()


def relay_send_queue(lp, client_port):
    """tx_queue of the relay's socket towards client_port, from /proc/net/tcp."""
    for line in open("/proc/net/tcp").read().splitlines()[1:]:
        f = line.split()
        if int(f[1].split(":")[1], 16) == lp and int(f[2].split(":")[1], 16) == client_port:
            return int(f[4].split(":")[0], 16)
    raise AssertionError("relay socket not found")


def test_notsent_lowat_bounds_queued_bytes():
    srv = Server(flood_handler)
    lp = port()
    sizes = {}
    for lowat in ("0", "64k"):
        with Relay([("127.0.0.1:%d" % lp, "127.0.0.1:%d" % srv.port)], ["--notsent-lowat", lowat]):
            c = connect("127.0.0.1", lp)
            time.sleep(1)  # never read: the relay queues until pushed back
            sizes[lowat] = relay_send_queue(lp, c.getsockname()[1])
            c.close()
    srv.close()
    assert sizes["64k"] < 512 * 1024, sizes
    assert sizes["64k"] < sizes["0"], sizes


def test_multiple_rules():
    a = Server(lambda c: c.sendall(b"A"))
    b = Server(lambda c: c.sendall(b"B"))
    pa, pb = port(), port()
    with Relay([(":%d" % pa, "127.0.0.1:%d" % a.port), ("127.0.0.1:%d" % pb, "localhost:%d" % b.port)]):
        for p, want in ((pa, b"A"), (pb, b"B")):
            s = connect("127.0.0.1", p)
            assert recv_all(s) == want
            s.close()
    a.close()
    b.close()


def test_duplicate_listen_rejected():
    lp = port()
    r = subprocess.run([RELAY, "-f", "127.0.0.1:%d" % lp, "-t", "127.0.0.1:1",
                        "-f", "127.0.0.1:%d" % lp, "-t", "127.0.0.1:2"],
                       capture_output=True, text=True, timeout=5)
    assert r.returncode != 0 and "more than one rule" in r.stderr


def test_dual_stack_overlapping_ipv4_wildcard_rejected():
    lp = port()
    for a, b in ((":%d", "0.0.0.0:%d"), ("0.0.0.0:%d", ":%d")):
        r = subprocess.run([RELAY, "-f", a % lp, "-t", "127.0.0.1:1", "-f", b % lp, "-t", "127.0.0.1:2"],
                           capture_output=True, text=True, timeout=5)
        assert r.returncode != 0 and "more than one rule" in r.stderr, r.stderr


def test_wildcard_scope_is_not_a_distinct_listener():
    # The kernel ignores a scope ID on [::], so both rules would share it.
    lp = port()
    for a, b in (("[::]:%d", "[::%%1]:%d"), ("[::%%1]:%d", "[::]:%d")):
        r = subprocess.run([RELAY, "-f", a % lp, "-t", "127.0.0.1:1", "-f", b % lp, "-t", "127.0.0.1:2"],
                           capture_output=True, text=True, timeout=5)
        assert r.returncode != 0 and "more than one rule" in r.stderr, (a, b, r.stderr)


def test_ipv6_only_skips_v4_mapped_target():
    lp = port()
    r = subprocess.run([RELAY, "-6", "-f", "[::]:%d" % lp, "-t", "[::ffff:127.0.0.1]:80"],
                       capture_output=True, text=True, timeout=5)
    assert r.returncode != 0 and "no usable address" in r.stderr, r.stderr
    # Without -6 a mapped target is an ordinary IPv6 address.
    with Relay([("127.0.0.1:%d" % lp, "[::ffff:127.0.0.1]:80")]) as relay:
        assert any("[::ffff:127.0.0.1]:80" in l for l in relay.banner), relay.banner


def test_prefer_family_keeps_target_order():
    lp = port()
    with Relay([(":%d" % lp, "[::1]:1001,127.0.0.1:1002")], ["--prefer-ipv4"]) as r:
        line = next(l for l in r.banner if "->" in l)
        assert line.endswith("[[::1]:1001, 127.0.0.1:1002]"), line


def rejected(*args):
    r = subprocess.run([RELAY, *args], capture_output=True, text=True, timeout=5)
    return r.returncode == 2 and "tinyrelay:" in r.stderr


def test_out_of_range_options_rejected():
    rule = ["-f", "127.0.0.1:%d" % port(), "-t", "127.0.0.1:1"]
    for opt in (["--no-splice", "--buffer-size", "4g"], ["--pipe-size", "2g"],
                ["--idle-timeout", "3000000000"], ["--sndbuf", "4g"], ["--keepalive", "40000"],
                ["--threads", "+2"], ["--connect-timeout", " 5"], ["--rcvbuf", "99999999999999g"],
                ["--stall-timeout", "3000000000"], ["--user-timeout", "2200000"],
                ["--notsent-lowat", "2g"], ["--user-timeout", "-1"]):
        assert rejected(*rule, *opt), opt


def test_bad_ports_rejected():
    lp = port()
    for frm, to in ((":0", "127.0.0.1:80"), ("[]:%d" % lp, "127.0.0.1:80"), (":%d" % lp, "[]:80"), (":%d" % lp, "127.0.0.1:0"), (":+%d" % lp, "127.0.0.1:80"),
                    (":%d" % lp, "127.0.0.1: 80"), (":%d" % lp, "127.0.0.1:65536")):
        assert rejected("-f", frm, "-t", to), (frm, to)


def test_v4_and_v6_wildcards_coexist():
    a = Server(lambda c: c.sendall(b"4"))
    lp = port()
    with Relay([("0.0.0.0:%d" % lp, "127.0.0.1:%d" % a.port), ("[::]:%d" % lp, "127.0.0.1:%d" % a.port)]):
        s = connect("127.0.0.1", lp)
        assert recv_all(s) == b"4"
        s.close()
    a.close()


def test_dual_stack_listener_accepts_ipv4():
    a = Server(lambda c: c.sendall(b"ok"))
    lp = port()
    with Relay([(":%d" % lp, "127.0.0.1:%d" % a.port)]):
        s = connect("127.0.0.1", lp)
        assert recv_all(s) == b"ok"
        s.close()
    a.close()


def test_ipv6_matrix():
    if not HAVE_V6:
        return "skipped (no IPv6 loopback)"
    s4 = Server(lambda c: c.sendall(b"v4"))
    s6 = Server(lambda c: c.sendall(b"v6"), host="::1", family=socket.AF_INET6)
    p_dual, p_v6, p_v6b = port(), port(), port()
    rules = [(":%d" % p_dual, "[::1]:%d" % s6.port),        # v4/v6 -> v6
             ("[::1]:%d" % p_v6, "127.0.0.1:%d" % s4.port),  # v6 -> v4
             ("[::1]:%d" % p_v6b, "[::1]:%d" % s6.port)]     # v6 -> v6
    with Relay(rules):
        for host, p, want in (("127.0.0.1", p_dual, b"v6"), ("::1", p_dual, b"v6"),
                              ("::1", p_v6, b"v4"), ("::1", p_v6b, b"v6")):
            s = connect(host, p)
            assert recv_all(s) == want, (host, p)
            s.close()
    s4.close()
    s6.close()


def test_ipv6_fallback_to_ipv4():
    # "localhost" may resolve to ::1 and 127.0.0.1; with only a v4 upstream
    # the relay must fall through to the address that works.
    srv = Server(lambda c: c.sendall(b"fb"))
    lp = port()
    with Relay([(":%d" % lp, "localhost:%d" % srv.port)], ["--prefer-ipv6"]):
        for _ in range(3):
            s = connect("127.0.0.1", lp)
            assert recv_all(s) == b"fb"
            s.close()
    srv.close()


def test_failover_to_next_target():
    srv = Server(lambda c: c.sendall(b"second"))
    dead, lp = port(), port()
    with Relay([(":%d" % lp, "127.0.0.1:%d,127.0.0.1:%d" % (dead, srv.port))]):
        for _ in range(3):  # later connections go straight to the good one
            s = connect("127.0.0.1", lp)
            assert recv_all(s) == b"second"
            s.close()
    srv.close()


def test_failback_to_first_target():
    backup = Server(lambda c: c.sendall(b"backup"))
    first, lp = port(), port()
    with Relay([(":%d" % lp, "127.0.0.1:%d,127.0.0.1:%d" % (first, backup.port))]):
        for _ in range(4):
            s = connect("127.0.0.1", lp)
            assert recv_all(s) == b"backup"
            s.close()
        primary = Server(lambda c: c.sendall(b"primary"), bind_port=first)
        time.sleep(10.5)  # past the failback interval
        for _ in range(4):
            s = connect("127.0.0.1", lp)
            assert recv_all(s) == b"primary"
            s.close()
        primary.close()
    backup.close()


def test_failback_probe_runs_alone():
    # The probe towards a primary that drops SYNs must neither hold up other
    # clients while it waits nor leave the next one to probe straight away.
    if MODE_ARGS:
        return "skipped (failover does not depend on the transfer mode)"
    host = find_blackhole()
    if not host:
        return "skipped (no blackhole address on this network)"
    backup = Server(lambda c: c.sendall(b"backup"))
    lp = port()

    def fetch():
        t0 = time.time()
        s = connect("127.0.0.1", lp, timeout=10)
        d = recv_all(s)
        s.close()
        return d, time.time() - t0

    with Relay([(":%d" % lp, "%s:9,127.0.0.1:%d" % (host, backup.port))],
               ["-n", "1", "--connect-timeout", "1"]):
        assert fetch()[0] == b"backup"  # learns the backup preference
        time.sleep(10.2)
        probe = []
        t = threading.Thread(target=lambda: probe.append(fetch()))
        t0 = time.time()
        t.start()
        time.sleep(0.3)
        d, dt = fetch()  # while the probe waits on the primary
        assert d == b"backup" and dt < 0.5, ("during probe", d, dt)
        t.join(5)
        assert probe and probe[0][0] == b"backup" and probe[0][1] > 0.7, probe
        # The interval restarts when the probe gives up, not when it started.
        time.sleep(max(0.0, t0 + 10.5 - time.time()))
        d, dt = fetch()
        assert d == b"backup" and dt < 0.5, ("after probe", d, dt)
    backup.close()


def test_many_connections_no_leak():
    eport = port()
    echo = subprocess.Popen([BENCH, "server", "127.0.0.1:%d" % eport, "--echo"])
    time.sleep(0.2)
    lp = port()
    try:
        with Relay([(":%d" % lp, "127.0.0.1:%d" % eport)]) as r:
            base = r.fd_count()
            out = subprocess.run([BENCH, "hold", "127.0.0.1:%d" % lp, "-c", "5000"],
                                 capture_output=True, text=True, timeout=60)
            assert out.returncode == 0, out.stdout + out.stderr
            deadline = time.time() + 5
            while r.fd_count() > base + 8 and time.time() < deadline:
                time.sleep(0.1)
            # Pools may keep a few idle pipes around; sessions must be gone.
            assert r.fd_count() <= base + 8, (base, r.fd_count())
    finally:
        echo.kill()
        echo.wait()


def test_max_conns():
    srv = Server(echo_handler)
    lp = port()
    with Relay([(":%d" % lp, "127.0.0.1:%d" % srv.port)], ["--max-conns", "2"]):
        a, b = connect("127.0.0.1", lp), connect("127.0.0.1", lp)
        for s in (a, b):
            s.sendall(b"k")
            assert s.recv(1) == b"k"
        c = connect("127.0.0.1", lp)
        c.settimeout(2)
        try:
            assert c.recv(1) == b""
        except ConnectionResetError:
            pass
        for s in (a, b, c):
            s.close()
    srv.close()


TESTS = [v for k, v in sorted(globals().items()) if k.startswith("test_")]


def main():
    global MODE_ARGS
    failed = 0
    for mode in ([], ["--no-splice"]):
        MODE_ARGS = mode
        label = "copy" if mode else "splice"
        for t in TESTS:
            t0 = time.time()
            try:
                note = t()
                print("PASS [%s] %s (%.2fs)%s" % (label, t.__name__, time.time() - t0,
                                                 " " + note if note else ""))
            except Exception as e:  # noqa: BLE001
                failed += 1
                print("FAIL [%s] %s: %r" % (label, t.__name__, e))
    print("%d failed" % failed if failed else "all passed")
    return 1 if failed else 0


MODE_ARGS = []
if __name__ == "__main__":
    sys.exit(main())
