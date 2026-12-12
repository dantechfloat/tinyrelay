# tinyrelay

A small, fast TCP relay for Linux. Every connection accepted on a listen
address is piped to an upstream address. That is the same job as
`brook relay --from :9999 --to host:9999`, but tinyrelay is an independent
design written in C++20 with no dependencies beyond the kernel.

```
tinyrelay -f :9999 -t 1.2.3.4:9999
tinyrelay -f :443 -t [2001:db8::10]:443 -f 127.0.0.1:5432 -t db1:5432,db2:5432
```

## Build

```
cmake -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

The build produces `build/tinyrelay` and `build/tcpbench` (the benchmark tool).
CMake options:
- `-DTINYRELAY_NATIVE=ON` adds `-march=native`.
- `-DTINYRELAY_SANITIZE=ON` builds with ASan and UBSan.

## Usage

| Option | Meaning |
|---|---|
| `-f, --from ADDR` | Listen address. Each `-f` starts a new rule. |
| `-t, --to ADDR[,ADDR...]` | Upstream for that rule. Extra addresses are failover targets, tried in order. |
| `-n, --threads N` | Number of worker threads. Default: one per CPU. |
| `--no-affinity` | Don't pin workers to CPUs. |
| `--pipe-size BYTES` | Splice pipe capacity per direction. Default `256K`. |
| `--no-splice` | Copy through user-space buffers instead of using splice (`--buffer-size`, default `64K`). |
| `--idle-timeout SEC` | Close sessions that are idle this long. Default 300; 0 turns it off. |
| `--stall-timeout SEC` | Reset a session when one direction has data waiting but makes no progress for this long, even if the other direction is busy. Progress is the relay handing bytes to the destination socket or the destination's kernel queue shrinking. Default: the `--idle-timeout` value; 0 turns it off. |
| `--connect-timeout SEC` | Timeout for each upstream address attempt. Default 10. |
| `--keepalive SEC` | Turn on TCP keepalive with this idle time. |
| `--user-timeout SEC` | Set `TCP_USER_TIMEOUT` on both sides: the kernel aborts a socket whose sent data stays unacknowledged this long. Off by default. |
| `--notsent-lowat BYTES` | Set `TCP_NOTSENT_LOWAT` on both sides, capping the bytes queued unsent in each socket. Default `128K`; 0 leaves the kernel default. |
| `--sndbuf / --rcvbuf BYTES` | Fixed socket buffer sizes. The default is kernel autotuning. |
| `--no-nodelay` | Keep Nagle's algorithm on. By default `TCP_NODELAY` is set on both sides. |
| `--fastopen` | Accept TCP Fast Open on listeners. Upstream connects never use it, so a dead upstream is detected while connecting. |
| `--max-conns N` | Cap on concurrent sessions. |
| `-4` / `-6` | Use IPv4 only / IPv6 only. With `-6`, v4-mapped addresses (`::ffff:a.b.c.d`) are skipped, since they travel as IPv4. |
| `--prefer-ipv4` / `--prefer-ipv6` | Which family to try first when a hostname resolves to both. Applies within each target; failover targets keep their order. |
| `--resolve-interval SEC` | Re-resolve upstream hostnames periodically. |
| `-v` / `-vv` | `-v` logs errors. `-vv` also prints stats every 10 s. |

Byte sizes accept a `k`, `m` or `g` suffix and are capped at `1g`.
`--keepalive` is capped at 32767 s (the kernel limit), `--user-timeout` at
2147483 s, and `--threads` at 4096.
Values must be plain decimal digits; anything out of range is rejected at
startup rather than truncated.

### Addresses and IPv6

| Form | Meaning |
|---|---|
| `:PORT` | All interfaces. Uses one dual-stack `[::]` socket, so IPv4 clients arrive as v4-mapped. Falls back to `0.0.0.0` when the host has no IPv6. |
| `[::]:PORT` | IPv6 only, so a separate `0.0.0.0:PORT` rule can coexist with it. |
| `[2001:db8::1]:80`, `[fe80::1%eth0]:80` | IPv6 literals. A scope ID is kept only on link-local and multicast addresses; the kernel ignores it elsewhere. `[]:PORT` is rejected. |
| `host:PORT` | Resolved with `AF_UNSPEC`. Every address returned is used. |

Ports must be 1–65535. Two rules can't listen on the same address. Because a
dual-stack `:PORT` listener also receives IPv4, it conflicts with a
`0.0.0.0:PORT` rule; use `[::]:PORT` and `0.0.0.0:PORT` to split the families
between rules. A specific address such as `127.0.0.1:PORT` can sit next to a
wildcard rule; the kernel always prefers the more specific listener.

### Failover

Any mix of families works: v4→v6, v6→v4, and so on. A rule's upstream
addresses are the `-t` targets in order, each expanded to the addresses it
resolves to. They are tried in that order until one connects, each attempt
bounded by `--connect-timeout`. Upstream connects are plain TCP handshakes, so
a refused or unreachable address is detected before any client data is sent.

Each worker remembers the address that worked last, so later connections skip
a dead address or family. That memory lasts 10 s. After it, one connection
starts from the first address again; if the primary is back, the rule fails
back to it, otherwise the probe falls through to the next address. Only one
probe runs per rule and worker at a time; connections arriving meanwhile go
straight to the remembered address, and the 10 s restart when the probe
finishes. A primary that drops packets therefore costs one probe connection a
`--connect-timeout` wait, then 10 s of direct connections, and so on, per
worker.

## Design

**Shared-nothing workers.** Each worker thread is pinned to a CPU and owns:
- an epoll instance,
- its own `SO_REUSEPORT` listener for every rule,
- its own session slab, pipe pool and timer lists.

The kernel spreads incoming SYNs across the listeners. Nothing is locked or
handed off between threads, and the data path never touches an atomic RMW.

**Zero-copy data path.** Each direction moves bytes socket → pipe → socket with
`splice(2)`, so payload never enters user space. A direction *borrows* a pipe
from the per-worker pool only while it has bytes in flight, and returns it
once drained. Idle connections therefore hold no pipes. This keeps fd usage
and `fs.pipe-user-pages-*` accounting proportional to active transfers, not
open connections. `--no-splice` swaps in the same state machine with
`recv`/`send` and pooled buffers.

**Edge-triggered state machine.** Each socket is registered once
(`EPOLLIN|EPOLLOUT|EPOLLRDHUP|EPOLLET`). Its readiness is cached in the
endpoint until a syscall returns `EAGAIN`, so there are no `epoll_ctl(MOD)`
calls on the hot path.

Backpressure falls out naturally: when the pipe is full the relay stops
reading, and the sender's TCP window closes. `TCP_NOTSENT_LOWAT` keeps that
chain short: without it, a socket towards a slow or briefly stalled peer
accepts unsent data up to its autotuned send buffer (`tcp_wmem` max, often
4 MiB or more). That data then has to drain at the slow link's rate before
anything newer gets through.

Two details keep it correct:
- With bytes still queued, `EAGAIN` from splice-in can mean the pipe has no
  free slots rather than an empty socket. That case is retried after a drain
  instead of being treated as "not readable".
- Each pump has a 1 MiB budget per direction. When a session uses its budget,
  it is queued and resumed after the rest of the epoll batch. One hot
  connection can't starve its neighbours.

**Correct TCP semantics.**
- Half-close: EOF on one side becomes `shutdown(SHUT_WR)` on the other, after
  the pipe drains. The opposite direction keeps flowing.
- Resets: an RST or socket error on either side closes the other side with
  `SO_LINGER{1,0}`, so the reset propagates. An error event is checked with
  `SO_ERROR` right away, since a side with nothing left to read or send
  (say, a half-closed client that timed out) would never report it through
  a later `splice`/`recv`/`send`.
- The client socket isn't read until upstream is connected. Early bytes stay
  in the kernel's receive queue.

**Cheap timeouts.** Connect, idle and stall deadlines use three intrusive
lists per worker. Each list has a single fixed timeout, so appending at the
tail keeps it sorted. Touching a session is an O(1) relink, at most once per loop
iteration, and the sweep only looks at list heads. No per-connection timers
or heap.

**Stuck peers.** The idle timer is refreshed by any activity, so a session
whose client keeps sending would never idle out even if nothing reaches the
client any more. Each direction is therefore also in the stall list while it
holds bytes its destination won't accept. Handing some bytes to the
destination socket counts as progress. So does that socket's kernel queue
shrinking (`SIOCOUTQ`), because the relay can go seconds without `EPOLLOUT`
while a slow reader drains it: the kernel only wakes writers once a good
share of the send buffer is free. The sweep checks each such direction four
times per `--stall-timeout`, and one with no progress for the whole timeout
resets the session (counted as `stalled=`). A session with bytes waiting is
left to this check rather than closed by the idle timer, so when both expire
together it is still reset. `--user-timeout` additionally aborts a socket
whose sent data goes unacknowledged. Both also end sessions whose peer
deliberately stops reading for that long (a zero window).

**Memory.** Sessions come from a per-worker slab. Sessions killed during an
epoll batch are freed only after the batch ends, so later events in the same
batch can't touch freed memory.

**Main thread.** The main thread does no I/O. It waits for SIGINT/SIGTERM with
`sigtimedwait`, prints stats, and re-resolves hostnames. A new address list is
published to workers through an `atomic<shared_ptr>`, which is read once per
new connection.

## Benchmarks

Measured on loopback, 4 vCPUs, Linux 7.0, relay with `-n 2`, using
`tcpbench` (`bench/tcpbench.cpp`). Servers and clients share the same 4 CPUs,
so treat these as relative numbers.

| Path | 1 stream | 8 streams | connect+req+resp+close | 64 B ping-pong RTT |
|---|---|---|---|---|
| direct (no relay) | 48.6 Gbit/s | 97.9 Gbit/s | 51.5k conn/s | 34.8 µs |
| tinyrelay (splice) | **67.9 Gbit/s** | 72.5 Gbit/s | 21.2k conn/s | 75.7 µs |
| tinyrelay `--no-splice` | 22.5 Gbit/s | 44.0 Gbit/s | 21.8k conn/s | 74.8 µs |

A single splice stream is *faster* than direct. The relay pipelines the copy
across two cores, while the direct path does the whole copy in the sender's
context. Splicing is 3× faster than copying through user space on a single
stream. A relay adds a second TCP hop, so roughly doubling the RTT and halving
the connection rate on loopback is expected.

To reproduce:

```
build/tcpbench server 127.0.0.1:19101 -n 2 &          # sink
build/tcpbench server 127.0.0.1:19102 --echo -n 2 &   # echo
build/tinyrelay -f 127.0.0.1:18101 -t 127.0.0.1:19101 -f 127.0.0.1:18102 -t 127.0.0.1:19102 -n 2 &
build/tcpbench stream 127.0.0.1:18101 -P 8 -t 5
build/tcpbench crr    127.0.0.1:18102 -P 4 -t 5
build/tcpbench lat    127.0.0.1:18102 -t 5
build/tcpbench hold   127.0.0.1:18102 -c 10000
```

## Tests

```
python3 tests/test_relay.py [build/tinyrelay] [build/tcpbench]
python3 tests/test_relay.py build-asan/tinyrelay build-asan/tcpbench   # ASan + UBSan
```

Every test runs in both splice and copy mode. A full run takes about 30 s,
mostly the timeout and failback tests waiting on real timers. The suite covers:
- 64 MiB echo integrity (sha256),
- half-close in both directions, RST propagation, upstream refused,
- connect timeout (against a probed blackhole address),
- idle timeout, stall timeout (stuck direction reset, also when it defaults
  to the idle timeout; slow and small-read readers kept), `--user-timeout`
  ending a half-closed session,
- `--notsent-lowat` bounding the relay's queued bytes,
- failover targets and failback,
- multiple rules, duplicate-listen rejection (including dual-stack vs `0.0.0.0` overlap),
- option range and port validation, `--prefer-ipv4/6` keeping failover order,
- dual-stack and v4/v6 wildcard coexistence,
- the IPv6 v4↔v6 matrix (skipped when `::1` is unavailable),
- `--max-conns`,
- 5000 concurrent sessions with an fd-leak check.

## Tuning notes

- Unprivileged processes can't grow pipes beyond `fs.pipe-max-size`. Past
  `fs.pipe-user-pages-soft`, new pipes stay at 4 KiB pages × 1. tinyrelay
  detects this and uses whatever capacity it gets. With many concurrently
  *active* sessions, raise `fs.pipe-user-pages-soft` or run with
  `CAP_SYS_RESOURCE`.
- `RLIMIT_NOFILE` is raised to the hard limit at startup. Each relaying
  session uses 2 sockets, plus 2 pipe fds per direction while data is in
  flight.
- Behind a lossy or jittery client link, keep `--notsent-lowat` small so
  stale data doesn't pile up in the relay. Add `--user-timeout` (for example
  30) and, if needed, a shorter `--stall-timeout`, so dead sessions are reset
  quickly and the client reconnects. Upstream receive buffers still autotune;
  `--rcvbuf` caps them at the cost of throughput on high-latency upstreams.
- For high connection rates, also raise `net.core.somaxconn` and widen
  `net.ipv4.ip_local_port_range`, since upstream connects use ephemeral ports.

UDP relay is not implemented.
