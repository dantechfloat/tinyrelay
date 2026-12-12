# tinyrelay

Multi-core TCP relay for Linux: C++20, epoll + splice, no dependencies.
README.md documents user-facing behaviour and the design; keep it in sync
when changing options, address handling or failover.

## Build and test

```
cmake -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build -j
cmake -B build-asan -DCMAKE_BUILD_TYPE=Debug -DTINYRELAY_SANITIZE=ON && cmake --build build-asan -j

python3 tests/test_relay.py                                          # release build
python3 tests/test_relay.py build-asan/tinyrelay build-asan/tcpbench # ASan + UBSan
```

- Run the suite on both builds before committing. It takes ~60 s per run;
  `test_failback_to_first_target` sleeps past the 10 s failback window in
  each mode, and `test_failback_probe_runs_alone` (splice mode only) takes
  ~21 s.
- Every `test_*` function runs twice (splice and `--no-splice`) via the
  global `MODE_ARGS`; new tests are picked up automatically. A test that
  doesn't depend on the mode may skip itself when `MODE_ARGS` is set.
- `test_connect_timeout` and the IPv6 tests skip themselves when the host has
  no blackhole address or no `::1`. A skip is reported as PASS with a note.
- Run a single test by importing the module:
  `python3 -c "import sys; sys.path.insert(0,'tests'); import test_relay as t; t.test_idle_timeout()"`

## Layout

- `src/config.*`: option parsing, listen/target resolution. Bad input calls
  `die()` (exit 2); numeric options go through `parse_num` with an upper bound.
- `src/main.cpp`: duplicate-listen check, startup banner, main thread
  (signals, stats, re-resolve).
- `src/worker.*`: per-thread epoll loop, accept, deadline sweep.
- `src/session.*`: upstream connect/failover, the two pumps, teardown.
- `src/net.*`: `SockAddr`, socket setup helpers.
- `src/lru.hpp` (intrusive `TimerList`), `slab.hpp`, `pipe_pool.hpp`.

## Conventions and invariants

- Compiled with `-fno-exceptions -fno-rtti -Wall -Wextra -Wpedantic -Wshadow`;
  keep it warning-free. No exceptions: report errors via return values,
  `-errno`, or `die()` during startup.
- Workers share nothing on the data path. Cross-thread state is only
  `Rule::targets` (`atomic<shared_ptr>`, read once per new connection),
  `Shared::sessions` (only with `--max-conns`), and stats counters written by
  their owning worker.
- Sockets are edge-triggered and registered once. `Endpoint::readable` /
  `writable` cache readiness until a syscall returns `EAGAIN`; never add
  `epoll_ctl(MOD)` on the hot path.
- Never free a `Session` directly. `kill()` marks it Dead and defers the free
  to the end of the epoll batch (`graveyard_`) or the resume queue, because
  later events in the same batch may still point at it.
- A session is in exactly one of `connecting_` / `relaying_`. Each
  direction's `StallNode` is separately in `stalled_` while it has
  `pending` bytes (`track_stall`); its deadline is the next periodic check,
  and sends only update `progress_ms`. Each `TimerList` has one fixed
  timeout, so only append at the tail; `kill()` unlinks all three nodes.
- The idle sweep re-arms instead of closing a session with a linked
  `StallNode`; stuck data is the stall check's call (RST + `stalled=`).
- Pipes and buffers are borrowed only while a direction has bytes in flight.
- Upstream failover order is the `-t` order. `--prefer-ipv4/6` reorders only
  within one target's addresses. A worker's preferred address
  (`RuleState`) expires after `kFailbackMs` so it fails back to the first
  target.
- Upstream connects must not use `TCP_FASTOPEN_CONNECT` (connect() would
  report success before any SYN, breaking failover and server-first protocols).
- Byte-size options are capped at 1 GiB because the data path uses `uint32_t`
  offsets.
