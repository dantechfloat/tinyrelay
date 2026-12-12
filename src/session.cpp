// Session lifecycle: upstream connect with address fallback, the two
// directional pumps, and teardown.
#include "worker.hpp"

#include <errno.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstring>

namespace tr {

// Bytes one direction may move per pump before yielding to other sessions.
static constexpr uint64_t kPumpBudget = 1u << 20;

enum PumpResult { kIdle = 0, kYield = 1 };

void Worker::connect_next(Session* s) {
    const auto& addrs = s->targets->addrs;
    const auto n = static_cast<uint32_t>(addrs.size());
    while (s->attempt < n) {
        uint32_t idx = (s->first_addr + s->attempt) % n;
        ++s->attempt;
        bool in_progress = false;
        int fd = start_connect(addrs[idx], opt_, &in_progress);
        if (fd < 0) {
            log_err("connect %s: %s", addrs[idx].str().c_str(), strerror(-fd));
            continue;
        }
        s->upstream.fd = fd;
        s->upstream.readable = s->upstream.writable = false;
        s->cur_addr = idx;
        if (!add_fd(fd, &s->upstream, EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET)) {
            close(fd);
            s->upstream.fd = -1;
            continue;
        }
        if (!in_progress) {
            s->upstream.writable = true;
            on_connected(s);
        } else {
            connecting_.move_to_back(s, now_ms_ + static_cast<uint64_t>(opt_.connect_timeout) * 1000);
        }
        return;
    }
    WorkerStats::add(stats.connect_failed, 1);
    log_err("%s: no upstream address reachable", shared_.rules[s->rule]->to.c_str());
    kill(s, false);
}

void Worker::on_upstream_connect_event(Session* s, uint32_t events) {
    int err = 0;
    socklen_t len = sizeof(err);
    if (getsockopt(s->upstream.fd, SOL_SOCKET, SO_ERROR, &err, &len) < 0) err = errno;
    if (err == 0 && !(events & (EPOLLERR | EPOLLHUP))) {
        if (events & EPOLLOUT) on_connected(s);
        return;
    }
    if (err == 0) err = ECONNREFUSED;
    log_err("connect %s: %s", s->targets->addrs[s->cur_addr].str().c_str(), strerror(err));
    close(s->upstream.fd);
    s->upstream.fd = -1;
    connect_next(s);
}

void Worker::on_connected(Session* s) {
    s->state = SessionState::Relaying;
    auto& rs = rule_state_[s->rule];
    if (s->probe) {
        s->probe = false;
        rs.probing = false;
    }
    // Only learn from sessions that failed over or reached addrs[0]; one
    // that started from a stale preference must not undo a failback. A
    // failed-over session restarts the interval even when it lands on the
    // address already preferred (a probe that found addrs[0] still down).
    const bool known = rs.gen == s->targets && rs.preferred == s->cur_addr;
    if (s->attempt > 1 || (s->cur_addr == 0 && !known)) {
        rs.gen = s->targets;
        rs.preferred = s->cur_addr;
        rs.retry_ms = now_ms_ + RuleState::kFailbackMs;
    }
    s->targets.reset();
    s->touched_ms = now_ms_;
    relaying_.move_to_back(s, opt_.idle_timeout ? now_ms_ + static_cast<uint64_t>(opt_.idle_timeout) * 1000
                                                : UINT64_MAX);
    pump(s);
}

void Worker::touch(Session* s) {
    // At most one relink per loop iteration; now_ms_ is coarse.
    if (opt_.idle_timeout == 0 || s->touched_ms == now_ms_) return;
    s->touched_ms = now_ms_;
    relaying_.move_to_back(s, now_ms_ + static_cast<uint64_t>(opt_.idle_timeout) * 1000);
}

// A direction holding bytes is in the stall list, checked periodically by
// sweep(). Delivering bytes only records the time; no relink on this path.
void Worker::track_stall(Direction& d, uint64_t moved) {
    if (opt_.stall_timeout == 0) return;
    if (d.pending == 0) {
        TimerList::unlink(&d.stall);
        return;
    }
    if (!d.stall.linked()) {
        stalled_.push_back(&d.stall, now_ms_ + stall_check_ms());
    } else if (!moved) {
        return;
    }
    d.stall.progress_ms = now_ms_;
    d.stall.outq = -1;
}

// A socket error only surfaces through a syscall on that socket, and a side
// with nothing left to read or send (a half-closed client that stopped
// reading, say) gets none from pump(). Read it here on EPOLLERR instead.
bool Worker::socket_failed(Session* s, Endpoint& ep) {
    int err = 0;
    socklen_t len = sizeof(err);
    if (getsockopt(ep.fd, SOL_SOCKET, SO_ERROR, &err, &len) < 0) err = errno;
    if (err == 0) return false;
    if (err != ECONNRESET && err != EPIPE) log_err("relay: %s", strerror(err));
    kill(s, true);
    return true;
}

void Worker::pump(Session* s) {
    int r1, r2;
    if (opt_.use_splice) {
        r1 = pump_splice(s->up, s->client, s->upstream, stats.bytes_up);
        r2 = r1 < 0 ? 0 : pump_splice(s->down, s->upstream, s->client, stats.bytes_down);
    } else {
        r1 = pump_copy(s->up, s->client, s->upstream, stats.bytes_up);
        r2 = r1 < 0 ? 0 : pump_copy(s->down, s->upstream, s->client, stats.bytes_down);
    }
    if (r1 < 0 || r2 < 0) {
        int e = r1 < 0 ? -r1 : -r2;
        if (e != ECONNRESET && e != EPIPE) log_err("relay: %s", strerror(e));
        kill(s, true);
        return;
    }
    if (s->up.shut && s->down.shut) {
        kill(s, false);
        return;
    }
    touch(s);
    if ((r1 == kYield || r2 == kYield) && !s->queued) {
        s->queued = true;
        again_.push_back(s);
    }
}

// Moves bytes src -> pipe -> dst without copying through user space.
// Returns kIdle when blocked on readiness, kYield when the budget ran out,
// or -errno on a fatal socket error.
int Worker::pump_splice(Direction& d, Endpoint& src, Endpoint& dst,
                        std::atomic<uint64_t>& counter) {
    uint64_t moved = 0;
    for (;;) {
        bool progress = false;
        if (!d.eof && src.readable) {
            if (!d.pipe.valid() && !pipes_.get(d.pipe)) return -errno;
            if (d.pending < d.pipe.cap) {
                ssize_t n = splice(src.fd, nullptr, d.pipe.w, nullptr, d.pipe.cap - d.pending,
                                   SPLICE_F_MOVE | SPLICE_F_NONBLOCK);
                if (n > 0) {
                    d.pending += static_cast<uint32_t>(n);
                    progress = true;
                } else if (n == 0) {
                    d.eof = true;
                    progress = true;
                } else if (errno == EAGAIN) {
                    // With bytes already queued, EAGAIN may mean "pipe has no
                    // free slots" rather than "socket empty"; keep the flag
                    // and retry after draining.
                    if (d.pending == 0) src.readable = false;
                } else if (errno != EINTR) {
                    return -errno;
                }
            }
        }
        if (d.pending > 0 && dst.writable) {
            ssize_t n = splice(d.pipe.r, nullptr, dst.fd, nullptr, d.pending,
                               SPLICE_F_MOVE | SPLICE_F_NONBLOCK);
            if (n > 0) {
                d.pending -= static_cast<uint32_t>(n);
                moved += static_cast<uint64_t>(n);
                progress = true;
            } else if (n < 0 && errno == EAGAIN) {
                dst.writable = false;
            } else if (n < 0 && errno != EINTR) {
                return -errno;
            }
        }
        if (!progress) break;
        if (moved >= kPumpBudget) break;
    }
    if (moved) WorkerStats::add(counter, moved);
    track_stall(d, moved);
    if (d.pending == 0 && d.pipe.valid()) pipes_.put(d.pipe, true);
    if (d.eof && d.pending == 0 && !d.shut) {
        shutdown(dst.fd, SHUT_WR);
        d.shut = true;
    }
    return moved >= kPumpBudget ? kYield : kIdle;
}

// Fallback path: recv into a borrowed buffer, send from it.
int Worker::pump_copy(Direction& d, Endpoint& src, Endpoint& dst,
                      std::atomic<uint64_t>& counter) {
    const auto cap = static_cast<uint32_t>(bufs_.size());
    uint64_t moved = 0;
    for (;;) {
        bool progress = false;
        uint32_t end = d.off + d.pending;
        if (!d.eof && src.readable && end < cap) {
            if (!d.buf && !(d.buf = bufs_.get())) return -ENOMEM;
            ssize_t n = recv(src.fd, d.buf + end, cap - end, 0);
            if (n > 0) {
                d.pending += static_cast<uint32_t>(n);
                progress = true;
            } else if (n == 0) {
                d.eof = true;
                progress = true;
            } else if (errno == EAGAIN) {
                src.readable = false;
            } else if (errno != EINTR) {
                return -errno;
            }
        }
        if (d.pending > 0 && dst.writable) {
            ssize_t n = send(dst.fd, d.buf + d.off, d.pending, MSG_NOSIGNAL);
            if (n > 0) {
                d.off += static_cast<uint32_t>(n);
                d.pending -= static_cast<uint32_t>(n);
                if (d.pending == 0) d.off = 0;
                moved += static_cast<uint64_t>(n);
                progress = true;
            } else if (n < 0 && errno == EAGAIN) {
                dst.writable = false;
            } else if (n < 0 && errno != EINTR) {
                return -errno;
            }
        }
        if (!progress) break;
        if (moved >= kPumpBudget) break;
    }
    if (moved) WorkerStats::add(counter, moved);
    track_stall(d, moved);
    if (d.pending == 0 && d.buf) {
        bufs_.put(d.buf);
        d.buf = nullptr;
        d.off = 0;
    }
    if (d.eof && d.pending == 0 && !d.shut) {
        shutdown(dst.fd, SHUT_WR);
        d.shut = true;
    }
    return moved >= kPumpBudget ? kYield : kIdle;
}

void Worker::release_transfer(Direction& d) {
    pipes_.put(d.pipe, d.pending == 0);
    bufs_.put(d.buf);
    d.buf = nullptr;
}

void Worker::kill(Session* s, bool abortive) {
    if (s->state == SessionState::Dead) return;
    s->state = SessionState::Dead;
    if (s->probe) {  // gave up or was cancelled; the next session may probe
        s->probe = false;
        rule_state_[s->rule].probing = false;
    }
    TimerList::unlink(s);
    TimerList::unlink(&s->up.stall);
    TimerList::unlink(&s->down.stall);
    for (Endpoint* ep : {&s->client, &s->upstream}) {
        if (ep->fd < 0) continue;
        if (abortive) set_abortive_close(ep->fd);
        close(ep->fd);  // also drops it from the epoll set
        ep->fd = -1;
    }
    release_transfer(s->up);
    release_transfer(s->down);
    s->targets.reset();
    WorkerStats::add(stats.active, static_cast<uint64_t>(-1));
    if (opt_.max_conns) shared_.sessions.fetch_sub(1, std::memory_order_relaxed);
    // Events later in this epoll batch may still point at s; free it once
    // the round is over (or when it leaves the resume queue).
    if (!s->queued) graveyard_.push_back(s);
}

}  // namespace tr
