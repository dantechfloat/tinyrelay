// Worker event loop: accept, dispatch, deadline sweep, deferred frees.
#include "worker.hpp"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <sched.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <linux/sockios.h>
#include <sys/eventfd.h>
#include <sys/ioctl.h>
#include <time.h>
#include <unistd.h>

namespace tr {

static constexpr int kMaxEvents = 256;
static constexpr int kAcceptBatch = 64;
static constexpr std::size_t kMaxIdlePipes = 512;
static constexpr std::size_t kMaxIdleBufs = 256;
static constexpr uint64_t kSweepMs = 250;  // minimum spacing of deadline sweeps

static uint64_t coarse_now_ms() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000 + static_cast<uint64_t>(ts.tv_nsec) / 1000000;
}

Worker::Worker(int id, Shared& shared)
    : id_(id),
      shared_(shared),
      opt_(shared.opt),
      rule_state_(shared.rules.size()),
      pipes_(shared.opt.pipe_size, kMaxIdlePipes),
      bufs_(shared.opt.buf_size, kMaxIdleBufs) {}

Worker::~Worker() {
    for (Listener* l : listeners_) {
        if (l->ep.fd >= 0) close(l->ep.fd);
        delete l;
    }
    if (wakefd_ >= 0) close(wakefd_);
    if (spare_fd_ >= 0) close(spare_fd_);
    if (epfd_ >= 0) close(epfd_);
}

void Worker::log_err(const char* fmt, ...) {
    if (opt_.verbose < 1) return;
    char buf[512];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    fprintf(stderr, "[w%d] %s\n", id_, buf);
}

bool Worker::add_fd(int fd, Endpoint* ep, uint32_t events) {
    epoll_event ev{};
    ev.events = events;
    ev.data.ptr = ep;
    if (epoll_ctl(epfd_, EPOLL_CTL_ADD, fd, &ev) == 0) return true;
    log_err("epoll_ctl: %s", strerror(errno));
    return false;
}

bool Worker::init(std::string& err) {
    epfd_ = epoll_create1(EPOLL_CLOEXEC);
    wakefd_ = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    spare_fd_ = open("/dev/null", O_RDONLY | O_CLOEXEC);
    if (epfd_ < 0 || wakefd_ < 0) {
        err = std::string("epoll/eventfd: ") + strerror(errno);
        return false;
    }
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.ptr = nullptr;
    epoll_ctl(epfd_, EPOLL_CTL_ADD, wakefd_, &ev);

    for (std::size_t r = 0; r < shared_.rules.size(); ++r) {
        for (const ListenAddr& la : shared_.rules[r]->listen) {
            int fd = make_listener(la.addr, la.v6only, opt_);
            if (fd < 0) {
                err = "listen " + la.addr.str() + ": " + strerror(-fd);
                return false;
            }
            auto* l = new Listener{{EpKind::Listener}, r};
            l->ep.fd = fd;
            l->ep.owner = l;
            listeners_.push_back(l);
            // Level-triggered: if accept stops early (batch limit, EMFILE)
            // the remaining backlog is reported again on the next wait.
            if (!add_fd(fd, &l->ep, EPOLLIN)) {
                err = "epoll_ctl failed";
                return false;
            }
        }
    }
    return true;
}

void Worker::request_stop() {
    uint64_t one = 1;
    [[maybe_unused]] ssize_t n = write(wakefd_, &one, sizeof(one));
}

void Worker::accept_overflow(int lfd) {
    // Out of descriptors: use the reserved fd to accept and immediately drop
    // one pending connection, so clients fail fast instead of hanging.
    if (spare_fd_ < 0) return;
    close(spare_fd_);
    int fd = accept4(lfd, nullptr, nullptr, SOCK_CLOEXEC);
    if (fd >= 0) close(fd);
    spare_fd_ = open("/dev/null", O_RDONLY | O_CLOEXEC);
}

void Worker::on_accept(Listener& l) {
    const Rule& rule = *shared_.rules[l.rule];
    for (int i = 0; i < kAcceptBatch; ++i) {
        int fd = accept4(l.ep.fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) return;
            if (errno == EINTR || errno == ECONNABORTED) continue;
            if (errno == EMFILE || errno == ENFILE) {
                log_err("accept: %s (dropping connection)", strerror(errno));
                accept_overflow(l.ep.fd);
                return;
            }
            log_err("accept: %s", strerror(errno));
            return;
        }
        if (opt_.max_conns &&
            shared_.sessions.fetch_add(1, std::memory_order_relaxed) >= opt_.max_conns) {
            shared_.sessions.fetch_sub(1, std::memory_order_relaxed);
            close(fd);
            continue;
        }
        tune_socket(fd, opt_);
        WorkerStats::add(stats.accepted, 1);
        WorkerStats::add(stats.active, 1);

        Session* s = sessions_.make();
        s->client.fd = fd;
        s->client.owner = s;
        s->upstream.owner = s;
        s->rule = static_cast<uint32_t>(l.rule);
        s->targets = rule.targets.load(std::memory_order_acquire);
        auto& rs = rule_state_[l.rule];
        s->first_addr = 0;
        if (rs.gen == s->targets && rs.preferred != 0) {
            // One probe at a time; on_connected() or kill() ends it and
            // restarts the failback interval.
            if (rs.probing || now_ms_ < rs.retry_ms) {
                s->first_addr = rs.preferred;
            } else {
                rs.probing = true;
                s->probe = true;
            }
        }
        connecting_.push_back(s, UINT64_MAX);
        if (!add_fd(fd, &s->client, EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET)) {
            kill(s, false);
            continue;
        }
        connect_next(s);
    }
}

void Worker::dispatch(epoll_event& ev) {
    auto* ep = static_cast<Endpoint*>(ev.data.ptr);
    if (!ep) {
        uint64_t v;
        [[maybe_unused]] ssize_t n = read(wakefd_, &v, sizeof(v));
        running_ = false;
        return;
    }
    if (ep->kind == EpKind::Listener) {
        on_accept(*static_cast<Listener*>(ep->owner));
        return;
    }
    auto* s = static_cast<Session*>(ep->owner);
    if (s->state == SessionState::Dead) return;
    const uint32_t e = ev.events;
    // Errors and hangups are surfaced by the next splice/recv/send.
    if (e & (EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR)) ep->readable = true;
    if (e & (EPOLLOUT | EPOLLHUP | EPOLLERR)) ep->writable = true;

    if (s->state == SessionState::Relaying) {
        if ((e & EPOLLERR) && socket_failed(s, *ep)) return;
        pump(s);
    } else if (ep->kind == EpKind::Upstream) {
        on_upstream_connect_event(s, e);
    } else if (e & EPOLLERR) {
        // Client reset while we were still dialing upstream.
        kill(s, true);
    }
}

void Worker::sweep() {
    for (TimerNode* n; (n = connecting_.front()) && n->deadline_ms <= now_ms_;) {
        auto* s = static_cast<Session*>(n);
        log_err("connect %s: timed out", s->targets->addrs[s->cur_addr].str().c_str());
        close(s->upstream.fd);
        s->upstream.fd = -1;
        connect_next(s);  // relinks with a fresh deadline or kills
    }
    // Directions holding bytes. The relay may not hear from the destination
    // for a long time even while its kernel queue drains (EPOLLOUT waits for
    // a good share of the send buffer to be free), so a check that finds the
    // queue shorter than at the previous one also counts as progress. No
    // progress of either kind for the whole stall timeout: the peer is gone
    // or not reading. Reset so the client notices and retries instead of
    // the session being kept alive by the other direction.
    const uint64_t stall_ms = static_cast<uint64_t>(opt_.stall_timeout) * 1000;
    for (TimerNode* n; (n = stalled_.front()) && n->deadline_ms <= now_ms_;) {
        auto* node = static_cast<StallNode*>(n);
        int outq = -1;
        if (ioctl(node->dst->fd, SIOCOUTQ, &outq) < 0) outq = -1;
        // The first reading after a send is only a baseline: on its own it
        // can't show the queue stood still, however late it was taken.
        const bool baseline = outq >= 0 && node->outq < 0;
        if (outq >= 0 && node->outq >= 0 && outq < node->outq) node->progress_ms = now_ms_;
        if (!baseline && now_ms_ - node->progress_ms >= stall_ms) {
            log_err("relay: no progress for %d s, resetting session", opt_.stall_timeout);
            WorkerStats::add(stats.stalled, 1);
            kill(node->session, true);
            continue;
        }
        node->outq = outq;
        stalled_.move_to_back(node, now_ms_ + stall_check_ms());
    }
    // Idle sessions. One with bytes waiting is not idle but possibly stuck,
    // which is the stall check's call (it resets rather than closes), so it
    // is only re-armed here.
    for (TimerNode* n; (n = relaying_.front()) && n->deadline_ms <= now_ms_;) {
        auto* s = static_cast<Session*>(n);
        if (s->up.stall.linked() || s->down.stall.linked())
            relaying_.move_to_back(s, now_ms_ + static_cast<uint64_t>(opt_.idle_timeout) * 1000);
        else
            kill(s, false);
    }
}

// Sleep until the next sweep that has something due (at most 1 s), so stall
// checks keep their spacing on an otherwise quiet worker.
int Worker::wait_timeout_ms(uint64_t next_sweep_ms) {
    if (!again_.empty()) return 0;
    uint64_t due = UINT64_MAX;
    for (TimerList* list : {&connecting_, &relaying_, &stalled_})
        if (TimerNode* n = list->front(); n && n->deadline_ms < due) due = n->deadline_ms;
    if (due < next_sweep_ms) due = next_sweep_ms;
    if (due <= now_ms_) return 0;
    return due - now_ms_ < 1000 ? static_cast<int>(due - now_ms_) : 1000;
}

void Worker::run() {
    if (opt_.pin) {
        cpu_set_t allowed;
        if (sched_getaffinity(0, sizeof(allowed), &allowed) == 0) {
            int count = CPU_COUNT(&allowed);
            int target = id_ % (count ? count : 1);
            for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
                if (!CPU_ISSET(cpu, &allowed) || target-- != 0) continue;
                cpu_set_t one;
                CPU_ZERO(&one);
                CPU_SET(cpu, &one);
                pthread_setaffinity_np(pthread_self(), sizeof(one), &one);
                break;
            }
        }
    }

    epoll_event events[kMaxEvents];
    std::vector<Session*> resume;
    uint64_t last_sweep = 0;
    now_ms_ = coarse_now_ms();
    while (running_) {
        int n = epoll_wait(epfd_, events, kMaxEvents, wait_timeout_ms(last_sweep + kSweepMs));
        if (n < 0 && errno != EINTR) {
            log_err("epoll_wait: %s", strerror(errno));
            break;
        }
        now_ms_ = coarse_now_ms();
        for (int i = 0; i < n; ++i) dispatch(events[i]);

        // Sessions that hit their pump budget: give them another turn now
        // that everyone else in this batch has been served.
        resume.swap(again_);
        for (Session* s : resume) {
            s->queued = false;
            if (s->state == SessionState::Dead)
                sessions_.destroy(s);
            else
                pump(s);
        }
        resume.clear();

        if (now_ms_ - last_sweep >= kSweepMs) {
            last_sweep = now_ms_;
            sweep();
        }
        for (Session* s : graveyard_) sessions_.destroy(s);
        graveyard_.clear();
    }

    // Shutdown: drop every live session.
    for (TimerList* list : {&connecting_, &relaying_})
        while (TimerNode* n = list->front()) kill(static_cast<Session*>(n), false);
    for (Session* s : again_) {
        s->queued = false;
        if (s->state == SessionState::Dead) sessions_.destroy(s);
    }
    again_.clear();
    for (Session* s : graveyard_) sessions_.destroy(s);
    graveyard_.clear();
}

}  // namespace tr
