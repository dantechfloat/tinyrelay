// One worker = one thread = one epoll loop with its own SO_REUSEPORT
// listeners. Workers share nothing on the data path.
#pragma once

#include "config.hpp"
#include "lru.hpp"
#include "pipe_pool.hpp"
#include "session.hpp"
#include "slab.hpp"

#include <sys/epoll.h>

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

namespace tr {

struct Shared {
    const Options& opt;
    const std::vector<std::unique_ptr<Rule>>& rules;
    std::atomic<std::size_t> sessions{0};  // only maintained with --max-conns
};

// Written only by the owning worker, read by the stats printer.
struct alignas(64) WorkerStats {
    std::atomic<uint64_t> accepted{0};
    std::atomic<uint64_t> active{0};
    std::atomic<uint64_t> connect_failed{0};
    std::atomic<uint64_t> stalled{0};  // sessions reset by --stall-timeout
    std::atomic<uint64_t> bytes_up{0};    // client -> upstream
    std::atomic<uint64_t> bytes_down{0};  // upstream -> client

    static void add(std::atomic<uint64_t>& c, uint64_t n) {
        c.store(c.load(std::memory_order_relaxed) + n, std::memory_order_relaxed);
    }
};

struct Listener {
    Endpoint ep;
    std::size_t rule;
};

class Worker {
public:
    Worker(int id, Shared& shared);
    ~Worker();
    Worker(const Worker&) = delete;
    Worker& operator=(const Worker&) = delete;

    // Creates epoll, wakeup eventfd and this worker's listeners.
    bool init(std::string& err);
    void run();
    void request_stop();  // callable from any thread

    WorkerStats stats;

private:
    // Per-rule upstream preference: the address that last connected. A
    // preference past addrs[0] expires so earlier targets get retried.
    struct RuleState {
        static constexpr uint64_t kFailbackMs = 10000;
        // Owning, so a newly resolved list can never reuse this one's address.
        std::shared_ptr<const AddrList> gen;
        uint32_t preferred = 0;
        bool probing = false;   // a session is retrying from addrs[0] right now
        uint64_t retry_ms = 0;  // after this, one session starts from addrs[0]
    };

    void dispatch(epoll_event& ev);
    void on_accept(Listener& l);
    void accept_overflow(int lfd);
    void connect_next(Session* s);
    void on_upstream_connect_event(Session* s, uint32_t events);
    void on_connected(Session* s);
    void pump(Session* s);
    int pump_splice(Direction& d, Endpoint& src, Endpoint& dst, std::atomic<uint64_t>& counter);
    int pump_copy(Direction& d, Endpoint& src, Endpoint& dst, std::atomic<uint64_t>& counter);
    void touch(Session* s);
    void track_stall(Direction& d, uint64_t moved);
    // Stall list interval: a direction is checked four times per stall timeout.
    uint64_t stall_check_ms() const { return static_cast<uint64_t>(opt_.stall_timeout) * 250; }
    bool socket_failed(Session* s, Endpoint& ep);
    void kill(Session* s, bool abortive);
    void sweep();
    int wait_timeout_ms(uint64_t next_sweep_ms);
    void release_transfer(Direction& d);
    bool add_fd(int fd, Endpoint* ep, uint32_t events);
    void log_err(const char* fmt, ...) __attribute__((format(printf, 2, 3)));

    int id_;
    Shared& shared_;
    const Options& opt_;
    int epfd_ = -1;
    int wakefd_ = -1;
    int spare_fd_ = -1;
    bool running_ = true;
    uint64_t now_ms_ = 0;

    std::vector<Listener*> listeners_;
    std::vector<RuleState> rule_state_;
    Slab<Session> sessions_;
    PipePool pipes_;
    BufferPool bufs_;
    TimerList connecting_;  // deadline = connect timeout
    TimerList relaying_;    // deadline = idle timeout
    TimerList stalled_;     // StallNodes; deadline = next check (stall_check_ms)
    std::vector<Session*> again_;      // yielded mid-transfer, resume next round
    std::vector<Session*> graveyard_;  // killed this round, freed at its end
};

}  // namespace tr
