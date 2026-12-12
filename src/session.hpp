// Session = one relayed connection: a client socket, an upstream socket and
// two independent one-way directions between them.
#pragma once

#include "config.hpp"
#include "lru.hpp"
#include "pipe_pool.hpp"

#include <cstdint>
#include <memory>

namespace tr {

enum class EpKind : uint8_t { Listener, Client, Upstream };

// What epoll_event.data.ptr points at. Readiness is cached because the
// sockets are edge-triggered: a flag stays set until a syscall says EAGAIN.
struct Endpoint {
    EpKind kind;
    bool readable = false;
    bool writable = false;
    int fd = -1;
    void* owner = nullptr;
};

struct Session;

// Links one direction into the worker's stall list while it holds bytes the
// destination will not take. Its deadline is the next periodic check, not
// the stall deadline itself.
struct StallNode : TimerNode {
    Session* session = nullptr;
    Endpoint* dst = nullptr;    // the socket this direction writes to
    uint64_t progress_ms = 0;  // last send to dst, or last check that saw dst's queue shrink
    // dst's kernel send queue (SIOCOUTQ) at the last check; -1 after the
    // relay wrote to dst, since the queue then grew and can't be compared.
    int outq = -1;
};

// Bytes in flight from one socket to the other. Splice mode borrows `pipe`,
// copy mode borrows `buf`; either is returned to the pool once drained.
struct Direction {
    Pipe pipe;
    char* buf = nullptr;
    uint32_t off = 0;      // copy mode: first unsent byte in buf
    uint32_t pending = 0;  // bytes received but not yet sent
    bool eof = false;      // source reached EOF
    bool shut = false;     // EOF forwarded via shutdown(SHUT_WR)
    StallNode stall;       // in the stall list while pending > 0
};

enum class SessionState : uint8_t { Connecting, Relaying, Dead };

// The TimerNode base links the session into exactly one of the worker's
// deadline lists for its whole life. Each direction's StallNode is linked
// into the stall list independently.
struct Session : TimerNode {
    Session() {
        up.stall.session = down.stall.session = this;
        up.stall.dst = &upstream;
        down.stall.dst = &client;
    }

    Endpoint client{EpKind::Client};
    Endpoint upstream{EpKind::Upstream};
    Direction up;    // client -> upstream
    Direction down;  // upstream -> client
    SessionState state = SessionState::Connecting;
    bool queued = false;  // sitting in the worker's resume queue
    bool probe = false;   // retrying addrs[0] for its rule (RuleState::probing)
    uint32_t rule = 0;
    uint32_t attempt = 0;     // upstream addresses tried so far
    uint32_t first_addr = 0;  // index the attempt sequence started from
    uint32_t cur_addr = 0;
    uint64_t touched_ms = 0;
    std::shared_ptr<const AddrList> targets;  // held only while connecting
};

}  // namespace tr
