// Command-line options, relay rules and address resolution.
#pragma once

#include "net.hpp"

#include <atomic>
#include <cstddef>
#include <memory>
#include <string>
#include <vector>

namespace tr {

enum class Family { Any, V4, V6 };

struct Options {
    int threads = 0;                  // 0 = one per available CPU
    bool pin = true;                  // pin worker i to CPU i
    bool use_splice = true;
    std::size_t pipe_size = 256 * 1024;
    std::size_t buf_size = 64 * 1024;  // --no-splice per-direction buffer
    int idle_timeout = 300;           // seconds, 0 = never
    int stall_timeout = -1;           // seconds a direction may hold unsendable
                                      // bytes; -1 = same as idle_timeout, 0 = never
    int connect_timeout = 10;         // seconds per upstream address attempt
    int keepalive = 0;                // TCP keepalive idle seconds, 0 = off
    int user_timeout = 0;             // TCP_USER_TIMEOUT seconds, 0 = kernel default
    int notsent_lowat = 128 * 1024;   // TCP_NOTSENT_LOWAT bytes, 0 = kernel default
    int sndbuf = 0, rcvbuf = 0;       // 0 = kernel autotuning
    bool nodelay = true;
    bool fastopen = false;
    std::size_t max_conns = 0;        // 0 = unlimited
    Family family = Family::Any;      // restricts listen and upstream families
    int prefer = 0;                   // 4 or 6: try that family first upstream
    int resolve_interval = 0;         // seconds, 0 = resolve once at startup
    int verbose = 0;
};

struct ListenAddr {
    SockAddr addr;
    int v6only = -1;
};

// Immutable once published; workers grab a reference per new connection.
struct AddrList {
    std::vector<SockAddr> addrs;
};

// atomic<shared_ptr<T>>. libstdc++ only provides the specialization from
// GCC 12; older ones fall back to the (C++20-deprecated) free functions.
template <class T>
class AtomicSharedPtr {
public:
    std::shared_ptr<T> load(std::memory_order mo = std::memory_order_seq_cst) const {
#if defined(__cpp_lib_atomic_shared_ptr)
        return p_.load(mo);
#else
        return std::atomic_load_explicit(&p_, mo);
#endif
    }
    void store(std::shared_ptr<T> v, std::memory_order mo = std::memory_order_seq_cst) {
#if defined(__cpp_lib_atomic_shared_ptr)
        p_.store(std::move(v), mo);
#else
        std::atomic_store_explicit(&p_, std::move(v), mo);
#endif
    }

private:
#if defined(__cpp_lib_atomic_shared_ptr)
    std::atomic<std::shared_ptr<T>> p_;
#else
    std::shared_ptr<T> p_;
#endif
};

struct Rule {
    std::string from, to;
    struct Target {
        std::string host, port;
    };
    std::vector<Target> to_list;  // tried in order; each may resolve to many
    std::vector<ListenAddr> listen;
    AtomicSharedPtr<const AddrList> targets;
};

// Parses argv into options and rules (listen side resolved, targets not yet).
// Prints usage and exits on --help or malformed input.
void parse_args(int argc, char** argv, Options& opt, std::vector<std::unique_ptr<Rule>>& rules);

// Resolves a rule's target. Returns nullptr and fills err on failure.
std::shared_ptr<const AddrList> resolve_target(const Rule& r, const Options& opt,
                                               std::string& err);

}  // namespace tr
