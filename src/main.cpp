// tinyrelay: multi-core TCP relay built on epoll + splice.
#include "config.hpp"
#include "worker.hpp"

#include <arpa/inet.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <memory>
#include <thread>
#include <vector>

using namespace tr;

static void raise_nofile() {
    rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur < rl.rlim_max) {
        rl.rlim_cur = rl.rlim_max;
        setrlimit(RLIMIT_NOFILE, &rl);
    }
}

static bool is_ip_literal(const std::string& host) {
    unsigned char buf[sizeof(in6_addr)];
    std::string h = host.substr(0, host.find('%'));
    return inet_pton(AF_INET, h.c_str(), buf) == 1 || inet_pton(AF_INET6, h.c_str(), buf) == 1;
}

static void print_stats(const std::vector<std::unique_ptr<Worker>>& workers, uint64_t& last_up,
                        uint64_t& last_down, double secs) {
    uint64_t acc = 0, active = 0, fail = 0, stalled = 0, up = 0, down = 0;
    for (auto& w : workers) {
        acc += w->stats.accepted.load(std::memory_order_relaxed);
        active += w->stats.active.load(std::memory_order_relaxed);
        fail += w->stats.connect_failed.load(std::memory_order_relaxed);
        stalled += w->stats.stalled.load(std::memory_order_relaxed);
        up += w->stats.bytes_up.load(std::memory_order_relaxed);
        down += w->stats.bytes_down.load(std::memory_order_relaxed);
    }
    fprintf(stderr,
            "[stats] active=%llu accepted=%llu connect_failed=%llu stalled=%llu up=%.1fMB/s "
            "down=%.1fMB/s\n",
            static_cast<unsigned long long>(active), static_cast<unsigned long long>(acc),
            static_cast<unsigned long long>(fail), static_cast<unsigned long long>(stalled),
            static_cast<double>(up - last_up) / secs / 1e6,
            static_cast<double>(down - last_down) / secs / 1e6);
    last_up = up;
    last_down = down;
}

int main(int argc, char** argv) {
    Options opt;
    std::vector<std::unique_ptr<Rule>> rules;
    parse_args(argc, argv, opt, rules);

    // Two rules on the same address would silently share connections via
    // SO_REUSEPORT; reject that up front. A dual-stack [::]:P also receives
    // IPv4, so it claims 0.0.0.0:P as well.
    std::vector<SockAddr> seen;
    for (auto& r : rules) {
        std::vector<SockAddr> claims;
        for (auto& la : r->listen) {
            claims.push_back(la.addr);
            if (la.v6only == 0) claims.push_back(ipv4_any(la.addr));
        }
        for (auto& a : claims) {
            if (std::find(seen.begin(), seen.end(), a) != seen.end()) {
                fprintf(stderr, "tinyrelay: listen address %s used by more than one rule\n",
                        a.str().c_str());
                return 2;
            }
        }
        seen.insert(seen.end(), claims.begin(), claims.end());
    }

    for (auto& r : rules) {
        std::string err;
        auto list = resolve_target(*r, opt, err);
        if (!list) {
            fprintf(stderr, "tinyrelay: %s\n", err.c_str());
            return 1;
        }
        r->targets.store(std::move(list));
    }

    raise_nofile();
    signal(SIGPIPE, SIG_IGN);

    if (opt.threads <= 0) {
        cpu_set_t set;
        opt.threads = sched_getaffinity(0, sizeof(set), &set) == 0 ? CPU_COUNT(&set) : 1;
        if (opt.threads <= 0) opt.threads = 1;
    }

    Shared shared{opt, rules};
    std::vector<std::unique_ptr<Worker>> workers;
    for (int i = 0; i < opt.threads; ++i) {
        workers.push_back(std::make_unique<Worker>(i, shared));
        std::string err;
        if (!workers.back()->init(err)) {
            fprintf(stderr, "tinyrelay: %s\n", err.c_str());
            return 1;
        }
    }

    for (auto& r : rules) {
        std::string listen, targets;
        for (auto& la : r->listen) listen += (listen.empty() ? "" : ", ") + la.addr.str() +
                                             (la.v6only == 0 ? " (dual-stack)" : "");
        for (auto& a : r->targets.load()->addrs) targets += (targets.empty() ? "" : ", ") + a.str();
        fprintf(stderr, "tinyrelay: %s -> %s [%s]\n", listen.c_str(), r->to.c_str(), targets.c_str());
    }
    fprintf(stderr, "tinyrelay: %d workers, %s\n", opt.threads,
            opt.use_splice ? "splice" : "copy");

    // Workers inherit a mask with the stop signals blocked; only the main
    // thread receives them, synchronously, via sigtimedwait.
    sigset_t stop_set;
    sigemptyset(&stop_set);
    sigaddset(&stop_set, SIGINT);
    sigaddset(&stop_set, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &stop_set, nullptr);

    std::vector<std::thread> threads;
    for (auto& w : workers) threads.emplace_back([&w] { w->run(); });

    const int stats_every = opt.verbose >= 2 ? 10 : 0;
    time_t last_stats = time(nullptr), last_resolve = last_stats;
    uint64_t last_up = 0, last_down = 0;
    for (;;) {
        timespec tick{1, 0};
        int sig = sigtimedwait(&stop_set, nullptr, &tick);
        if (sig == SIGINT || sig == SIGTERM) break;
        time_t now = time(nullptr);
        if (stats_every && now - last_stats >= stats_every) {
            print_stats(workers, last_up, last_down, static_cast<double>(now - last_stats));
            last_stats = now;
        }
        if (opt.resolve_interval && now - last_resolve >= opt.resolve_interval) {
            last_resolve = now;
            for (auto& r : rules) {
                if (std::all_of(r->to_list.begin(), r->to_list.end(),
                                [](const Rule::Target& t) { return is_ip_literal(t.host); }))
                    continue;
                std::string err;
                auto list = resolve_target(*r, opt, err);
                if (!list) {
                    if (opt.verbose) fprintf(stderr, "tinyrelay: re-resolve: %s\n", err.c_str());
                    continue;
                }
                auto cur = r->targets.load();
                if (cur->addrs != list->addrs) r->targets.store(std::move(list));
            }
        }
    }

    fprintf(stderr, "tinyrelay: shutting down\n");
    for (auto& w : workers) w->request_stop();
    for (auto& t : threads) t.join();
    return 0;
}
