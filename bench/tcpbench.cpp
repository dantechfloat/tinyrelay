// tcpbench: minimal load generator and sink/echo server for exercising
// tinyrelay.
//
//   tcpbench server ADDR [--echo] [-n THREADS]   sink (default) or echo server
//   tcpbench stream ADDR [-P STREAMS] [-t SECS]  bulk throughput to a sink
//   tcpbench crr    ADDR [-P THREADS] [-t SECS]  connect/request/response/close rate (echo)
//   tcpbench lat    ADDR [-t SECS]               64-byte ping-pong latency on one conn (echo)
//   tcpbench hold   ADDR [-c CONNS]              open CONNS concurrent echo conns, verify, close
#include <arpa/inet.h>
#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include <atomic>
#include <string>
#include <thread>
#include <vector>

namespace {

[[noreturn]] void die(const char* what) {
    fprintf(stderr, "tcpbench: %s: %s\n", what, strerror(errno));
    exit(1);
}

double now_s() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<double>(ts.tv_sec) + static_cast<double>(ts.tv_nsec) / 1e9;
}

sockaddr_storage g_addr;
socklen_t g_addrlen;

void resolve(const std::string& spec, bool passive) {
    std::string host, port;
    if (!spec.empty() && spec[0] == '[') {
        auto c = spec.find(']');
        host = spec.substr(1, c - 1);
        port = spec.substr(c + 2);
    } else {
        auto c = spec.rfind(':');
        host = spec.substr(0, c);
        port = spec.substr(c + 1);
    }
    addrinfo hints{}, *res;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_flags = passive ? AI_PASSIVE : 0;
    if (host.empty()) hints.ai_family = AF_INET6;
    int rc = getaddrinfo(host.empty() ? nullptr : host.c_str(), port.c_str(), &hints, &res);
    if (rc) {
        fprintf(stderr, "tcpbench: %s: %s\n", spec.c_str(), gai_strerror(rc));
        exit(1);
    }
    memcpy(&g_addr, res->ai_addr, res->ai_addrlen);
    g_addrlen = res->ai_addrlen;
    freeaddrinfo(res);
}

int dial() {
    int fd = socket(g_addr.ss_family, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) die("socket");
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    if (connect(fd, reinterpret_cast<sockaddr*>(&g_addr), g_addrlen) < 0) die("connect");
    return fd;
}

bool read_full(int fd, char* p, size_t n) {
    while (n) {
        ssize_t r = read(fd, p, n);
        if (r <= 0) return false;
        p += r;
        n -= static_cast<size_t>(r);
    }
    return true;
}

bool write_full(int fd, const char* p, size_t n) {
    while (n) {
        ssize_t r = send(fd, p, n, MSG_NOSIGNAL);
        if (r <= 0) return false;
        p += r;
        n -= static_cast<size_t>(r);
    }
    return true;
}

// ---- server ---------------------------------------------------------------

struct Conn {
    int fd = -1;
    char buf[16384];
    size_t off = 0, len = 0;
};

void server_loop(bool echo) {
    int lfd = socket(g_addr.ss_family, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    int one = 1, zero = 0;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    setsockopt(lfd, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one));
    if (g_addr.ss_family == AF_INET6) {
        // Wildcard is dual-stack, a specific v6 address is v6-only.
        auto* a6 = reinterpret_cast<sockaddr_in6*>(&g_addr);
        int v6only = IN6_IS_ADDR_UNSPECIFIED(&a6->sin6_addr) ? zero : one;
        setsockopt(lfd, IPPROTO_IPV6, IPV6_V6ONLY, &v6only, sizeof(v6only));
    }
    if (bind(lfd, reinterpret_cast<sockaddr*>(&g_addr), g_addrlen) < 0) die("bind");
    if (listen(lfd, 4096) < 0) die("listen");
    int ep = epoll_create1(0);
    epoll_event ev{EPOLLIN, {.ptr = nullptr}};
    epoll_ctl(ep, EPOLL_CTL_ADD, lfd, &ev);
    std::vector<char> sink(1 << 20);
    epoll_event evs[256];
    for (;;) {
        int n = epoll_wait(ep, evs, 256, -1);
        for (int i = 0; i < n; ++i) {
            auto* c = static_cast<Conn*>(evs[i].data.ptr);
            if (!c) {
                int fd;
                while ((fd = accept4(lfd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC)) >= 0) {
                    auto* nc = new Conn;
                    nc->fd = fd;
                    epoll_event e{EPOLLIN | EPOLLRDHUP, {.ptr = nc}};
                    epoll_ctl(ep, EPOLL_CTL_ADD, fd, &e);
                }
                continue;
            }
            bool dead = false;
            if (!echo) {
                for (;;) {
                    ssize_t r = read(c->fd, sink.data(), sink.size());
                    if (r > 0) continue;
                    if (r == 0 || errno != EAGAIN) dead = true;
                    break;
                }
            } else {
                for (;;) {
                    if (c->len > c->off) {
                        ssize_t w = send(c->fd, c->buf + c->off, c->len - c->off, MSG_NOSIGNAL);
                        if (w < 0) {
                            if (errno != EAGAIN) dead = true;
                            break;
                        }
                        c->off += static_cast<size_t>(w);
                        if (c->off < c->len) break;
                        c->off = c->len = 0;
                    }
                    ssize_t r = read(c->fd, c->buf, sizeof(c->buf));
                    if (r > 0) {
                        c->len = static_cast<size_t>(r);
                        continue;
                    }
                    if (r == 0 || errno != EAGAIN) dead = true;
                    break;
                }
                if (!dead) {
                    epoll_event e{c->len > c->off ? uint32_t(EPOLLOUT) : uint32_t(EPOLLIN | EPOLLRDHUP), {.ptr = c}};
                    epoll_ctl(ep, EPOLL_CTL_MOD, c->fd, &e);
                }
            }
            if (dead) {
                close(c->fd);
                delete c;
            }
        }
    }
}

// ---- clients --------------------------------------------------------------

void run_stream(int streams, double secs) {
    std::atomic<uint64_t> total{0};
    std::atomic<bool> stop{false};
    std::vector<std::thread> ts;
    for (int i = 0; i < streams; ++i) {
        ts.emplace_back([&] {
            int fd = dial();
            std::vector<char> buf(128 * 1024, 'x');
            uint64_t sent = 0;
            while (!stop.load(std::memory_order_relaxed)) {
                ssize_t w = send(fd, buf.data(), buf.size(), MSG_NOSIGNAL);
                if (w <= 0) break;
                sent += static_cast<uint64_t>(w);
            }
            total += sent;
            close(fd);
        });
    }
    double t0 = now_s();
    usleep(static_cast<useconds_t>(secs * 1e6));
    stop = true;
    double dt = now_s() - t0;
    for (auto& t : ts) t.join();
    printf("stream: %d streams, %.2f Gbit/s\n", streams,
           static_cast<double>(total.load()) * 8 / dt / 1e9);
}

void run_crr(int threads, double secs) {
    std::atomic<uint64_t> total{0}, errors{0};
    std::atomic<bool> stop{false};
    std::vector<std::thread> ts;
    for (int i = 0; i < threads; ++i) {
        ts.emplace_back([&] {
            char msg[64] = "hello", back[64];
            uint64_t ok = 0;
            while (!stop.load(std::memory_order_relaxed)) {
                int fd = socket(g_addr.ss_family, SOCK_STREAM | SOCK_CLOEXEC, 0);
                if (connect(fd, reinterpret_cast<sockaddr*>(&g_addr), g_addrlen) == 0 &&
                    write_full(fd, msg, sizeof(msg)) && read_full(fd, back, sizeof(back)))
                    ++ok;
                else
                    ++errors;
                // RST on close keeps the client side from piling up TIME_WAIT.
                linger l{1, 0};
                setsockopt(fd, SOL_SOCKET, SO_LINGER, &l, sizeof(l));
                close(fd);
            }
            total += ok;
        });
    }
    double t0 = now_s();
    usleep(static_cast<useconds_t>(secs * 1e6));
    stop = true;
    double dt = now_s() - t0;
    for (auto& t : ts) t.join();
    printf("crr: %d threads, %.0f conn/s, errors=%llu\n", threads,
           static_cast<double>(total.load()) / dt, static_cast<unsigned long long>(errors.load()));
}

void run_lat(double secs) {
    int fd = dial();
    char msg[64] = "ping", back[64];
    uint64_t n = 0;
    double t0 = now_s(), end = t0 + secs;
    while (now_s() < end) {
        if (!write_full(fd, msg, sizeof(msg)) || !read_full(fd, back, sizeof(back))) die("lat");
        ++n;
    }
    double dt = now_s() - t0;
    printf("lat: %llu round trips, avg %.1f us\n", static_cast<unsigned long long>(n),
           dt / static_cast<double>(n) * 1e6);
    close(fd);
}

int run_hold(int conns) {
    std::vector<int> fds;
    fds.reserve(static_cast<size_t>(conns));
    for (int i = 0; i < conns; ++i) {
        int fd = dial();
        char msg[16];
        snprintf(msg, sizeof(msg), "%07d", i % 10000000);
        if (!write_full(fd, msg, 8)) die("hold write");
        fds.push_back(fd);
    }
    int bad = 0;
    for (int i = 0; i < conns; ++i) {
        char want[16], got[8];
        snprintf(want, sizeof(want), "%07d", i % 10000000);
        if (!read_full(fds[static_cast<size_t>(i)], got, sizeof(got)) || memcmp(want, got, 8) != 0) ++bad;
    }
    printf("hold: %d connections open, %d bad\n", conns, bad);
    for (int fd : fds) close(fd);
    return bad ? 1 : 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 3) {
        fprintf(stderr, "usage: tcpbench server|stream|crr|lat|hold ADDR [options]\n");
        return 2;
    }
    signal(SIGPIPE, SIG_IGN);
    // hold -c N and the server behind it each need more than N descriptors.
    rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0 && rl.rlim_cur < rl.rlim_max) {
        rl.rlim_cur = rl.rlim_max;
        setrlimit(RLIMIT_NOFILE, &rl);
    }
    std::string mode = argv[1];
    bool echo = false;
    int par = 1, threads = 1, conns = 1000;
    double secs = 5;
    for (int i = 3; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&] { return i + 1 < argc ? argv[++i] : (exit(2), nullptr); };
        if (a == "--echo") echo = true;
        else if (a == "-P") par = atoi(next());
        else if (a == "-n") threads = atoi(next());
        else if (a == "-t") secs = atof(next());
        else if (a == "-c") conns = atoi(next());
        else {
            fprintf(stderr, "tcpbench: unknown option %s\n", a.c_str());
            return 2;
        }
    }
    resolve(argv[2], mode == "server");
    if (mode == "server") {
        std::vector<std::thread> ts;
        for (int i = 0; i < threads; ++i) ts.emplace_back(server_loop, echo);
        for (auto& t : ts) t.join();
    } else if (mode == "stream") {
        run_stream(par, secs);
    } else if (mode == "crr") {
        run_crr(par, secs);
    } else if (mode == "lat") {
        run_lat(secs);
    } else if (mode == "hold") {
        return run_hold(conns);
    } else {
        fprintf(stderr, "tcpbench: unknown mode %s\n", mode.c_str());
        return 2;
    }
    return 0;
}
