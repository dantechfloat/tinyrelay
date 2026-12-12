#include "config.hpp"

#include <arpa/inet.h>
#include <errno.h>
#include <getopt.h>
#include <netdb.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <climits>

namespace tr {

// Option ceilings: byte sizes must fit the uint32_t offsets on the data path,
// the kernel caps TCP_KEEPIDLE at 32767 s, and TCP_USER_TIMEOUT is an int of
// milliseconds.
static constexpr long long kMaxBytes = 1LL << 30;
static constexpr long long kMaxThreads = 4096;
static constexpr long long kMaxKeepIdle = 32767;
static constexpr long long kMaxUserTimeout = INT_MAX / 1000;

static void usage(FILE* out) {
    fputs(
        "Usage: tinyrelay -f LISTEN -t TARGET [-f LISTEN -t TARGET ...] [options]\n"
        "\n"
        "Relays every TCP connection accepted on LISTEN to TARGET.\n"
        "Addresses: 1.2.3.4:80  [2001:db8::1]:80  [fe80::1%eth0]:80  host:80  :80\n"
        "  ':PORT' listens on all interfaces, IPv4 and IPv6 (dual-stack).\n"
        "  '[::]:PORT' listens on IPv6 only; '0.0.0.0:PORT' on IPv4 only.\n"
        "\n"
        "Options:\n"
        "  -f, --from ADDR           listen address (starts a new rule)\n"
        "  -t, --to ADDR[,ADDR...]   upstream for the preceding --from; extra addresses\n"
        "                            are failover targets tried in order\n"
        "  -n, --threads N           worker threads (default: number of CPUs)\n"
        "      --no-affinity         do not pin workers to CPUs\n"
        "      --pipe-size BYTES     splice pipe capacity (default 256K)\n"
        "      --no-splice           copy through user-space buffers instead of splice\n"
        "      --buffer-size BYTES   per-direction buffer with --no-splice (default 64K)\n"
        "      --idle-timeout SEC    close sessions idle this long (default 300, 0=off)\n"
        "      --stall-timeout SEC   reset a session when one direction has data waiting\n"
        "                            but makes no progress for this long (default: the\n"
        "                            idle timeout, 0=off)\n"
        "      --connect-timeout SEC per-address upstream connect timeout (default 10)\n"
        "      --keepalive SEC       enable TCP keepalive with this idle time (default off)\n"
        "      --user-timeout SEC    TCP_USER_TIMEOUT: abort a side whose sent data stays\n"
        "                            unacknowledged this long (default: kernel, 0)\n"
        "      --notsent-lowat BYTES cap unsent bytes queued in each socket\n"
        "                            (default 128K, 0=kernel default)\n"
        "      --sndbuf BYTES        SO_SNDBUF for both sides (default: autotune)\n"
        "      --rcvbuf BYTES        SO_RCVBUF for both sides (default: autotune)\n"
        "      --no-nodelay          leave Nagle's algorithm enabled\n"
        "      --fastopen            accept TCP Fast Open on listeners\n"
        "      --max-conns N         cap concurrent sessions (default unlimited)\n"
        "  -4, --ipv4-only           use IPv4 only (listen and upstream)\n"
        "  -6, --ipv6-only           use IPv6 only (listen and upstream)\n"
        "      --prefer-ipv4         try IPv4 upstream addresses first\n"
        "      --prefer-ipv6         try IPv6 upstream addresses first\n"
        "      --resolve-interval S  re-resolve upstream hostnames every S seconds\n"
        "  -v, --verbose             log errors; -vv also prints stats every 10s\n"
        "  -h, --help                show this help\n",
        out);
}

[[noreturn]] static void die(const std::string& msg) {
    fprintf(stderr, "tinyrelay: %s\n", msg.c_str());
    exit(2);
}

// Non-negative decimal, optionally with a k/m/g suffix, at most `max`.
static long long parse_num(const char* name, const char* s, bool allow_suffix, long long max) {
    const std::string bad = std::string("invalid value for --") + name + ": " + s;
    if (!isdigit(static_cast<unsigned char>(*s))) die(bad);
    char* end = nullptr;
    errno = 0;
    long long v = strtoll(s, &end, 10);
    if (errno) die(bad);
    int shift = 0;
    if (allow_suffix && *end) {
        switch (*end | 0x20) {
            case 'k': shift = 10; ++end; break;
            case 'm': shift = 20; ++end; break;
            case 'g': shift = 30; ++end; break;
        }
    }
    if (*end) die(bad);
    if (v > (max >> shift)) die(bad + " (max " + std::to_string(max) + ")");
    return v << shift;
}

static int ai_family(Family f) {
    return f == Family::V4 ? AF_INET : f == Family::V6 ? AF_INET6 : AF_UNSPEC;
}

static bool dual_stack_available() {
    int fd = socket(AF_INET6, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) return false;
    int zero = 0;
    setsockopt(fd, IPPROTO_IPV6, IPV6_V6ONLY, &zero, sizeof(zero));
    sockaddr_in6 a{};
    a.sin6_family = AF_INET6;
    a.sin6_addr = in6addr_any;
    bool ok = bind(fd, reinterpret_cast<sockaddr*>(&a), sizeof(a)) == 0;
    close(fd);
    return ok;
}

static int lookup(const std::string& host, const std::string& port, int family, bool passive,
                  std::vector<SockAddr>& out) {
    addrinfo hints{};
    hints.ai_family = family;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;
    hints.ai_flags = AI_NUMERICSERV | (passive ? AI_PASSIVE : 0);
    addrinfo* res = nullptr;
    int rc = getaddrinfo(host.empty() ? nullptr : host.c_str(), port.c_str(), &hints, &res);
    if (rc != 0) return rc;
    for (addrinfo* ai = res; ai; ai = ai->ai_next) {
        if (ai->ai_family != AF_INET && ai->ai_family != AF_INET6) continue;
        SockAddr a;
        memcpy(&a.ss, ai->ai_addr, ai->ai_addrlen);
        a.len = ai->ai_addrlen;
        if (a.family() == AF_INET6) {
            auto* s6 = reinterpret_cast<sockaddr_in6*>(&a.ss);
            // ::ffff:a.b.c.d is IPv4 on the wire, which -6 rules out.
            if (family == AF_INET6 && IN6_IS_ADDR_V4MAPPED(&s6->sin6_addr)) continue;
            // The kernel ignores the scope of anything but link-local and
            // multicast addresses; drop it so equal addresses compare equal
            // (listen overlap check, re-resolve change detection).
            if (!IN6_IS_ADDR_LINKLOCAL(&s6->sin6_addr) && !IN6_IS_ADDR_MULTICAST(&s6->sin6_addr))
                s6->sin6_scope_id = 0;
        }
        if (std::find(out.begin(), out.end(), a) == out.end()) out.push_back(a);
    }
    freeaddrinfo(res);
    return 0;
}

// 1-65535, digits only.
static void check_port(const std::string& port, const std::string& spec) {
    if (port.empty() || port.size() > 5 ||
        port.find_first_not_of("0123456789") != std::string::npos)
        die("invalid port in '" + spec + "'");
    long p = strtol(port.c_str(), nullptr, 10);
    if (p < 1 || p > 65535) die("invalid port in '" + spec + "'");
}

static void resolve_listen(Rule& r, const Options& opt) {
    std::string host, port, err;
    if (!split_host_port(r.from, host, port, err)) die(err);
    check_port(port, r.from);

    if (host.empty()) {
        SockAddr a;
        if (opt.family == Family::V4 ||
            (opt.family == Family::Any && !dual_stack_available())) {
            auto* s = reinterpret_cast<sockaddr_in*>(&a.ss);
            s->sin_family = AF_INET;
            s->sin_port = htons(static_cast<uint16_t>(atoi(port.c_str())));
            s->sin_addr.s_addr = htonl(INADDR_ANY);
            a.len = sizeof(*s);
            r.listen.push_back({a, -1});
        } else {
            auto* s = reinterpret_cast<sockaddr_in6*>(&a.ss);
            s->sin6_family = AF_INET6;
            s->sin6_port = htons(static_cast<uint16_t>(atoi(port.c_str())));
            s->sin6_addr = in6addr_any;
            a.len = sizeof(*s);
            r.listen.push_back({a, opt.family == Family::V6 ? 1 : 0});
        }
        return;
    }

    std::vector<SockAddr> addrs;
    int rc = lookup(host, port, ai_family(opt.family), true, addrs);
    if (rc != 0) die("cannot resolve listen address '" + r.from + "': " + gai_strerror(rc));
    if (addrs.empty()) die("no usable listen address for '" + r.from + "'");
    // An explicit IPv6 address (including [::]) means IPv6 only, so that
    // "[::]:P" and "0.0.0.0:P" can be separate rules.
    for (auto& a : addrs) r.listen.push_back({a, a.family() == AF_INET6 ? 1 : -1});
}

std::shared_ptr<const AddrList> resolve_target(const Rule& r, const Options& opt,
                                               std::string& err) {
    auto list = std::make_shared<AddrList>();
    auto& addrs = list->addrs;
    for (const auto& t : r.to_list) {
        const std::size_t first = addrs.size();
        int rc = lookup(t.host, t.port, ai_family(opt.family), false, addrs);
        if (rc != 0) {
            err = "cannot resolve '" + t.host + "': " + gai_strerror(rc);
            return nullptr;
        }
        // Reorder within this target only: failover targets stay in order.
        if (opt.prefer) {
            int fam = opt.prefer == 4 ? AF_INET : AF_INET6;
            std::stable_partition(addrs.begin() + static_cast<std::ptrdiff_t>(first), addrs.end(),
                                  [fam](const SockAddr& a) { return a.family() == fam; });
        }
    }
    if (addrs.empty()) {
        err = "no usable address for '" + r.to + "'";
        return nullptr;
    }
    return list;
}

void parse_args(int argc, char** argv, Options& opt, std::vector<std::unique_ptr<Rule>>& rules) {
    enum {
        O_NOAFF = 256, O_PIPE, O_NOSPLICE, O_BUF, O_IDLE, O_CONN, O_KA, O_SND, O_RCV,
        O_NONODELAY, O_TFO, O_MAX, O_P4, O_P6, O_RESOLVE, O_STALL, O_UTO, O_LOWAT,
    };
    static const option longopts[] = {
        {"from", required_argument, nullptr, 'f'},
        {"to", required_argument, nullptr, 't'},
        {"threads", required_argument, nullptr, 'n'},
        {"no-affinity", no_argument, nullptr, O_NOAFF},
        {"pipe-size", required_argument, nullptr, O_PIPE},
        {"no-splice", no_argument, nullptr, O_NOSPLICE},
        {"buffer-size", required_argument, nullptr, O_BUF},
        {"idle-timeout", required_argument, nullptr, O_IDLE},
        {"stall-timeout", required_argument, nullptr, O_STALL},
        {"connect-timeout", required_argument, nullptr, O_CONN},
        {"keepalive", required_argument, nullptr, O_KA},
        {"user-timeout", required_argument, nullptr, O_UTO},
        {"notsent-lowat", required_argument, nullptr, O_LOWAT},
        {"sndbuf", required_argument, nullptr, O_SND},
        {"rcvbuf", required_argument, nullptr, O_RCV},
        {"no-nodelay", no_argument, nullptr, O_NONODELAY},
        {"fastopen", no_argument, nullptr, O_TFO},
        {"max-conns", required_argument, nullptr, O_MAX},
        {"ipv4-only", no_argument, nullptr, '4'},
        {"ipv6-only", no_argument, nullptr, '6'},
        {"prefer-ipv4", no_argument, nullptr, O_P4},
        {"prefer-ipv6", no_argument, nullptr, O_P6},
        {"resolve-interval", required_argument, nullptr, O_RESOLVE},
        {"verbose", no_argument, nullptr, 'v'},
        {"help", no_argument, nullptr, 'h'},
        {nullptr, 0, nullptr, 0},
    };

    int c;
    while ((c = getopt_long(argc, argv, "f:t:n:46vh", longopts, nullptr)) != -1) {
        switch (c) {
            case 'f': {
                auto r = std::make_unique<Rule>();
                r->from = optarg;
                rules.push_back(std::move(r));
                break;
            }
            case 't':
                if (rules.empty() || !rules.back()->to.empty())
                    die("--to must follow a --from");
                rules.back()->to = optarg;
                break;
            case 'n': opt.threads = static_cast<int>(parse_num("threads", optarg, false, kMaxThreads)); break;
            case O_NOAFF: opt.pin = false; break;
            case O_PIPE: opt.pipe_size = parse_num("pipe-size", optarg, true, kMaxBytes); break;
            case O_NOSPLICE: opt.use_splice = false; break;
            case O_BUF: opt.buf_size = parse_num("buffer-size", optarg, true, kMaxBytes); break;
            case O_IDLE: opt.idle_timeout = static_cast<int>(parse_num("idle-timeout", optarg, false, INT_MAX)); break;
            case O_STALL: opt.stall_timeout = static_cast<int>(parse_num("stall-timeout", optarg, false, INT_MAX)); break;
            case O_CONN: opt.connect_timeout = static_cast<int>(parse_num("connect-timeout", optarg, false, INT_MAX)); break;
            case O_KA: opt.keepalive = static_cast<int>(parse_num("keepalive", optarg, false, kMaxKeepIdle)); break;
            case O_UTO: opt.user_timeout = static_cast<int>(parse_num("user-timeout", optarg, false, kMaxUserTimeout)); break;
            case O_LOWAT: opt.notsent_lowat = static_cast<int>(parse_num("notsent-lowat", optarg, true, kMaxBytes)); break;
            case O_SND: opt.sndbuf = static_cast<int>(parse_num("sndbuf", optarg, true, kMaxBytes)); break;
            case O_RCV: opt.rcvbuf = static_cast<int>(parse_num("rcvbuf", optarg, true, kMaxBytes)); break;
            case O_NONODELAY: opt.nodelay = false; break;
            case O_TFO: opt.fastopen = true; break;
            case O_MAX: opt.max_conns = parse_num("max-conns", optarg, false, LLONG_MAX); break;
            case '4': opt.family = Family::V4; break;
            case '6': opt.family = Family::V6; break;
            case O_P4: opt.prefer = 4; break;
            case O_P6: opt.prefer = 6; break;
            case O_RESOLVE: opt.resolve_interval = static_cast<int>(parse_num("resolve-interval", optarg, false, INT_MAX)); break;
            case 'v': ++opt.verbose; break;
            case 'h': usage(stdout); exit(0);
            default: usage(stderr); exit(2);
        }
    }
    if (optind < argc) die(std::string("unexpected argument: ") + argv[optind]);
    if (rules.empty()) {
        usage(stderr);
        exit(2);
    }
    if (opt.connect_timeout <= 0) die("--connect-timeout must be > 0");
    if (opt.pipe_size < 4096) die("--pipe-size must be at least 4096");
    if (opt.buf_size < 1024) die("--buffer-size must be at least 1024");
    if (opt.stall_timeout < 0) opt.stall_timeout = opt.idle_timeout;

    for (auto& r : rules) {
        if (r->to.empty()) die("--from " + r->from + " has no --to");
        std::size_t start = 0;
        for (;;) {
            std::size_t comma = r->to.find(',', start);
            std::string spec = r->to.substr(start, comma == std::string::npos ? comma : comma - start);
            Rule::Target t;
            std::string err;
            if (!split_host_port(spec, t.host, t.port, err)) die(err);
            if (t.host.empty()) die("target needs a host: '" + spec + "'");
            check_port(t.port, spec);
            r->to_list.push_back(std::move(t));
            if (comma == std::string::npos) break;
            start = comma + 1;
        }
        resolve_listen(*r, opt);
    }
}

}  // namespace tr
