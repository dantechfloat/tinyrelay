#include "net.hpp"

#include "config.hpp"

#include <arpa/inet.h>
#include <errno.h>
#include <net/if.h>
#include <netinet/tcp.h>
#include <string.h>
#include <unistd.h>

namespace tr {

bool SockAddr::operator==(const SockAddr& o) const {
    return len == o.len && memcmp(&ss, &o.ss, len) == 0;
}

std::string SockAddr::str() const {
    char host[INET6_ADDRSTRLEN + IF_NAMESIZE + 2] = "?";
    unsigned port = 0;
    if (family() == AF_INET) {
        auto* a = reinterpret_cast<const sockaddr_in*>(&ss);
        inet_ntop(AF_INET, &a->sin_addr, host, sizeof(host));
        port = ntohs(a->sin_port);
        return std::string(host) + ":" + std::to_string(port);
    }
    if (family() == AF_INET6) {
        auto* a = reinterpret_cast<const sockaddr_in6*>(&ss);
        inet_ntop(AF_INET6, &a->sin6_addr, host, sizeof(host));
        port = ntohs(a->sin6_port);
        std::string h(host);
        char ifname[IF_NAMESIZE];
        if (a->sin6_scope_id != 0) {
            if (if_indextoname(a->sin6_scope_id, ifname))
                h += std::string("%") + ifname;
            else
                h += "%" + std::to_string(a->sin6_scope_id);
        }
        return "[" + h + "]:" + std::to_string(port);
    }
    return "?";
}

SockAddr ipv4_any(const SockAddr& a) {
    SockAddr out;
    auto* s = reinterpret_cast<sockaddr_in*>(&out.ss);
    s->sin_family = AF_INET;
    s->sin_port = a.family() == AF_INET6 ? reinterpret_cast<const sockaddr_in6*>(&a.ss)->sin6_port
                                         : reinterpret_cast<const sockaddr_in*>(&a.ss)->sin_port;
    s->sin_addr.s_addr = htonl(INADDR_ANY);
    out.len = sizeof(*s);
    return out;
}

bool split_host_port(const std::string& in, std::string& host, std::string& port,
                     std::string& err) {
    if (!in.empty() && in[0] == '[') {
        auto close = in.find(']');
        if (close == std::string::npos || close + 1 >= in.size() || in[close + 1] != ':') {
            err = "expected [ipv6]:port in '" + in + "'";
            return false;
        }
        host = in.substr(1, close - 1);
        port = in.substr(close + 2);
        // "[]" is not the wildcard; ":PORT" and "[::]:PORT" are.
        if (host.empty()) {
            err = "empty address in '" + in + "'";
            return false;
        }
    } else {
        auto colon = in.rfind(':');
        if (colon == std::string::npos) {
            err = "missing port in '" + in + "'";
            return false;
        }
        host = in.substr(0, colon);
        port = in.substr(colon + 1);
        if (host.find(':') != std::string::npos) {
            err = "IPv6 literal must be bracketed: '" + in + "'";
            return false;
        }
    }
    if (port.empty()) {
        err = "missing port in '" + in + "'";
        return false;
    }
    return true;
}

static void setint(int fd, int level, int name, int v) {
    setsockopt(fd, level, name, &v, sizeof(v));
}

int make_listener(const SockAddr& addr, int v6only, const Options& opt) {
    int fd = socket(addr.family(), SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) return -errno;
    setint(fd, SOL_SOCKET, SO_REUSEADDR, 1);
    setint(fd, SOL_SOCKET, SO_REUSEPORT, 1);
    if (addr.family() == AF_INET6 && v6only >= 0)
        setint(fd, IPPROTO_IPV6, IPV6_V6ONLY, v6only);
    if (opt.fastopen) setint(fd, IPPROTO_TCP, TCP_FASTOPEN, 256);
    // Buffer sizes must be set before listen() to influence the window
    // scale negotiated for accepted sockets.
    if (opt.rcvbuf > 0) setint(fd, SOL_SOCKET, SO_RCVBUF, opt.rcvbuf);
    if (opt.sndbuf > 0) setint(fd, SOL_SOCKET, SO_SNDBUF, opt.sndbuf);
    if (bind(fd, addr.sa(), addr.len) < 0 || listen(fd, 4096) < 0) {
        int e = errno;
        close(fd);
        return -e;
    }
    return fd;
}

void tune_socket(int fd, const Options& opt) {
    if (opt.nodelay) setint(fd, IPPROTO_TCP, TCP_NODELAY, 1);
    if (opt.keepalive > 0) {
        setint(fd, SOL_SOCKET, SO_KEEPALIVE, 1);
        setint(fd, IPPROTO_TCP, TCP_KEEPIDLE, opt.keepalive);
        setint(fd, IPPROTO_TCP, TCP_KEEPINTVL, opt.keepalive < 10 ? opt.keepalive : 10);
        setint(fd, IPPROTO_TCP, TCP_KEEPCNT, 3);
    }
    if (opt.user_timeout > 0) setint(fd, IPPROTO_TCP, TCP_USER_TIMEOUT, opt.user_timeout * 1000);
    // Bounds the bytes parked unsent in the kernel per socket, so a slow or
    // stalled peer pushes back on the other side instead of queueing up to
    // a full autotuned send buffer behind it.
    if (opt.notsent_lowat > 0) setint(fd, IPPROTO_TCP, TCP_NOTSENT_LOWAT, opt.notsent_lowat);
}

int start_connect(const SockAddr& addr, const Options& opt, bool* in_progress) {
    int fd = socket(addr.family(), SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) return -errno;
    tune_socket(fd, opt);
    if (opt.rcvbuf > 0) setint(fd, SOL_SOCKET, SO_RCVBUF, opt.rcvbuf);
    if (opt.sndbuf > 0) setint(fd, SOL_SOCKET, SO_SNDBUF, opt.sndbuf);
    // No TCP_FASTOPEN_CONNECT: it makes connect() report success before any
    // SYN is sent, which stalls protocols where the server speaks first and
    // hides unreachable upstreams from failover and the connect timeout.
    if (connect(fd, addr.sa(), addr.len) == 0) {
        *in_progress = false;
        return fd;
    }
    if (errno == EINPROGRESS) {
        *in_progress = true;
        return fd;
    }
    int e = errno;
    close(fd);
    return -e;
}

void set_abortive_close(int fd) {
    linger l{1, 0};
    setsockopt(fd, SOL_SOCKET, SO_LINGER, &l, sizeof(l));
}

}  // namespace tr
