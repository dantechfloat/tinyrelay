// Socket helpers: family-agnostic addresses, listeners, outbound connects.
#pragma once

#include <netinet/in.h>
#include <sys/socket.h>

#include <string>

namespace tr {

struct Options;

struct SockAddr {
    sockaddr_storage ss{};
    socklen_t len = 0;

    int family() const { return ss.ss_family; }
    const sockaddr* sa() const { return reinterpret_cast<const sockaddr*>(&ss); }
    sockaddr* sa() { return reinterpret_cast<sockaddr*>(&ss); }
    bool operator==(const SockAddr& o) const;
    // "1.2.3.4:80" or "[2001:db8::1]:80" (with %scope when present).
    std::string str() const;
};

// 0.0.0.0 on the same port as `a` (either family).
SockAddr ipv4_any(const SockAddr& a);

// Splits "host:port", "[v6]:port" or ":port". Host comes back empty only
// for ":port"; "[]:port" is an error.
bool split_host_port(const std::string& in, std::string& host, std::string& port,
                     std::string& err);

// Creates a non-blocking SO_REUSEPORT listener bound to `addr`.
// v6only: -1 leave kernel default, 0 dual-stack, 1 IPv6 only.
// Returns fd, or -errno.
int make_listener(const SockAddr& addr, int v6only, const Options& opt);

// Per-connection socket options shared by accepted and outbound sockets.
void tune_socket(int fd, const Options& opt);

// Starts a non-blocking connect. Returns fd (>= 0) with *in_progress set,
// or -errno on immediate failure.
int start_connect(const SockAddr& addr, const Options& opt, bool* in_progress);

// Makes the next close() send RST instead of FIN.
void set_abortive_close(int fd);

}  // namespace tr
