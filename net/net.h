// Thin POSIX socket wrappers: UDP multicast/unicast, TCP server/client, non-blocking helpers.
// DD-53: a "feed address" that is not in 224.0.0.0/4 is treated as unicast, so the same
// MoldUDP64 code runs over unicast where multicast is not routed (CI, some VMs).
#pragma once
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <span>
#include <stdexcept>
#include <string>
#include <vector>

namespace ttt::net {

struct Addr {
    sockaddr_in sa{};
    static Addr make(const std::string& ip, uint16_t port) {
        Addr a; a.sa.sin_family = AF_INET; a.sa.sin_port = htons(port);
        if (inet_pton(AF_INET, ip.c_str(), &a.sa.sin_addr) != 1) throw std::runtime_error("bad ip: " + ip);
        return a;
    }
    // "ip:port"
    static Addr parse(const std::string& s) {
        auto c = s.rfind(':');
        if (c == std::string::npos) throw std::runtime_error("bad addr (want ip:port): " + s);
        return make(s.substr(0, c), uint16_t(std::stoi(s.substr(c + 1))));
    }
    std::string ip() const { char b[32]; inet_ntop(AF_INET, &sa.sin_addr, b, sizeof b); return b; }
    uint16_t port() const { return ntohs(sa.sin_port); }
    std::string str() const { return ip() + ":" + std::to_string(port()); }
    bool is_multicast() const { return (ntohl(sa.sin_addr.s_addr) >> 28) == 0xE; }
    uint64_t key() const { return (uint64_t(sa.sin_addr.s_addr) << 16) | sa.sin_port; }
    const sockaddr* ptr() const { return reinterpret_cast<const sockaddr*>(&sa); }
};

inline void die(const char* what) {
    std::fprintf(stderr, "%s: %s\n", what, std::strerror(errno));
    throw std::runtime_error(what);
}
inline void set_nonblock(int fd) {
    int fl = fcntl(fd, F_GETFL, 0);
    if (fl < 0 || fcntl(fd, F_SETFL, fl | O_NONBLOCK) < 0) die("fcntl O_NONBLOCK");
}
inline void set_int_opt(int fd, int level, int opt, int v) { setsockopt(fd, level, opt, &v, sizeof v); }
inline int get_int_opt(int fd, int level, int opt) { int v = 0; socklen_t l = sizeof v; getsockopt(fd, level, opt, &v, &l); return v; }

// UDP socket for sending (multicast or unicast). `iface` selects the multicast interface.
inline int udp_sender(const std::string& iface, int ttl = 1, bool loop = true, int sndbuf = 4 << 20) {
    int fd = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0);
    if (fd < 0) die("socket udp");
    in_addr ifa{}; inet_pton(AF_INET, iface.c_str(), &ifa);
    if (setsockopt(fd, IPPROTO_IP, IP_MULTICAST_IF, &ifa, sizeof ifa) < 0) die("IP_MULTICAST_IF");
    unsigned char t = uint8_t(ttl), l = loop ? 1 : 0;
    setsockopt(fd, IPPROTO_IP, IP_MULTICAST_TTL, &t, sizeof t);
    setsockopt(fd, IPPROTO_IP, IP_MULTICAST_LOOP, &l, sizeof l);
    set_int_opt(fd, SOL_SOCKET, SO_SNDBUF, sndbuf);
    return fd;
}

// Bound UDP socket (unicast). port 0 = ephemeral.
inline int udp_bind(const std::string& ip, uint16_t port, int rcvbuf = 4 << 20) {
    int fd = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0);
    if (fd < 0) die("socket udp");
    set_int_opt(fd, SOL_SOCKET, SO_REUSEADDR, 1);
    set_int_opt(fd, SOL_SOCKET, SO_RCVBUF, rcvbuf);
    Addr a = Addr::make(ip, port);
    if (bind(fd, a.ptr(), sizeof a.sa) < 0) die("bind udp");
    return fd;
}

// Feed receiver: joins the group if `a` is multicast, else binds the unicast address.
inline int udp_feed_receiver(const Addr& a, const std::string& iface, int rcvbuf = 8 << 20, bool timestamps = true) {
    int fd = socket(AF_INET, SOCK_DGRAM | SOCK_NONBLOCK, 0);
    if (fd < 0) die("socket udp");
    set_int_opt(fd, SOL_SOCKET, SO_REUSEADDR, 1);
    set_int_opt(fd, SOL_SOCKET, SO_REUSEPORT, 1);
    set_int_opt(fd, SOL_SOCKET, SO_RCVBUF, rcvbuf);
    if (timestamps) set_int_opt(fd, SOL_SOCKET, SO_TIMESTAMPNS, 1);
    if (bind(fd, a.ptr(), sizeof a.sa) < 0) die("bind feed");
    if (a.is_multicast()) {
        ip_mreq m{}; m.imr_multiaddr = a.sa.sin_addr;
        inet_pton(AF_INET, iface.c_str(), &m.imr_interface);
        if (setsockopt(fd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &m, sizeof m) < 0) die("IP_ADD_MEMBERSHIP");
    }
    return fd;
}

inline int tcp_listen(const Addr& a, int backlog = 128) {
    int fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
    if (fd < 0) die("socket tcp");
    set_int_opt(fd, SOL_SOCKET, SO_REUSEADDR, 1);
    if (bind(fd, a.ptr(), sizeof a.sa) < 0) die("bind tcp");
    if (listen(fd, backlog) < 0) die("listen");
    return fd;
}

// Starts a non-blocking connect. Returns fd (connect may still be in progress) or -1.
inline int tcp_connect(const Addr& a, bool nonblocking = true) {
    int fd = socket(AF_INET, SOCK_STREAM | (nonblocking ? SOCK_NONBLOCK : 0), 0);
    if (fd < 0) return -1;
    set_int_opt(fd, IPPROTO_TCP, TCP_NODELAY, 1);
    int r = connect(fd, a.ptr(), sizeof a.sa);
    if (r < 0 && errno != EINPROGRESS) { close(fd); return -1; }
    return fd;
}
// For a non-blocking connect: 1 = connected, 0 = in progress, -1 = failed.
inline int tcp_connect_status(int fd) {
    int err = get_int_opt(fd, SOL_SOCKET, SO_ERROR);
    if (err == 0) {
        sockaddr_in peer{}; socklen_t l = sizeof peer;
        return getpeername(fd, reinterpret_cast<sockaddr*>(&peer), &l) == 0 ? 1 : 0;
    }
    return (err == EINPROGRESS || err == EALREADY) ? 0 : -1;
}

// Sends one datagram to every destination (one for multicast; a list for the unicast fallback).
class FeedSender {
public:
    FeedSender() = default;
    void init(const std::vector<std::string>& dests, const std::string& iface, int ttl = 1) {
        fd_ = udp_sender(iface, ttl, true);
        for (auto& d : dests) dests_.push_back(Addr::parse(d));
    }
    // Returns number of failed sends (EAGAIN etc.).
    int send(std::span<const uint8_t> p) {
        int fails = 0;
        for (auto& d : dests_)
            if (sendto(fd_, p.data(), p.size(), 0, d.ptr(), sizeof d.sa) < 0) ++fails;
        return fails;
    }
    int fd() const { return fd_; }
    const std::vector<Addr>& dests() const { return dests_; }

private:
    int fd_ = -1;
    std::vector<Addr> dests_;
};

// Growable output buffer for a non-blocking TCP connection (exchange side).
struct OutBuf {
    std::vector<uint8_t> buf;
    size_t off = 0;
    size_t pending() const { return buf.size() - off; }
    void append(const uint8_t* p, size_t n) { buf.insert(buf.end(), p, p + n); }
    // Returns false on a fatal error.
    bool flush(int fd) {
        while (off < buf.size()) {
            ssize_t n = ::send(fd, buf.data() + off, buf.size() - off, MSG_NOSIGNAL);
            if (n > 0) { off += size_t(n); continue; }
            if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
            if (n < 0 && errno == EINTR) continue;
            return false;
        }
        if (off == buf.size()) { buf.clear(); off = 0; }
        else if (off > (1u << 20)) { buf.erase(buf.begin(), buf.begin() + long(off)); off = 0; }
        return true;
    }
};

}  // namespace ttt::net
