// Sends one text command to a UDP control port and prints the reply.
//   ctl 127.0.0.1:30900 status
//   ctl 127.0.0.1:30901 drop 0.05
#include <poll.h>

#include <cstdio>
#include <string>

#include "net/net.h"

int main(int argc, char** argv) {
    if (argc < 3) { std::fprintf(stderr, "usage: ctl <ip:port> <command...>\n"); return 2; }
    auto to = ttt::net::Addr::parse(argv[1]);
    std::string cmd;
    for (int i = 2; i < argc; ++i) { if (i > 2) cmd += ' '; cmd += argv[i]; }
    int fd = ttt::net::udp_bind("127.0.0.1", 0);
    sendto(fd, cmd.data(), cmd.size(), 0, to.ptr(), sizeof to.sa);
    pollfd p{fd, POLLIN, 0};
    int timeout_ms = 2000;
    if (poll(&p, 1, timeout_ms) <= 0) { std::fprintf(stderr, "no reply from %s\n", argv[1]); return 1; }
    static char buf[65536];
    ssize_t n = recv(fd, buf, sizeof buf - 1, 0);
    if (n < 0) return 1;
    buf[n] = 0;
    std::fputs(buf, stdout);
    if (n > 0 && buf[n - 1] != '\n') std::fputc('\n', stdout);
    return 0;
}
