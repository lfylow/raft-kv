#include "raftkv/net/socket.hpp"
#include "raftkv/raft.hpp"
#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <system_error>

namespace raftkv::net {
namespace {
sockaddr_in loopback(uint16_t port) {
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = htons(port);
    return addr;
}
} // namespace

Fd listen_on(uint16_t port) {
    Fd fd(::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
    int yes = 1;
    auto addr = loopback(port);
    if (!fd.valid() || ::setsockopt(fd.fd(), SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes)) ||
        ::bind(fd.fd(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) ||
        ::listen(fd.fd(), SOMAXCONN))
        throw std::system_error(errno, std::generic_category(),
                                "listen on " + std::to_string(port));
    return fd;
}

Fd dial(uint16_t port) {
    Fd fd(::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
    auto addr = loopback(port);
    if (!fd.valid() || (::connect(fd.fd(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) &&
                        errno != EINPROGRESS))
        return {};
    return fd;
}

Fd connect_to(const std::string& host, uint16_t port) {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    if (::getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &res) != 0) return {};
    Fd fd;
    timeval timeout{4, 0};
    for (auto p = res; p; p = p->ai_next) {
        Fd candidate(::socket(p->ai_family, p->ai_socktype, p->ai_protocol));
        int n = candidate.fd();
        if (n >= 0 && !::setsockopt(n, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) &&
            !::setsockopt(n, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) &&
            !::connect(n, p->ai_addr, p->ai_addrlen)) {
            fd = std::move(candidate);
            break;
        }
    }
    ::freeaddrinfo(res);
    return fd;
}

namespace {

bool write_all(int fd, const char* buf, size_t n) {
    size_t sent = 0;
    while (sent < n) {
        ssize_t r = ::send(fd, buf + sent, n - sent, MSG_NOSIGNAL);
        if (r < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (r == 0) return false;
        sent += static_cast<size_t>(r);
    }
    return true;
}

bool read_all(int fd, char* buf, size_t n) {
    size_t got = 0;
    while (got < n) {
        ssize_t r = ::recv(fd, buf + got, n - got, 0);
        if (r < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (r == 0) return false; // peer closed the connection
        got += static_cast<size_t>(r);
    }
    return true;
}

} // namespace

bool send_message(const Fd& sock, const std::string& payload) {
    if (payload.size() > max_command) return false;
    uint32_t len = htonl(static_cast<uint32_t>(payload.size()));
    if (!write_all(sock.fd(), reinterpret_cast<const char*>(&len), sizeof(len))) return false;
    return write_all(sock.fd(), payload.data(), payload.size());
}

std::optional<std::string> recv_message(const Fd& sock) {
    uint32_t len_be = 0;
    if (!read_all(sock.fd(), reinterpret_cast<char*>(&len_be), sizeof(len_be))) return std::nullopt;
    const uint32_t len = ntohl(len_be);
    if (len > max_command + 16) return std::nullopt;
    std::string payload(len, '\0');
    if (len > 0 && !read_all(sock.fd(), payload.data(), len)) return std::nullopt;
    return payload;
}

} // namespace raftkv::net
