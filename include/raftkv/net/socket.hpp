#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <unistd.h>
#include <utility>

namespace raftkv::net {
class Fd {
public:
    Fd() = default;
    explicit Fd(int fd) : fd_(fd) {}
    ~Fd() {
        if (valid()) ::close(fd_);
    }
    Fd(Fd&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
    Fd& operator=(Fd&& other) noexcept {
        std::swap(fd_, other.fd_);
        return *this;
    }
    int fd() const { return fd_; }
    bool valid() const { return fd_ >= 0; }

private:
    int fd_ = -1;
};

Fd listen_on(uint16_t port);
Fd dial(uint16_t port);
Fd connect_to(const std::string& host, uint16_t port);
bool send_message(const Fd& sock, const std::string& payload);
std::optional<std::string> recv_message(const Fd& sock);
} // namespace raftkv::net
