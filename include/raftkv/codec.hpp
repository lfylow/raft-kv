#pragma once

#include "raftkv/raft.hpp"
#include <stdexcept>
#include <string_view>

namespace raftkv {
struct Invalid : std::runtime_error {
    Invalid() : std::runtime_error("invalid or corrupt raft-kv record") {}
};
struct Writer {
    std::string data;
    void number(Number n);
    void bytes(std::string_view value);
    void entries(const std::vector<Entry>& log, size_t start);
};
struct Reader {
    std::string_view data;
    Number number();
    std::string bytes(size_t limit);
    std::vector<Entry> entries(Number count_limit, Number prior, Number term);
    void finish() const {
        if (!data.empty()) throw Invalid();
    }
};
struct Cluster {
    Number port, size, id;
    uint16_t client(Number n) const { return port + n - 1; }
    uint16_t peer(Number n) const { return port + size + n - 1; }
    void validate() const;
};
constexpr size_t max_rpc = max_snapshot + 256;
Number parse_number(std::string_view text);
uint32_t crc(std::string_view data);
std::string encode(const Message& m, Cluster c);
Message decode(std::string_view frame, Cluster c);
} // namespace raftkv
