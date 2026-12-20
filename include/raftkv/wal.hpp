#pragma once

#include "raftkv/codec.hpp"
#include "raftkv/net/socket.hpp"
#include <filesystem>

namespace raftkv {
class Wal {
public:
    Wal(const std::filesystem::path& path, Cluster cluster);
    State recover();
    void sync(const State& s);

private:
    Cluster cluster;
    net::Fd dir, file;
    Number term = 0, vote = 0, commit = 0, base = 0, last = 0, last_term = 0;
    size_t records = 0;
    void remember(const State& s);
};
} // namespace raftkv
