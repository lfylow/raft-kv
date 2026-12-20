#pragma once

#include "raftkv/kv/store.hpp"
#include <cstdint>
#include <random>
#include <vector>

namespace raftkv {
using Number = uint64_t;
constexpr size_t max_command = 8192, max_snapshot = 2 << 20, batch = 16;
struct Entry {
    Number term;
    std::string command;
};
struct State {
    Number term = 0, vote = 0, commit = 0, base = 0;
    std::string snapshot;
    std::vector<Entry> log{{0, {}}}; // log[0] anchors the compacted prefix.
    Number last() const { return base + log.size() - 1; }
    Number term_at(Number i) const { return log.at(i - base).term; }
};

enum class Kind : uint8_t { Vote, Granted, Denied, Append, Ack, Reject, Install };
struct Message {
    Kind kind;
    Number from, to, term, index = 0, prior = 0, commit = 0;
    std::vector<Entry> entries{};
    std::string snapshot{};
};
struct Result {
    Number term, index;
    std::string reply;
};
enum class Role : uint8_t { Follower, Candidate, Leader };

bool valid_command(const std::string& command);

class Node {
public:
    Node(Number id, Number size, unsigned seed, State state = {}, Number threshold = 256);
    void tick(); // 10 ms of logical time
    void receive(const Message& m);
    bool propose(const std::string& command);
    std::string local(const std::string& key) const;
    const State& state() const { return s; }
    Role role() const { return rank; }
    Number leader() const { return primary; }
    Number applied() const { return executed; }
    Number matched(Number peer) const { return match.at(peer); }

    // The driver must persist state() before publishing either output.
    std::vector<Message> out;
    std::vector<Result> results;

private:
    State s;
    kv::KvStore store;
    const Number id, size, threshold;
    Number primary = 0, executed = 0;
    Role rank = Role::Follower;
    std::mt19937 rng;
    int remaining;
    std::vector<Number> match, next;
    std::vector<bool> votes;
    void reset();
    void elect();
    void check_votes();
    void replicate(Number peer);
    void broadcast();
    void advance();
    void apply();
    void append(const Message& m);
};
} // namespace raftkv
