#include "raftkv/raft.hpp"
#include "raftkv/codec.hpp"
#include <algorithm>
#include <limits>

namespace raftkv {

bool valid_command(const std::string& c) {
    if (c.size() <= 4 || c.size() > max_command || c[4] == ' ' ||
        c.find_first_of("\r\n\t\0", 0, 4) != std::string::npos)
        return false;
    bool value = c.find(' ', 4) != std::string::npos;
    return value ? c.compare(0, 4, "SET ") == 0
                 : c.compare(0, 4, "DEL ") == 0 || c.compare(0, 4, "GET ") == 0;
}

Node::Node(Number id, Number size, unsigned seed, State state, Number threshold)
    : s(std::move(state)), id(id), size(size), threshold(threshold), executed(s.base), rng(seed),
      now(rng()) { // A random origin keeps replies from before a restart out of new campaigns.
    Cluster{1, size, id}.validate();
    if (!threshold || threshold > 512 || s.base > s.commit || s.commit > s.last()) throw Invalid();
    match.resize(size + 1);
    next.resize(size + 1);
    contact.resize(size + 1);
    votes.resize(size + 1);
    reset();
    store.restore(s.snapshot);
    apply();
}

void Node::reset() {
    remaining = std::uniform_int_distribution<int>(election_min, election_max)(rng);
}

void Node::step_down() {
    if (rank == Role::Leader) reset();
    rank = Role::Follower;
    primary = 0;
}

bool Node::quorum() const {
    auto recent = [this](Number t) { return now - t < election_max; };
    return std::count_if(contact.begin() + 1, contact.end(), recent) > int(size / 2);
}

void Node::tick() {
    contact[id] = ++now;
    // Checked on every tick, so proposals that restart the heartbeat timer cannot postpone it.
    if (rank == Role::Leader && !quorum()) step_down();
    if (--remaining > 0) return;
    if (rank == Role::Leader)
        broadcast();
    else
        campaign(Role::PreCandidate);
}

void Node::campaign(Role phase) {
    if (s.term == std::numeric_limits<Number>::max()) throw Invalid();
    rank = phase;
    primary = 0;
    reset();
    std::fill(votes.begin(), votes.end(), false);
    votes[id] = true;
    // Both phases ask about the next term. Only a real election enters it.
    Message m{Kind::PreVote, id, 0, s.term + 1, s.last(), s.log.back().term};
    m.stamp = round = now;
    if (phase == Role::Candidate) {
        m.kind = Kind::Vote;
        s.term = m.term;
        s.vote = id;
    }
    for (m.to = 1; m.to <= size; ++m.to)
        if (m.to != id) out.push_back(m);
    check_votes();
}

void Node::check_votes() {
    if (std::count(votes.begin(), votes.end(), true) <= int(size / 2)) return;
    if (rank == Role::PreCandidate) return campaign(Role::Candidate);
    rank = Role::Leader;
    primary = id;
    std::fill(contact.begin(), contact.end(), now); // Allow one full window to answer.
    std::fill(match.begin(), match.end(), 0);
    std::fill(next.begin(), next.end(), s.last() + 1);
    // Establish a current-term commit even if there is no client traffic.
    s.log.push_back({s.term, {}});
    advance();
    broadcast();
}

bool Node::propose(const std::string& command) {
    if (rank != Role::Leader || !valid_command(command) || s.last() - s.commit >= 128) return false;
    s.log.push_back({s.term, command});
    advance();
    broadcast();
    return true;
}

void Node::broadcast() {
    remaining = heartbeat;
    for (Number p = 1; p <= size; ++p)
        if (p != id) replicate(p);
}

void Node::replicate(Number peer) {
    Number n = next[peer];
    if (n <= s.base) {
        out.push_back(
            {Kind::Install, id, peer, s.term, s.base, s.term_at(s.base), 0, {}, s.snapshot, now});
        return;
    }
    Message m{Kind::Append, id, peer, s.term, n - 1, s.term_at(n - 1), s.commit};
    auto start = s.log.begin() + (n - s.base);
    m.stamp = now;
    m.entries.assign(start, start + std::min<size_t>(batch, s.log.end() - start));
    out.push_back(std::move(m));
}

void Node::advance() {
    match[id] = s.last();
    auto sorted = match;
    std::sort(sorted.begin() + 1, sorted.end());
    Number majority = sorted[size - size / 2];
    if (majority > s.commit && s.term_at(majority) == s.term) {
        s.commit = majority;
        apply();
    }
}

std::string Node::local(const std::string& key) const {
    auto value = store.get(key);
    return value ? "VALUE " + *value : "NIL";
}

void Node::apply() {
    while (executed < s.commit) {
        const auto& e = s.log.at(++executed - s.base);
        const auto& c = e.command;
        if (c.empty()) continue;
        auto sep = c.find(' ', 4);
        auto key = c.substr(4, sep - 4);
        std::string reply;
        if (c[0] == 'S')
            reply = store.set(key, c.substr(sep + 1)) ? "OK" : "ERR full";
        else if (c[0] == 'D')
            reply = store.del(key) ? "OK" : "NIL";
        else if (rank == Role::Leader)
            reply = local(key);
        if (rank == Role::Leader && e.term == s.term)
            results.push_back({e.term, executed, std::move(reply)});
    }
    if (executed - s.base >= threshold) {
        s.snapshot = store.snapshot();
        s.log.erase(s.log.begin(), s.log.begin() + (executed - s.base));
        s.log.front().command.clear();
        s.base = executed;
    }
}

void Node::reply(const Message& m, Kind kind, Number index, Number hint) {
    out.push_back({kind, id, m.from, s.term, index, 0, hint, {}, {}, m.stamp});
}

void Node::append(const Message& m) {
    if (m.kind == Kind::Install) {
        if (m.index > s.commit) {
            try {
                store.restore(m.snapshot);
            } catch (const Invalid&) {
                return reply(m, Kind::Reject, m.index);
            }
            if (m.index <= s.last() && s.term_at(m.index) == m.prior)
                s.log.erase(s.log.begin(), s.log.begin() + (m.index - s.base));
            else
                s.log.resize(1);
            s.log.front() = {m.prior, {}};
            s.base = s.commit = executed = m.index;
            s.snapshot = m.snapshot;
        }
        return reply(m, Kind::Ack, m.index);
    }
    if (m.index < s.base || m.index > s.last() || s.term_at(m.index) != m.prior)
        return reply(m, Kind::Reject, m.index, s.base);
    Number i = m.index;
    for (const auto& entry : m.entries) {
        ++i;
        if (i <= s.last()) {
            if (s.term_at(i) == entry.term) {
                if (s.log[i - s.base].command != entry.command) throw Invalid();
                continue;
            }
            if (i <= s.commit) throw Invalid();
            s.log.resize(i - s.base);
        }
        s.log.push_back(entry);
    }
    // A short batch or heartbeat proves nothing about the follower's remaining suffix.
    s.commit = std::max(s.commit, std::min(i, m.commit));
    apply();
    reply(m, Kind::Ack, i);
}

void Node::receive(const Message& m) {
    Number p = m.from;
    if (m.to != id || !p || p > size || p == id) return;
    bool fresh = std::make_pair(m.prior, m.index) >= std::make_pair(s.log.back().term, s.last());
    if (m.kind == Kind::PreVote) {
        // Nobody has entered the prospective term yet, so neither adopt it nor record a vote.
        // A leader is always in contact with itself and refuses too.
        bool led = primary && now - contact[primary] < election_min;
        return reply(m, m.term > s.term && fresh && !led ? Kind::PreGranted : Kind::Denied);
    }
    if (m.term > s.term) {
        step_down();
        s.term = m.term;
        s.vote = 0;
    }
    if (m.kind == Kind::Vote) {
        bool grant = m.term == s.term && (!s.vote || s.vote == p) && fresh;
        if (grant) {
            rank = Role::Follower; // Abandon a pre-vote that would disrupt this candidate.
            s.vote = p;
            reset();
        }
        reply(m, grant ? Kind::Granted : Kind::Denied);
    } else if (m.kind == Kind::Append || m.kind == Kind::Install) {
        if (m.term < s.term) return reply(m, Kind::Reject, m.index);
        rank = Role::Follower;
        primary = p;
        contact[p] = now;
        reset();
        append(m);
    } else if ((rank == Role::PreCandidate && m.kind == Kind::PreGranted && m.stamp == round) ||
               (rank == Role::Candidate && m.kind == Kind::Granted && m.term == s.term)) {
        votes[p] = true;
        check_votes();
    } else if (rank == Role::Leader && m.term == s.term) {
        // Credit the time of the request. A late or repeated reply proves nothing newer.
        contact[p] = std::max(contact[p], m.stamp);
        if (m.kind == Kind::Ack && m.index >= match[p] && m.index <= s.last()) {
            match[p] = m.index;
            next[p] = m.index + 1;
            advance();
            if (next[p] <= s.last()) replicate(p);
        } else if (m.kind == Kind::Reject && m.index == next[p] - 1) {
            // A lost ACK can leave our probe behind the follower's snapshot.
            // Its boundary is a hint only. The next Append must still prove the term.
            if (m.commit > m.index && m.commit <= s.last())
                next[p] = m.commit + 1;
            else if (m.index > match[p])
                --next[p];
            else
                return;
            replicate(p);
        }
    }
}
} // namespace raftkv
