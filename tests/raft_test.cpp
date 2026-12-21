#include "raftkv/codec.hpp"
#include <algorithm>
#include <cstdlib>
#include <gtest/gtest.h>
#include <map>
#include <memory>
#include <set>

using namespace raftkv;

namespace {
// Runs up to the pre-vote and returns its requests.
std::vector<Message> precampaign(Node& n) {
    n.out.clear();
    for (int i = 0; i < election_max && n.role() != Role::PreCandidate; ++i)
        n.tick();
    return std::exchange(n.out, {});
}

Message answer(const Message& m, Kind kind, Number term, Number index = 0) {
    Message r{kind, m.to, m.from, term, index};
    r.stamp = m.stamp;
    return r;
}

void campaign(Node& n) {
    for (auto& m : precampaign(n))
        n.receive(answer(m, Kind::PreGranted, 0));
}

// Wins with a bare majority. The other members have not answered yet.
void win(Node& n) {
    campaign(n);
    auto requests = std::exchange(n.out, {});
    for (size_t i = 0; i < requests.size() / 2; ++i)
        n.receive(answer(requests[i], Kind::Granted, requests[i].term));
}

TEST(Election, SplitVoteDuplicatesAndTermChange) {
    Node a(1, 5, 1), b(2, 5, 1);
    campaign(a);
    campaign(b);
    ASSERT_EQ(a.role(), Role::Candidate);
    a.receive({Kind::Vote, 2, 1, 1});
    EXPECT_EQ(a.out.back().kind, Kind::Denied);
    for (int i = 0; i < 3; i++)
        a.receive({Kind::Granted, 3, 1, 1});
    a.receive({Kind::Granted, 6, 1, 2});
    EXPECT_EQ(a.role(), Role::Candidate);
    a.receive({Kind::Granted, 4, 1, 1});
    EXPECT_EQ(a.role(), Role::Leader);
    b.receive({Kind::Append, 1, 2, 1});
    EXPECT_EQ(b.role(), Role::Follower);
    EXPECT_EQ(b.state().vote, 2u);
    a.receive({Kind::Denied, 3, 1, 2});
    EXPECT_EQ(a.role(), Role::Follower);
    EXPECT_EQ(a.state().vote, 0u);
    a.receive({Kind::Granted, 2, 1, 1});
    EXPECT_EQ(a.state().term, 2u);
}

TEST(Election, StaleLogsDoNotSuppressElection) {
    Node n(1, 3, 42);
    n.receive({Kind::Append, 2, 1, 3, 0, 0, 1, {{3, "SET k v"}}});
    for (int i = 0; i < 70 && n.role() == Role::Follower; ++i) {
        n.receive({Kind::Vote, 3, 1, 4, 500, 2});
        ASSERT_EQ(n.out.back().kind, Kind::Denied);
        n.tick();
    }
    EXPECT_EQ(n.role(), Role::PreCandidate);
    n.receive({Kind::Vote, 3, 1, 6, 1, 4});
    EXPECT_EQ(n.state().vote, 3u);
}

TEST(Log, HeartbeatsValidatePrefixAndNeverCommitUnknownSuffix) {
    Node n(1, 3, 42);
    n.receive({Kind::Append, 2, 1, 2, 0, 0, 1, {{1, "SET a old"}, {2, "DEL a"}}});
    n.receive({Kind::Append, 3, 1, 3, 2, 1, 2});
    EXPECT_EQ(n.out.back().kind, Kind::Reject);
    n.receive({Kind::Append, 3, 1, 3, 1, 1, 2});
    EXPECT_EQ(n.applied(), 1u);
    EXPECT_EQ(n.local("a"), "VALUE old");
    Message m{Kind::Append, 3, 1, 3, 1, 1, 2, {{3, "SET a new"}}};
    n.receive(m);
    n.receive(m);
    n.receive({Kind::Append, 2, 1, 2, 0, 0, 0});
    EXPECT_EQ(n.out.back().kind, Kind::Reject);
    EXPECT_EQ(n.applied(), 2u);
    EXPECT_EQ(n.local("a"), "VALUE new");
    EXPECT_THROW(n.receive((Message{Kind::Append, 3, 1, 3, 0, 0, 1, {{2, "DEL a"}}})), Invalid);
}

TEST(Log, OnlyCurrentTermMajorityAndOrderedResults) {
    Node n(1, 3, 42);
    n.receive({Kind::Append, 2, 1, 1, 0, 0, 0, {{1, "SET k old"}}});
    campaign(n);
    n.receive({Kind::Granted, 2, 1, 2});
    n.receive({Kind::Ack, 2, 1, 2, 1});
    EXPECT_EQ(n.state().commit, 0u);
    ASSERT_TRUE(n.propose("GET k"));
    ASSERT_TRUE(n.propose("DEL k"));
    ASSERT_TRUE(n.propose("GET k"));
    n.receive({Kind::Ack, 2, 1, 1, 5});
    n.receive({Kind::Ack, 2, 1, 2, 6});
    EXPECT_TRUE(n.results.empty());
    n.receive({Kind::Ack, 2, 1, 2, 5});
    n.receive({Kind::Ack, 2, 1, 2, 5});
    n.receive({Kind::Reject, 2, 1, 2, 1});
    n.receive({Kind::Ack, 2, 1, 2, 3});
    EXPECT_EQ(n.matched(2), 5u);
    ASSERT_EQ(n.results.size(), 3u);
    EXPECT_EQ(n.results[0].reply, "VALUE old");
    EXPECT_EQ(n.results[0].index, 3u);
    EXPECT_EQ(n.results[0].term, 2u);
    EXPECT_EQ(n.results[1].reply, "OK");
    EXPECT_EQ(n.results[2].reply, "NIL");
}

TEST(Snapshot, PreserveMatchingTailIgnoreStaleAndDuplicate) {
    Node n(1, 3, 42);
    n.receive({Kind::Append, 2, 1, 2, 0, 0, 0, {{1, "SET a old"}, {2, "SET b tail"}}});
    kv::KvStore store;
    store.set("a", "old");
    Message m{Kind::Install, 3, 1, 3, 1, 1, 0, {}, store.snapshot()};
    n.receive(m);
    n.receive(m);
    EXPECT_EQ(n.state().last(), 2u);
    n.receive({Kind::Append, 3, 1, 3, 2, 2, 2});
    n.receive(m);
    EXPECT_EQ(n.local("b"), "VALUE tail");
    m.index = 3;
    m.snapshot = "broken";
    n.receive(m);
    EXPECT_EQ(n.out.back().kind, Kind::Reject);
    EXPECT_EQ(n.state().commit, 2u);
}

TEST(Protocol, FramingMembershipAndIntegrity) {
    Cluster c{5000, 3, 2};
    Message m{Kind::Append, 1, 2, 2, 1, 1, 1, {{2, "SET k a b"}}};
    auto frame = encode(m, c);
    auto decoded = decode(frame, c);
    EXPECT_EQ(decoded.entries.at(0).command, "SET k a b");
    EXPECT_EQ(crc("123456789"), 0xcbf43926u);
    EXPECT_THROW(decode(frame, (Cluster{5000, 3, 1})), Invalid);
    EXPECT_THROW(decode(frame, (Cluster{5000, 5, 2})), Invalid);
    EXPECT_THROW(decode(frame.substr(1), c), Invalid);
    frame[50] ^= 1;
    EXPECT_THROW(decode(frame, c), Invalid);
    Message pre{Kind::PreVote, 1, 2, 2, 1, 1};
    EXPECT_EQ(decode(encode(pre, c), c).term, 2u);
    pre.prior = 2; // The log cannot already contain the prospective term.
    EXPECT_THROW(decode(encode(pre, c), c), Invalid);
    Message grant{Kind::PreGranted, 1, 2, 0};
    EXPECT_EQ(decode(encode(grant, c), c).kind, Kind::PreGranted);
    grant.index = 1;
    EXPECT_THROW(decode(encode(grant, c), c), Invalid);
    grant = {Kind::Granted, 1, 2, 0};
    EXPECT_THROW(decode(encode(grant, c), c), Invalid);
    m.kind = Kind(99);
    EXPECT_THROW(decode(encode(m, c), c), Invalid);
    m.kind = Kind::Append;
    m.entries.resize(batch + 1);
    EXPECT_THROW(decode(encode(m, c), c), Invalid);
    EXPECT_THROW((Cluster{65532, 3, 1}.validate()), std::invalid_argument);
    EXPECT_THROW((Cluster{1000, 3, 4}.validate()), std::invalid_argument);
    EXPECT_THROW(parse_number("2x"), std::invalid_argument);
    for (auto cmd : {"", "SET k", "GET ", "DEL a b", "SET  value", "GET k\n", "GET a\tb"})
        EXPECT_FALSE(valid_command(cmd));
    EXPECT_TRUE(valid_command("SET k "));
}

// Keep every message explicit so the same seed reproduces the schedule.
struct Simulation {
    std::mt19937 rng;
    std::vector<std::unique_ptr<Node>> nodes;
    std::vector<Message> queue;
    std::map<Number, Number> leaders;
    std::map<Number, std::string> committed;
    std::vector<State> seen;
    std::set<std::pair<Number, Number>> cut; // One-way links that lose every message.
    Number isolated = 0;
    bool lossy = false;

    explicit Simulation(unsigned seed, Number size = 3) : rng(seed), seen(size) {
        for (Number i = 1; i <= size; ++i)
            nodes.push_back(std::make_unique<Node>(i, size, rng(), State{}, 8));
    }
    void restart(Number id) {
        auto& n = nodes[id - 1];
        n = std::make_unique<Node>(id, nodes.size(), rng(), n->state(), 8);
    }
    void step() {
        for (Number id = 1; id <= nodes.size(); ++id) {
            Node& n = *nodes[id - 1];
            n.tick();
            const auto& s = n.state();
            auto& old = seen[id - 1];
            ASSERT_GE(s.term, old.term);
            ASSERT_GE(s.commit, old.commit);
            ASSERT_TRUE(s.term > old.term || !old.vote || s.vote == old.vote);
            old.term = s.term, old.vote = s.vote, old.commit = s.commit;
            if (n.role() == Role::Leader) {
                ASSERT_EQ(leaders.emplace(s.term, id).first->second, id);
            }
            for (auto i = s.base + 1; i <= s.commit; ++i) {
                auto& cmd = s.log[i - s.base].command;
                ASSERT_EQ(committed.emplace(i, cmd).first->second, cmd);
            }
            for (auto& m : n.out) {
                if (lossy && rng() % 5 == 0) continue;
                if (lossy && rng() % 4 == 0) queue.push_back(m);
                queue.push_back(std::move(m));
            }
            n.out.clear();
        }
        if (lossy) std::shuffle(queue.begin(), queue.end(), rng);
        size_t count = lossy ? rng() % (queue.size() + 1) : queue.size();
        while (count--) {
            auto m = std::move(queue.back());
            queue.pop_back();
            if (m.from != isolated && m.to != isolated && !cut.count({m.from, m.to}))
                nodes[m.to - 1]->receive(m);
        }
    }
    Number leader() const {
        for (Number i = 1; i <= nodes.size(); ++i)
            if (i != isolated && nodes[i - 1]->role() == Role::Leader) return i;
        return 0;
    }
    void run(int ticks) {
        for (int i = 0; i < ticks && !testing::Test::HasFatalFailure(); ++i)
            step();
    }
};

TEST(Simulation, PartitionsStaleLeaderAndSnapshotCatchup) {
    for (unsigned seed = 1; seed <= 100; ++seed) {
        SCOPED_TRACE(seed);
        Simulation sim(seed);
        sim.run(240);
        ASSERT_NE(sim.leader(), 0u);
        auto& old = *sim.nodes[sim.leader() - 1];
        ASSERT_TRUE(old.propose("SET durable yes"));
        sim.run(20);
        ASSERT_EQ(old.local("durable"), "VALUE yes");
        old.results.clear();
        sim.isolated = sim.leader();
        ASSERT_TRUE(old.propose("DEL durable"));
        ASSERT_TRUE(old.propose("GET durable"));
        sim.run(300);
        ASSERT_TRUE(old.results.empty());
        ASSERT_NE(sim.leader(), 0u);
        Node& current = *sim.nodes[sim.leader() - 1];
        for (int i = 0; i < (seed % 2 ? 1 : 13); ++i) {
            ASSERT_TRUE(current.propose("SET new value"));
            sim.run(10);
        }
        sim.isolated = 0;
        sim.run(100);
        EXPECT_EQ(old.role(), Role::Follower);
        EXPECT_TRUE(old.results.empty());
        for (auto& n : sim.nodes) {
            EXPECT_EQ(n->local("durable"), "VALUE yes");
            EXPECT_EQ(n->local("new"), "VALUE value");
            EXPECT_EQ(n->applied(), current.applied());
        }
    }
}

Number seeds() {
    auto limit = std::getenv("RAFT_SEEDS");
    return limit ? parse_number(limit) : 40;
}

TEST(Simulation, UnreliableNetwork) {
    const auto count = seeds();
    for (Number seed = 101; seed - 101 < count; ++seed) {
        SCOPED_TRACE(seed);
        Simulation sim(seed);
        sim.lossy = true;
        for (int i = 0; i < 50; ++i) {
            sim.run(20);
            if (auto l = sim.leader()) sim.nodes[l - 1]->propose("SET x " + std::to_string(i));
        }
        sim.lossy = false;
        sim.run(300);
        ASSERT_NE(sim.leader(), 0u);
        auto& leader = *sim.nodes[sim.leader() - 1];
        ASSERT_NE(leader.local("x"), "NIL");
        for (auto& n : sim.nodes)
            EXPECT_EQ(n->local("x"), leader.local("x"));
    }
}

// Random one-way cuts and restarts on top of an unreliable network. Writes carry increasing
// values, so the final value may not be older than the last acknowledged one.
TEST(Simulation, PartitionsAndRestarts) {
    const auto count = seeds();
    for (Number seed = 1; seed <= count; ++seed) {
        SCOPED_TRACE(seed);
        const Number size = seed % 2 ? 3 : 5;
        Simulation sim(seed, size);
        std::map<std::pair<Number, Number>, int> writes;
        int acked = -1;
        for (int i = 0; i < 60; ++i) {
            if (i % 6 == 0) {
                sim.lossy = sim.rng() % 2;
                sim.cut.clear();
                for (Number a = 1; a <= size; ++a)
                    for (Number b = 1; b <= size; ++b)
                        if (sim.rng() % 4 == 0) sim.cut.insert({a, b});
                if (sim.rng() % 2) sim.restart(1 + sim.rng() % size);
            }
            for (auto& n : sim.nodes)
                if (n->propose("SET x " + std::to_string(i)))
                    writes[{n->state().term, n->state().last()}] = i;
            sim.run(20);
            for (auto& n : sim.nodes)
                for (auto& r : std::exchange(n->results, {}))
                    acked = std::max(acked, writes.at({r.term, r.index}));
        }
        sim.lossy = false;
        sim.cut.clear();
        sim.run(600);
        ASSERT_NE(sim.leader(), 0u);
        auto& leader = *sim.nodes[sim.leader() - 1];
        ASSERT_TRUE(leader.propose("SET healed yes"));
        auto value = leader.local("x");
        if (acked >= 0) {
            ASSERT_NE(value, "NIL");
            EXPECT_GE(std::stoi(value.substr(6)), acked);
        }
        sim.run(20);
        for (auto& n : sim.nodes) {
            EXPECT_EQ(n->local("healed"), "VALUE yes");
            EXPECT_EQ(n->local("x"), value);
        }
    }
}

TEST(Simulation, IsolatedFollowerRejoinsQuietly) {
    for (unsigned seed = 1; seed <= 100; ++seed) {
        SCOPED_TRACE(seed);
        Simulation sim(seed, seed % 2 ? 3 : 5);
        sim.run(300);
        const auto id = sim.leader();
        ASSERT_NE(id, 0u);
        auto& leader = *sim.nodes[id - 1];
        const Number other = id % sim.nodes.size() + 1;
        auto& follower = *sim.nodes[other - 1];
        const auto term = leader.state().term;
        // Lose only the leader's messages, then everything inbound, then both directions.
        for (int cycle = 0; cycle < 6; ++cycle) {
            sim.cut.insert({id, other});
            for (Number p = 1; p <= sim.nodes.size() && cycle % 3; ++p) {
                sim.cut.insert({p, other});
                if (cycle % 3 == 2) sim.cut.insert({other, p});
            }
            sim.run(400);
            EXPECT_EQ(follower.role(), Role::PreCandidate);
            EXPECT_EQ(follower.leader(), 0u);
            // Enough entries to leave the follower behind the leader's snapshot.
            for (int i = 0; i < 12; ++i)
                ASSERT_TRUE(leader.propose("SET k v"));
            sim.run(20);
            sim.cut.clear();
            sim.run(200);
            ASSERT_EQ(leader.role(), Role::Leader);
            for (auto& n : sim.nodes) {
                ASSERT_EQ(n->state().term, term);
                ASSERT_EQ(n->leader(), id);
                ASSERT_EQ(n->applied(), leader.applied());
            }
        }
    }
}

TEST(Simulation, QuorumLossAndRecovery) {
    for (unsigned seed = 1; seed <= 100; ++seed) {
        SCOPED_TRACE(seed);
        const Number size = seed % 2 ? 3 : 5;
        Simulation sim(seed, size);
        sim.run(300);
        const auto id = sim.leader();
        ASSERT_NE(id, 0u);
        auto& old = *sim.nodes[id - 1];
        const auto term = old.state().term;
        auto silence = [&](Number count) { // Nothing from the next count members gets out.
            for (Number i = 1; i <= count; ++i)
                for (Number p = 1; p <= size; ++p)
                    sim.cut.insert({(id - 1 + i) % size + 1, p});
        };
        silence(size / 2);
        sim.run(500);
        ASSERT_EQ(old.role(), Role::Leader) << "a bare majority is enough";
        ASSERT_EQ(old.state().term, term);
        // The others still hear the leader, so only CheckQuorum can end its term.
        silence(size / 2 + 1);
        old.results.clear();
        ASSERT_TRUE(old.propose("SET lost maybe"));
        sim.run(election_max);
        ASSERT_NE(old.role(), Role::Leader);
        ASSERT_FALSE(old.propose("SET k v"));
        sim.run(500);
        for (auto& n : sim.nodes) {
            ASSERT_NE(n->role(), Role::Leader);
            ASSERT_EQ(n->state().term, term);
        }
        EXPECT_TRUE(old.results.empty());
        sim.restart(id);
        sim.cut.clear();
        sim.run(300);
        ASSERT_NE(sim.leader(), 0u);
        ASSERT_TRUE(sim.nodes[sim.leader() - 1]->propose("SET back yes"));
        sim.run(20);
        for (auto& n : sim.nodes)
            EXPECT_EQ(n->local("back"), "VALUE yes");
    }
}

TEST(Simulation, DeafLeaderIsReplaced) {
    for (unsigned seed = 1; seed <= 100; ++seed) {
        SCOPED_TRACE(seed);
        Simulation sim(seed, seed % 2 ? 3 : 5);
        sim.run(300);
        const auto id = sim.leader();
        ASSERT_NE(id, 0u);
        for (Number p = 1; p <= sim.nodes.size(); ++p)
            sim.cut.insert({p, id});
        sim.run(500);
        const auto next = sim.leader();
        ASSERT_NE(next, 0u);
        ASSERT_NE(next, id);
        const auto term = sim.nodes[next - 1]->state().term;
        sim.run(300); // Its outgoing pre-votes must not disturb the successor.
        ASSERT_EQ(sim.leader(), next);
        ASSERT_EQ(sim.nodes[next - 1]->state().term, term);
        sim.cut.clear();
        sim.run(100);
        EXPECT_EQ(sim.nodes[id - 1]->leader(), next);
        EXPECT_EQ(sim.nodes[next - 1]->state().term, term);
    }
}

TEST(PreVote, IsolationLeavesDurableStateAlone) {
    Node n(1, 3, 42);
    n.receive({Kind::Append, 2, 1, 3, 0, 0, 1, {{3, "SET k v"}}});
    n.out.clear();
    for (int i = 0; i < 1000; ++i)
        n.tick();
    EXPECT_EQ(n.role(), Role::PreCandidate);
    EXPECT_EQ(n.leader(), 0u);
    EXPECT_EQ(n.state().term, 3u);
    EXPECT_EQ(n.state().vote, 0u);
    EXPECT_GE(n.out.size(), 2u * 1000 / election_max);
    for (auto& m : n.out) {
        EXPECT_EQ(m.kind, Kind::PreVote);
        EXPECT_EQ(m.term, 4u);
    }
}

TEST(PreVote, CountsDistinctGrantsOfTheCurrentCampaign) {
    Node n(1, 5, 42);
    auto old = precampaign(n);
    ASSERT_EQ(old.size(), 4u);
    for (int i = 0; i < 3; ++i)
        n.receive(answer(old[0], Kind::PreGranted, 0));
    EXPECT_EQ(n.role(), Role::PreCandidate);
    n.receive(answer(old[1], Kind::Granted, 1)); // The wrong phase, and from a later term.
    EXPECT_EQ(n.role(), Role::Follower);
    EXPECT_EQ(n.state().term, 1u);
    auto fresh = precampaign(n);
    for (auto& m : old)
        n.receive(answer(m, Kind::PreGranted, 0));
    EXPECT_EQ(n.role(), Role::PreCandidate);
    n.receive(answer(fresh[0], Kind::PreGranted, 1));
    n.receive(answer(fresh[3], Kind::PreGranted, 0));
    EXPECT_EQ(n.role(), Role::Candidate);
    EXPECT_EQ(n.state().term, 2u);
    EXPECT_EQ(n.state().vote, 1u);
    ASSERT_EQ(n.out.size(), 4u);
    EXPECT_EQ(n.out[0].kind, Kind::Vote);
    EXPECT_EQ(n.out[0].term, 2u);
    // An unanswered real election falls back to a pre-vote in the same term.
    precampaign(n);
    EXPECT_EQ(n.role(), Role::PreCandidate);
    EXPECT_EQ(n.state().term, 2u);
}

TEST(PreVote, ReceiverChecksContactLogAndTerm) {
    kv::KvStore store;
    Node n(1, 3, 42);
    n.receive({Kind::Install, 2, 1, 5, 9, 4, 0, {}, store.snapshot()}); // Nothing but a base.
    auto ask = [&n](Number term, Number index, Number prior) {
        n.receive({Kind::PreVote, 3, 1, term, index, prior});
        EXPECT_EQ(n.out.back().term, 5u);
        return n.out.back().kind;
    };
    for (int i = 1; i < election_min; ++i) {
        n.tick();
        ASSERT_EQ(ask(6, 9, 4), Kind::Denied) << "in contact with a leader, tick " << i;
    }
    EXPECT_EQ(n.leader(), 2u);
    n.tick();
    EXPECT_EQ(ask(6, 9, 4), Kind::PreGranted);
    EXPECT_EQ(ask(9, 1, 5), Kind::PreGranted);
    EXPECT_EQ(ask(9, 8, 4), Kind::Denied);
    EXPECT_EQ(ask(9, 99, 3), Kind::Denied);
    EXPECT_EQ(ask(5, 9, 4), Kind::Denied);
    EXPECT_EQ(n.state().term, 5u);
    EXPECT_EQ(n.state().vote, 0u);
    // A promise is not a vote.
    n.receive({Kind::Vote, 2, 1, 6, 9, 4});
    EXPECT_EQ(n.out.back().kind, Kind::Granted);

    Node leader(1, 3, 42);
    win(leader);
    leader.receive({Kind::PreVote, 2, 1, 9, 50, 1});
    EXPECT_EQ(leader.out.back().kind, Kind::Denied);
    EXPECT_EQ(leader.role(), Role::Leader);
}

TEST(PreVote, Interruption) {
    kv::KvStore store;
    const std::vector<Message> events{{Kind::Append, 2, 1, 1},
                                      {Kind::Install, 2, 1, 1, 9, 1, 0, {}, store.snapshot()},
                                      {Kind::Denied, 2, 1, 7},
                                      {Kind::Vote, 2, 1, 1}};
    for (auto& event : events) {
        SCOPED_TRACE(int(event.kind));
        Node n(1, 3, 42);
        n.receive({Kind::Denied, 2, 1, 1}); // Enter term 1 without voting.
        auto requests = precampaign(n);
        n.receive(event);
        EXPECT_EQ(n.role(), Role::Follower);
        for (auto& m : requests)
            n.receive(answer(m, Kind::PreGranted, 1));
        EXPECT_EQ(n.role(), Role::Follower);
        EXPECT_EQ(n.state().term, event.term);
        EXPECT_EQ(n.state().vote, event.kind == Kind::Vote ? 2u : 0u);
        EXPECT_EQ(n.leader(), event.kind == Kind::Append || event.kind == Kind::Install ? 2u : 0u);
    }
}

TEST(CheckQuorum, ExactWindowDespiteProposals) {
    Node n(1, 3, 42);
    win(n);
    auto request = n.out.front();
    n.receive(answer(request, Kind::Ack, 1, 1));
    const auto commit = n.state().commit;
    ASSERT_EQ(commit, 1u);
    for (int i = 1; i < election_max; ++i) {
        n.tick();
        ASSERT_TRUE(n.propose("SET k v"));
        ASSERT_EQ(n.role(), Role::Leader) << i;
    }
    n.tick();
    EXPECT_EQ(n.role(), Role::Follower);
    EXPECT_EQ(n.leader(), 0u);
    EXPECT_FALSE(n.propose("SET k v"));
    EXPECT_TRUE(n.results.empty());
    EXPECT_EQ(n.state().term, 1u);
    EXPECT_EQ(n.state().vote, 1u);
    EXPECT_EQ(n.state().commit, commit);
    EXPECT_EQ(n.state().last(), 1u + election_max - 1);
    // A late acknowledgement cannot commit or restore the old leadership.
    n.receive(answer(n.out.back(), Kind::Ack, 1, 2));
    EXPECT_EQ(n.role(), Role::Follower);
    EXPECT_EQ(n.state().commit, commit);
}

TEST(CheckQuorum, StaleAndDuplicateRepliesAreNotContact) {
    Node n(1, 5, 42);
    win(n);
    auto old = n.out; // One request per peer, all from the first tick of the term.
    for (int i = 1; i <= election_max; ++i) {
        ASSERT_EQ(n.role(), Role::Leader) << i;
        n.out.clear();
        n.tick();
        for (auto& m : old)
            n.receive(answer(m, Kind::Ack, 1, 1)); // Delayed or repeated.
        for (auto& m : n.out) {
            if (m.to == 3) n.receive(answer(m, Kind::Ack, 0, 1)); // From an earlier term.
            if (m.to != 2) continue;
            n.receive(answer(m, Kind::Ack, 1, 1)); // One live peer of the two required.
            n.receive(answer(m, Kind::Ack, 1, 1));
        }
    }
    EXPECT_EQ(n.role(), Role::Follower);
    // The next leadership starts from a clean window and ignores what came before it.
    win(n);
    ASSERT_EQ(n.state().term, 2u);
    for (int i = 1; i <= election_max; ++i) {
        ASSERT_EQ(n.role(), Role::Leader) << i;
        n.tick();
        for (auto& m : old)
            n.receive(answer(m, Kind::Reject, 1, 0));
    }
    EXPECT_EQ(n.role(), Role::Follower);
}

TEST(CheckQuorum, RejectionsAreContactAndOneNodeIsAQuorum) {
    Node n(1, 3, 42);
    win(n);
    const auto first = n.out.front();
    ASSERT_EQ(first.to, 2u);
    for (int i = 0; i < 1000; ++i) {
        n.tick();
        for (auto& m : std::exchange(n.out, {}))
            if (m.to == 2) n.receive(answer(m, Kind::Reject, 1, 99)); // Alive but lagging.
        n.receive(answer(first, Kind::Reject, 1, 99)); // Reordering cannot undo newer contact.
        ASSERT_EQ(n.role(), Role::Leader);
    }
    Node single(1, 1, 42);
    for (int i = 0; i < 1000; ++i)
        single.tick();
    EXPECT_EQ(single.role(), Role::Leader);
    EXPECT_EQ(single.state().term, 1u);
    EXPECT_TRUE(single.propose("SET k v"));
    EXPECT_EQ(single.local("k"), "VALUE v");
}
} // namespace

TEST(Log, BackpressureAndHeartbeatInFlight) {
    Node n(1, 3, 11);
    campaign(n);
    n.receive({Kind::Granted, 2, 1, 1});
    n.receive({Kind::Ack, 2, 1, 1, 1});
    for (int i = 0; i < 128; ++i)
        ASSERT_TRUE(n.propose("SET k v"));
    EXPECT_FALSE(n.propose("SET k overflow"));
    n.out.clear();
    n.receive({Kind::Ack, 2, 1, 1, 1});
    ASSERT_EQ(n.out.size(), 1u);
    EXPECT_EQ(n.out[0].entries.size(), batch);
    EXPECT_EQ(n.local("k"), "NIL");
}

TEST(Snapshot, CompactionWithPendingWrites) {
    Node n(1, 3, 5, {}, 2);
    campaign(n);
    n.receive({Kind::Granted, 2, 1, 1});
    ASSERT_TRUE(n.propose("SET a old"));
    ASSERT_TRUE(n.propose("SET a new"));
    n.receive({Kind::Ack, 2, 1, 1, 2});
    EXPECT_EQ(n.state().base, 2u);
    EXPECT_EQ(n.state().last(), 3u);
    Node copy(1, 3, 6, n.state());
    EXPECT_EQ(copy.local("a"), "VALUE old");
    n.receive({Kind::Ack, 2, 1, 1, 3});
    EXPECT_EQ(n.local("a"), "VALUE new");
}

TEST(Snapshot, LostAckAfterFollowerCompaction) {
    Node leader(1, 3, 1), follower(2, 3, 2, {}, 2);
    campaign(leader);
    leader.receive({Kind::Granted, 2, 1, 1});
    follower.receive(leader.out.at(2));
    leader.receive(follower.out.back());
    ASSERT_TRUE(leader.propose("SET k v"));
    follower.receive(leader.out[leader.out.size() - 2]);
    leader.receive({Kind::Ack, 3, 1, 1, 2});
    // Follower applies the retransmission and compacts. Drop both of its replies.
    ASSERT_TRUE(leader.propose("GET k"));
    follower.receive(leader.out[leader.out.size() - 2]);
    ASSERT_EQ(follower.state().base, 2u);
    follower.receive(leader.out[leader.out.size() - 2]);
    auto reject = follower.out.back();
    ASSERT_EQ(reject.kind, Kind::Reject);
    Cluster c{5000, 3, 1};
    leader.receive(decode(encode(reject, c), c));
    EXPECT_EQ(leader.matched(2), 1u);
    ASSERT_EQ(leader.out.back().index, 2u);
    follower.receive(leader.out.back());
    leader.receive(follower.out.back());
    EXPECT_EQ(leader.matched(2), 3u);
    EXPECT_EQ(leader.state().commit, 3u);
}

TEST(Election, RepeatedSplitVotesAndStaleHeartbeats) {
    Node a(1, 3, 11), b(2, 3, 11);
    for (int i = 0; i < 220; ++i) {
        a.tick();
        b.tick();
        // Both timers expire together. Each pre-vote succeeds and each real vote splits.
        auto left = std::exchange(a.out, {}), right = std::exchange(b.out, {});
        for (auto& m : left)
            if (m.to == 2) b.receive(m);
        for (auto& m : right)
            if (m.to == 1) a.receive(m);
        for (auto& m : std::exchange(a.out, {}))
            if (m.kind == Kind::PreGranted) b.receive(m);
        for (auto& m : std::exchange(b.out, {}))
            if (m.kind == Kind::PreGranted) a.receive(m);
        ASSERT_EQ(a.state().term, b.state().term);
        if (a.state().term) {
            a.receive({Kind::Append, 3, 1, a.state().term - 1});
            b.receive({Kind::Vote, 1, 2, a.state().term});
            ASSERT_EQ(b.out.back().kind, Kind::Denied);
        }
    }
    EXPECT_GE(a.state().term, 3u);
    EXPECT_EQ(a.role(), Role::Candidate);
    a.receive({Kind::Granted, 3, 1, a.state().term});
    EXPECT_EQ(a.role(), Role::Leader);
}
