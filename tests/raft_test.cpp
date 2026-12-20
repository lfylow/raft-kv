#include "raftkv/codec.hpp"
#include <algorithm>
#include <cstdlib>
#include <gtest/gtest.h>
#include <map>
#include <memory>

using namespace raftkv;

namespace {
void campaign(Node& n) {
    for (int i = 0; i < 70 && n.role() == Role::Follower; ++i)
        n.tick();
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
    EXPECT_EQ(n.role(), Role::Candidate);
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
    Number isolated = 0;
    bool lossy = false;

    explicit Simulation(unsigned seed) : rng(seed) {
        for (int i = 1; i <= 3; ++i)
            nodes.push_back(std::make_unique<Node>(i, 3, rng(), State{}, 8));
    }
    void step() {
        for (Number id = 1; id <= 3; ++id) {
            Node& n = *nodes[id - 1];
            n.tick();
            const auto& s = n.state();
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
            if (m.from != isolated && m.to != isolated) nodes[m.to - 1]->receive(m);
        }
    }
    Number leader() const {
        for (Number i = 1; i <= 3; ++i)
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

TEST(Simulation, UnreliableNetwork) {
    auto limit = std::getenv("RAFT_SEEDS");
    const auto count = limit ? parse_number(limit) : 40;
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
