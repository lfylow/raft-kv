#include "raftkv/wal.hpp"
#include <fstream>
#include <gtest/gtest.h>
#include <sys/wait.h>

using namespace raftkv;
namespace fs = std::filesystem;
namespace {
enum class Fault : uint8_t { None, Read, Write, Short, Sync, BeforeRename, AfterRename };
Fault fault = Fault::None;
} // namespace

extern "C" {
int __real_fdatasync(int);
int __real_renameat(int, const char*, int, const char*);
ssize_t __real_read(int, void*, size_t);
ssize_t __real_write(int, const void*, size_t);

int __wrap_fdatasync(int fd) {
    if (fault == Fault::Sync) {
        errno = EIO;
        return -1;
    }
    return __real_fdatasync(fd);
}
ssize_t __wrap_read(int fd, void* p, size_t n) {
    if (fault == Fault::Read) {
        errno = EIO;
        return -1;
    }
    return __real_read(fd, p, fault == Fault::Short ? 1 : n);
}
ssize_t __wrap_write(int fd, const void* p, size_t n) {
    if (fault == Fault::Write) {
        errno = ENOSPC;
        return -1;
    }
    return __real_write(fd, p, fault == Fault::Short ? 1 : n);
}
int __wrap_renameat(int d, const char* old, int t, const char* name) {
    if (fault == Fault::BeforeRename) _exit(70);
    int rc = __real_renameat(d, old, t, name);
    if (fault == Fault::AfterRename && !rc) _exit(71);
    return rc;
}
}

namespace {
class Storage : public testing::Test {
protected:
    Cluster c{5000, 3, 1};
    fs::path path, file;
    void SetUp() override {
        char tmp[] = "/tmp/raftkv-test-XXXXXX";
        ASSERT_NE(mkdtemp(tmp), nullptr);
        path = tmp;
        file = path / "raft.wal";
    }
    void TearDown() override {
        fault = Fault::None;
        if (!path.empty()) fs::remove_all(path);
    }
    State saved() { return Wal(path, c).recover(); }
    void corrupt(size_t pos) {
        std::fstream f(file, std::ios::in | std::ios::out | std::ios::binary);
        f.seekg(pos);
        int byte = f.get();
        ASSERT_NE(byte, EOF);
        f.seekp(pos);
        f.put(char(byte ^ 1));
    }
};

TEST_F(Storage, ExclusiveAndBoundToConfiguration) {
    {
        Wal w(path, c);
        w.recover();
        EXPECT_THROW(Wal(path, c), std::system_error);
    }
    c.id = 2;
    EXPECT_THROW(saved(), std::runtime_error);
}

TEST_F(Storage, PartialCallsAndTornHeader) {
    fault = Fault::Short;
    {
        Wal w(path, c);
        auto s = w.recover();
        s.term = 2;
        w.sync(s);
    }
    auto length = fs::file_size(file);
    std::ofstream(file, std::ios::app) << "WAL1";
    EXPECT_EQ(saved().term, 2u);
    EXPECT_EQ(fs::file_size(file), length);
}

TEST_F(Storage, InterruptedConflictKeepsPreviousPrefix) {
    {
        Wal w(path, c);
        Node n(1, 3, 1, w.recover());
        n.receive({Kind::Append, 2, 1, 1, 0, 0, 1, {{1, "SET k v"}, {1, "DEL k"}}});
        w.sync(n.state());
        n.receive({Kind::Append, 3, 1, 2, 1, 1, 2, {{2, "SET k replacement"}}});
        fault = Fault::Sync;
        EXPECT_THROW(w.sync(n.state()), std::system_error);
    }
    fault = Fault::None;
    Node restored(1, 3, 1, saved());
    EXPECT_EQ(restored.local("k"), "VALUE v");
    EXPECT_EQ(restored.state().term_at(2), 1u);
    EXPECT_EQ(restored.state().commit, 1u);
}

TEST_F(Storage, CrashBeforeVoteReply) {
    {
        Wal w(path, c);
        Node n(1, 3, 1, w.recover());
        n.receive({Kind::Vote, 2, 1, 1});
        w.sync(n.state());
    }
    Node n(1, 3, 2, saved());
    n.receive({Kind::Vote, 3, 1, 1});
    EXPECT_EQ(n.out.back().kind, Kind::Denied);
    n.receive({Kind::Vote, 2, 1, 1});
    EXPECT_EQ(n.out.back().kind, Kind::Granted);
}

TEST_F(Storage, OnlyRealElectionsAreDurable) {
    std::vector<Message> requests;
    auto precampaign = [&requests](Node& n) {
        for (int i = 0; i < election_max && n.role() == Role::Follower; ++i)
            n.tick();
        ASSERT_EQ(n.role(), Role::PreCandidate);
        requests = n.out;
    };
    auto grant = [](Node& n, const Message& m) {
        Message r{Kind::PreGranted, m.to, 1, 0};
        r.stamp = m.stamp;
        n.receive(r);
    };
    {
        Wal w(path, c);
        Node n(1, 3, 1, w.recover());
        const auto length = fs::file_size(file);
        precampaign(n);
        w.sync(n.state());
        EXPECT_EQ(fs::file_size(file), length);
    }
    auto old = requests;
    {
        Wal w(path, c);
        Node n(1, 3, 2, w.recover());
        EXPECT_EQ(n.state().term, 0u);
        precampaign(n);
        for (auto& m : old)
            grant(n, m);
        EXPECT_EQ(n.role(), Role::PreCandidate);
        grant(n, requests.at(0));
        EXPECT_EQ(n.role(), Role::Candidate);
        w.sync(n.state());
    }
    auto s = saved();
    EXPECT_EQ(s.term, 1u);
    EXPECT_EQ(s.vote, 1u);
}

TEST_F(Storage, TornTailAndConflictingReplacement) {
    size_t offset;
    {
        Wal w(path, c);
        Node n(1, 3, 1, w.recover());
        n.receive({Kind::Append, 2, 1, 1, 0, 0, 1, {{1, "SET a old"}, {1, "DEL a"}}});
        w.sync(n.state());
        offset = fs::file_size(file);
        n.receive({Kind::Append, 2, 1, 1, 2, 1, 2});
        w.sync(n.state());
    }
    fs::resize_file(file, fs::file_size(file) - 1);
    {
        Wal w(path, c);
        Node n(1, 3, 2, w.recover());
        EXPECT_EQ(fs::file_size(file), offset);
        EXPECT_EQ(n.local("a"), "VALUE old");
        n.receive({Kind::Append, 3, 1, 2, 1, 1, 2, {{2, "SET a new"}}});
        w.sync(n.state());
    }
    Node n(1, 3, 3, saved());
    EXPECT_EQ(n.local("a"), "VALUE new");
}

TEST_F(Storage, RejectMidLogCorruptionAndBadLength) {
    {
        Wal w(path, c);
        auto s = w.recover();
        s.term = 1;
        w.sync(s);
        s.term = 2;
        w.sync(s);
    }
    corrupt(130);
    EXPECT_THROW(saved(), Invalid);
    corrupt(130);
    corrupt(4);
    EXPECT_THROW(saved(), Invalid);
    fs::resize_file(file, 5);
    EXPECT_THROW(saved(), Invalid);
}

TEST_F(Storage, DiskErrorsAreFatal) {
    saved();
    fault = Fault::Read;
    EXPECT_THROW(saved(), std::system_error);
    fault = Fault::None;
    Wal w(path, c);
    auto s = w.recover();
    s.term = 1;
    fault = Fault::Write;
    EXPECT_THROW(w.sync(s), std::system_error);
    fault = Fault::Sync;
    EXPECT_THROW(w.sync(s), std::system_error);
}

TEST_F(Storage, InterruptedSnapshotInstallAndCorruption) {
    saved();
    kv::KvStore store;
    store.set("key", "value");
    for (auto point : {Fault::BeforeRename, Fault::AfterRename}) {
        auto child = fork();
        ASSERT_GE(child, 0);
        if (!child) {
            Wal w(path, c);
            Node n(1, 3, 2, w.recover());
            n.receive({Kind::Install, 2, 1, 5, 9, 4, 0, {}, store.snapshot()});
            fault = point;
            w.sync(n.state());
            _exit(1);
        }
        int status;
        ASSERT_EQ(waitpid(child, &status, 0), child);
        ASSERT_TRUE(WIFEXITED(status));
        EXPECT_EQ(WEXITSTATUS(status), point == Fault::BeforeRename ? 70 : 71);
        EXPECT_EQ(saved().base, point == Fault::BeforeRename ? 0u : 9u);
    }
    Node restored(1, 3, 2, saved());
    EXPECT_EQ(restored.local("key"), "VALUE value");
    corrupt(28 + 48 + 16);
    EXPECT_THROW(saved(), Invalid);
}
} // namespace
