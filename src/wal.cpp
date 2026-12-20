#include "raftkv/wal.hpp"
#include <fcntl.h>
#include <limits>
#include <sys/file.h>
#include <system_error>
#include <unistd.h>

namespace raftkv {
namespace {
constexpr size_t max_record = 8 << 20;
constexpr auto name = "raft.wal";
constexpr auto pending = "raft.wal.next";

int checked(int result, const char* op) {
    if (result < 0) throw std::system_error(errno, std::generic_category(), op);
    return result;
}

bool read_all(int fd, std::string& data) {
    for (size_t pos = 0; pos < data.size();) {
        auto n = ::read(fd, data.data() + pos, data.size() - pos);
        if (n < 0 && errno == EINTR) continue;
        if (!checked(n, "read WAL")) return false;
        pos += n;
    }
    return true;
}

void write_record(int fd, const std::string& body) {
    if (body.size() > max_record) throw Invalid();
    Writer header{"WAL1"};
    header.number(body.size());
    header.number(~Number(body.size()));
    header.number(crc(body));
    for (const std::string& data : {std::cref(header.data), std::cref(body)}) {
        for (size_t pos = 0; pos < data.size();) {
            auto n = ::write(fd, data.data() + pos, data.size() - pos);
            if (n < 0 && errno == EINTR) continue;
            if (!checked(n, "write WAL")) throw std::runtime_error("short WAL write");
            pos += n;
        }
    }
    checked(::fdatasync(fd), "sync WAL");
}

} // namespace

Wal::Wal(const std::filesystem::path& path, Cluster c) : cluster(c) {
    c.validate();
    std::filesystem::create_directory(path);
    dir = net::Fd(
        checked(::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC), "open data directory"));
    checked(::flock(dir.fd(), LOCK_EX | LOCK_NB), "lock data directory");
    net::Fd parent(
        checked(::openat(dir.fd(), "..", O_RDONLY | O_DIRECTORY | O_CLOEXEC), "open parent"));
    checked(::fsync(parent.fd()), "sync parent");
    int fd = ::openat(dir.fd(), name, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    if (fd < 0 && errno != ENOENT) checked(fd, "open WAL");
    file = net::Fd(fd);
}

void Wal::remember(const State& s) {
    term = s.term;
    vote = s.vote;
    commit = s.commit;
    base = s.base;
    last = s.last();
    last_term = s.log.back().term;
    ++records;
}

State Wal::recover() {
    if (records) throw std::logic_error("WAL already recovered");
    State s;
    if (!file.valid()) {
        sync(s);
        return s;
    }
    off_t offset = 0;
    std::string header(28, 0);
    while (read_all(file.fd(), header)) {
        Reader h{std::string_view(header).substr(4)};
        auto len = h.number();
        if (header.compare(0, 4, "WAL1") || len > max_record || h.number() != ~len) throw Invalid();
        std::string body(len, 0);
        if (!read_all(file.fd(), body)) break;
        if (h.number() != crc(body)) throw Invalid();
        Reader r{body};
        if (!records) {
            if (r.number() != cluster.port || r.number() != cluster.size ||
                r.number() != cluster.id)
                throw std::runtime_error("WAL belongs to another node or configuration");
            s.base = r.number();
            s.log[0].term = r.number();
            s.snapshot = r.bytes(max_snapshot);
            if (bool(s.base) != bool(s.log[0].term) || (!s.base && !s.snapshot.empty()))
                throw Invalid();
        }
        s.term = r.number();
        s.vote = r.number();
        s.commit = r.number();
        if (s.term < term || s.term < s.log.back().term || s.vote > cluster.size ||
            (term == s.term && vote && vote != s.vote) || s.commit < commit || s.commit < s.base)
            throw Invalid();
        auto tail = r.entries(max_record / 16, s.log.back().term, s.term);
        r.finish();
        s.log.insert(s.log.end(), std::make_move_iterator(tail.begin()),
                     std::make_move_iterator(tail.end()));
        if (s.base > std::numeric_limits<Number>::max() - s.log.size() || s.commit > s.last())
            throw Invalid();
        remember(s);
        offset += header.size() + len;
    }
    if (!records) throw Invalid();
    // Only an incomplete final append can be discarded. A checkpoint is always complete.
    auto end = ::lseek(file.fd(), 0, SEEK_CUR);
    if (end < 0) checked(-1, "tell WAL");
    if (offset != end) {
        checked(::ftruncate(file.fd(), offset), "truncate WAL");
        if (::lseek(file.fd(), offset, SEEK_SET) < 0) checked(-1, "seek WAL");
    }
    checked(::fdatasync(file.fd()), "sync recovered WAL");
    checked(::fsync(dir.fd()), "sync recovered directory");
    return s;
}

void Wal::sync(const State& s) {
    // Log matching makes the previous last (index, term) a witness for the whole prefix.
    bool rewrite = !file.valid() || !records || base != s.base || last > s.last() ||
                   s.term_at(last) != last_term;
    if (!rewrite && term == s.term && vote == s.vote && commit == s.commit && last == s.last())
        return;
    rewrite |= records >= 1024;
    Writer w;
    if (rewrite) {
        for (Number n : {cluster.port, cluster.size, cluster.id, s.base, s.term_at(s.base)})
            w.number(n);
        w.bytes(s.snapshot);
    }
    for (Number n : {s.term, s.vote, s.commit})
        w.number(n);
    w.entries(s.log, rewrite ? 1 : last - s.base + 1);
    if (rewrite) {
        if (::unlinkat(dir.fd(), pending, 0) < 0 && errno != ENOENT)
            checked(-1, "remove interrupted checkpoint");
        net::Fd tmp(
            checked(::openat(dir.fd(), pending, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600),
                    "create checkpoint"));
        write_record(tmp.fd(), w.data);
        checked(::renameat(dir.fd(), pending, dir.fd(), name), "install checkpoint");
        checked(::fsync(dir.fd()), "sync checkpoint directory");
        file = std::move(tmp);
        records = 0;
    } else
        write_record(file.fd(), w.data);
    remember(s);
}
} // namespace raftkv
