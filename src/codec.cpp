#include "raftkv/codec.hpp"
#include <array>
#include <charconv>
#include <limits>

namespace raftkv {

Number parse_number(std::string_view text) {
    Number n;
    auto end = text.data() + text.size();
    auto r = std::from_chars(text.data(), end, n);
    if (r.ec != std::errc{} || r.ptr != end || n == 0)
        throw std::invalid_argument("invalid positive integer");
    return n;
}

void Cluster::validate() const {
    if ((size != 1 && size != 3 && size != 5) || !id || id > size || !port ||
        port > 65536 - 2 * size)
        throw std::invalid_argument("invalid cluster size, node ID or port range");
}

uint32_t crc(std::string_view data) {
    static const auto table = [] {
        std::array<uint32_t, 256> t{};
        for (uint32_t i = 0; i < t.size(); ++i) {
            uint32_t v = i;
            for (int j = 0; j < 8; ++j)
                v = (v >> 1) ^ ((v & 1) ? 0xedb88320u : 0);
            t[i] = v;
        }
        return t;
    }();
    uint32_t sum = ~0u;
    for (unsigned char c : data)
        sum = table[(sum ^ c) & 255] ^ (sum >> 8);
    return ~sum;
}

void Writer::number(Number n) {
    for (int shift = 56; shift >= 0; shift -= 8)
        data.push_back(static_cast<char>(n >> shift));
}

Number Reader::number() {
    if (data.size() < 8) throw Invalid();
    Number n = 0;
    for (unsigned char c : data.substr(0, 8))
        n = (n << 8) | c;
    data.remove_prefix(8);
    return n;
}

void Writer::bytes(std::string_view value) {
    number(value.size());
    data.append(value);
}

std::string Reader::bytes(size_t limit) {
    auto n = number();
    if (n > limit || n > data.size()) throw Invalid();
    std::string result(data.substr(0, n));
    data.remove_prefix(n);
    return result;
}

void Writer::entries(const std::vector<Entry>& log, size_t start) {
    number(log.size() - start);
    for (size_t i = start; i < log.size(); ++i) {
        number(log[i].term);
        bytes(log[i].command);
    }
}

std::vector<Entry> Reader::entries(Number limit, Number prior, Number term) {
    auto count = number();
    if (count > limit || count > data.size() / 16) throw Invalid();
    std::vector<Entry> log;
    while (count--) {
        auto t = number();
        auto command = bytes(max_command);
        if (!t || t < prior || t > term || (!command.empty() && !valid_command(command)))
            throw Invalid();
        log.push_back({t, std::move(command)});
        prior = t;
    }
    return log;
}

std::string encode(const Message& m, Cluster c) {
    Writer w{"RKV1"};
    for (auto n :
         {c.port, c.size, Number(m.kind), m.from, m.to, m.term, m.index, m.prior, m.commit})
        w.number(n);
    w.entries(m.entries, 0);
    w.bytes(m.snapshot);
    w.number(crc(w.data));
    return std::move(w.data);
}

Message decode(std::string_view frame, Cluster c) {
    if (frame.size() < 100 || frame.size() > max_rpc || frame.substr(0, 4) != "RKV1" ||
        Reader{frame.substr(frame.size() - 8)}.number() != crc(frame.substr(0, frame.size() - 8)))
        throw Invalid();
    Reader r{frame.substr(4, frame.size() - 12)};
    if (r.number() != c.port || r.number() != c.size) throw Invalid();
    auto kind = r.number();
    if (kind > Number(Kind::PreGranted)) throw Invalid();
    Message m{Kind(kind), r.number(), r.number(), r.number(), r.number(), r.number(), r.number()};
    if (!m.from || m.from > c.size || m.from == c.id || m.to != c.id ||
        (!m.term && m.kind != Kind::PreGranted) || m.prior > m.term ||
        m.index >= std::numeric_limits<Number>::max() - batch)
        throw Invalid();
    m.entries = r.entries(batch, m.prior, m.term);
    m.snapshot = r.bytes(max_snapshot);
    r.finish();
    if (m.kind != Kind::Append && (!m.entries.empty() || (m.kind != Kind::Reject && m.commit)))
        throw Invalid();
    if (m.kind != Kind::Install && !m.snapshot.empty()) throw Invalid();
    if (m.kind == Kind::Install && !m.index) throw Invalid();
    if (m.kind == Kind::Append || m.kind == Kind::Install || m.kind == Kind::Vote ||
        m.kind == Kind::PreVote) {
        if (bool(m.index) != bool(m.prior)) throw Invalid();
        if (m.kind == Kind::PreVote && m.prior == m.term) throw Invalid();
    } else if (m.prior || (m.kind != Kind::Ack && m.kind != Kind::Reject && m.index))
        throw Invalid();
    return m;
}
} // namespace raftkv
