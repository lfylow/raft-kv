#include "raftkv/wal.hpp"
#include <arpa/inet.h>
#include <poll.h>
#include <sys/socket.h>

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstring>
#include <iostream>
#include <list>
#include <sstream>
#include <system_error>

using namespace raftkv;
using namespace std::chrono_literals;

namespace {
using Clock = std::chrono::steady_clock;
volatile std::sig_atomic_t stopping = 0;
void stop(int) {
    stopping = 1;
}

enum class Link : uint8_t { Client, Inbound, Outbound };
struct Connection {
    net::Fd fd;
    Link link;
    Number peer = 0, term = 0, index = 0, prev = 0, stamp = 0;
    Kind request = Kind::Append;
    bool writing = false;
    std::string buffer = std::string(4, 0);
    size_t pos = 0;
    Clock::time_point deadline = Clock::now() + 3s;

    bool waiting() const { return link == Link::Client && index; }
    void send(const std::string& payload) {
        uint32_t len = htonl(payload.size());
        buffer.assign(reinterpret_cast<const char*>(&len), 4);
        buffer += payload;
        pos = 0;
        writing = true;
        deadline = Clock::now() + 2s;
    }
    // One nonblocking transfer per poll round keeps slow sockets independent.
    bool transfer() {
        auto data = buffer.data() + pos;
        auto left = buffer.size() - pos;
        auto n =
            writing ? ::send(fd.fd(), data, left, MSG_NOSIGNAL) : ::recv(fd.fd(), data, left, 0);
        if (n < 0) return errno == EAGAIN || errno == EINTR;
        if (!n) return false;
        pos += n;
        if (pos != buffer.size()) return true;
        if (writing) {
            if (link == Link::Inbound) return false;
            writing = false;
            buffer.assign(4, 0);
            pos = 0;
            deadline = Clock::now() + (link == Link::Client ? 10s : 1s);
        } else if (pos == 4) {
            uint32_t len;
            std::memcpy(&len, buffer.data(), 4);
            len = ntohl(len);
            if (!len || len > (link == Link::Client ? max_command : max_rpc)) return false;
            buffer.resize(len + 4);
        }
        return true;
    }
};

class Server {
    Cluster c;
    Wal wal;
    Node node;
    std::list<Connection> sockets;
    std::vector<bool> busy, down;

    void failed(Number p) {
        if (!down[p]) std::cerr << "peer " << p << " unavailable on port " << c.peer(p) << "\n";
        down[p] = true;
    }

    void publish(Connection* inbound = nullptr) {
        const auto& s = node.state();
        wal.sync(s);
        for (auto& conn : sockets) {
            if (!conn.waiting()) continue;
            if (conn.term != s.term || node.role() != Role::Leader) {
                conn.index = 0;
                conn.send("ERR unknown");
                continue;
            }
            for (auto& r : node.results) {
                if (r.term == conn.term && r.index == conn.index) {
                    conn.index = 0;
                    conn.send(r.reply);
                    break;
                }
            }
        }
        node.results.clear();
        for (auto& m : node.out) {
            if (inbound) {
                inbound->send(encode(m, c));
                continue;
            }
            auto p = m.to;
            if (busy[p]) continue; // Next heartbeat retries from the latest match index.
            auto fd = net::dial(c.peer(p));
            if (!fd.valid()) {
                failed(p);
                continue;
            }
            busy[p] = true;
            auto& conn = sockets.emplace_back(Connection{std::move(fd), Link::Outbound, p});
            conn.request = m.kind;
            conn.stamp = m.stamp;
            conn.prev = m.index;
            conn.index = m.index + m.entries.size();
            // A reply carries its sender's actual term, which may trail a prospective one.
            conn.term = m.kind == Kind::PreVote ? 0 : m.term;
            conn.send(encode(m, c));
        }
        node.out.clear();
    }

    std::string status() const {
        const auto& s = node.state();
        auto role = node.role();
        std::ostringstream out;
        out << "id=" << c.id << " role="
            << (role == Role::Leader     ? "leader"
                : role == Role::Follower ? "follower"
                                         : "candidate")
            << " leader=" << node.leader() << " term=" << s.term << " commit=" << s.commit
            << " applied=" << node.applied() << " last=" << s.last() << " base=" << s.base;
        if (role == Role::Leader) {
            out << " match=";
            for (Number p = 1; p <= c.size; ++p)
                out << (p > 1 ? "," : "") << node.matched(p);
        }
        return out.str();
    }

    void client(Connection& conn, const std::string& cmd) {
        if (cmd == "PING")
            conn.send("PONG");
        else if (cmd == "STATUS")
            conn.send(status());
        else if (cmd == "LEADER")
            conn.send(std::to_string(node.leader()));
        else if (cmd.compare(0, 6, "LOCAL ") == 0 && valid_command("GET " + cmd.substr(6)))
            conn.send(node.local(cmd.substr(6)));
        else if (!valid_command(cmd))
            conn.send("ERR command");
        else if (node.role() != Role::Leader)
            conn.send("ERR not_leader " + std::to_string(node.leader()));
        else if (!node.propose(cmd))
            conn.send("ERR busy");
        else {
            conn.term = node.state().term;
            conn.index = node.state().last();
            conn.deadline = Clock::now() + 1500ms;
            publish();
        }
    }

    bool service(Connection& conn, short events) {
        if (Clock::now() >= conn.deadline) {
            if (!conn.waiting()) return false;
            conn.index = 0;
            conn.send("ERR unknown");
            return true;
        }
        if (!events) return true;
        if (events & (POLLERR | POLLNVAL) || conn.waiting() || !conn.transfer()) return false;
        if (conn.pos != conn.buffer.size()) return true;
        std::string_view frame(conn.buffer.data() + 4, conn.pos - 4);
        if (conn.link == Link::Client) {
            client(conn, std::string(frame));
            return true;
        }
        Message m;
        try {
            m = decode(frame, c);
        } catch (const Invalid&) {
            return false;
        }
        if (conn.link == Link::Inbound) {
            if (m.kind != Kind::Vote && m.kind != Kind::PreVote && m.kind != Kind::Append &&
                m.kind != Kind::Install)
                return false;
            node.receive(m);
            publish(&conn);
            return true;
        }
        if (conn.peer != m.from || m.term < conn.term) return false;
        if (conn.request == Kind::Vote || conn.request == Kind::PreVote) {
            auto granted = conn.request == Kind::Vote ? Kind::Granted : Kind::PreGranted;
            if (m.kind != granted && m.kind != Kind::Denied) return false;
        } else if (!(m.kind == Kind::Ack && m.index == conn.index) &&
                   !(m.kind == Kind::Reject && m.index == conn.prev))
            return false;
        busy[m.from] = down[m.from] = false;
        conn.peer = 0;
        m.stamp = conn.stamp;
        node.receive(m);
        publish();
        return false;
    }

    void accept(const net::Fd& listener, Link link) {
        int fd = ::accept4(listener.fd(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            if (errno != EAGAIN && errno != EINTR && errno != ECONNABORTED)
                throw std::system_error(errno, std::generic_category(), "accept");
            return;
        }
        Connection conn{net::Fd(fd), link};
        auto count = std::count_if(sockets.begin(), sockets.end(),
                                   [link](const auto& x) { return x.link == link; });
        if (count < (link == Link::Client ? 128 : 16)) sockets.push_back(std::move(conn));
    }

public:
    Server(Cluster c, const std::string& path, Number threshold)
        : c(c), wal(path, c), node(c.id, c.size, std::random_device{}(), wal.recover(), threshold),
          busy(c.size + 1), down(c.size + 1) {}

    void run() {
        auto clients = net::listen_on(c.client(c.id));
        auto peers = net::listen_on(c.peer(c.id));
        auto tick = Clock::now() + 10ms;
        std::vector<pollfd> fds;
        while (!stopping) {
            fds = {{clients.fd(), POLLIN, 0}, {peers.fd(), POLLIN, 0}};
            for (auto& x : sockets)
                fds.push_back({x.fd.fd(),
                               short(x.waiting() ? 0
                                     : x.writing ? POLLOUT
                                                 : POLLIN),
                               0});
            if (::poll(fds.data(), fds.size(), 10) < 0) {
                if (errno == EINTR) continue;
                throw std::system_error(errno, std::generic_category(), "poll");
            }
            auto it = sockets.begin();
            for (size_t i = 2; i < fds.size(); ++i) {
                auto conn = it++;
                if (!service(*conn, fds[i].revents)) {
                    if (conn->peer) {
                        failed(conn->peer);
                        busy[conn->peer] = false;
                    }
                    sockets.erase(conn);
                }
            }
            if (fds[1].revents & POLLIN) accept(peers, Link::Inbound);
            if (fds[0].revents & POLLIN) accept(clients, Link::Client);
            auto now = Clock::now();
            if (now >= tick) {
                tick = std::max(tick + 10ms, now);
                node.tick();
                publish();
            }
        }
    }
};
} // namespace

int main(int argc, char** argv) try {
    if (argc > 2 && argc != 5 && argc != 6)
        throw std::invalid_argument(
            "usage: raftkv_server [base-port [size id data-dir [snapshot-interval]]]");
    Cluster c{argc > 1 ? parse_number(argv[1]) : 5000, 1, 1};
    std::string path = "data-" + std::to_string(c.port);
    if (argc >= 5) {
        c.size = parse_number(argv[2]);
        c.id = parse_number(argv[3]);
        path = argv[4];
    }
    c.validate();
    std::signal(SIGINT, stop);
    std::signal(SIGTERM, stop);
    Server(c, path, argc == 6 ? parse_number(argv[5]) : 256).run();
} catch (const std::exception& e) {
    std::cerr << "raftkv_server: " << e.what() << "\n";
    return 1;
}
