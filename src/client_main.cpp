

#include "raftkv/codec.hpp"
#include "raftkv/net/socket.hpp"
#include <iostream>
#include <string>

using raftkv::net::Fd;

int main(int argc, char** argv) try {
    if (argc < 4) {
        std::cerr << "usage: " << argv[0] << " <host> <port> <command...>\n"
                  << "  e.g. " << argv[0] << " 127.0.0.1 5000 SET foo bar\n";
        return 1;
    }

    const std::string host = argv[1];
    auto port = raftkv::parse_number(argv[2]);
    if (port > 65535) throw std::invalid_argument("invalid port");

    std::string command;
    for (int i = 3; i < argc; ++i) {
        if (i > 3) command += ' ';
        command += argv[i];
    }

    Fd sock = raftkv::net::connect_to(host, port);
    if (!sock.valid()) {
        std::cerr << "error: could not connect to " << host << ":" << port << "\n";
        return 1;
    }
    if (!raftkv::net::send_message(sock, command)) {
        std::cerr << "error: send failed, outcome unknown\n";
        return 1;
    }
    auto reply = raftkv::net::recv_message(sock);
    if (!reply) {
        std::cerr << "error: no reply, outcome unknown\n";
        return 1;
    }
    std::cout << *reply << "\n";
    return reply->compare(0, 4, "ERR ") == 0 ? 2 : 0;
} catch (const std::exception& e) {
    std::cerr << e.what() << "\n";
    return 1;
}
