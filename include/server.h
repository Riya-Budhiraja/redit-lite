#pragma once

#include "store.h"
#include "protocol.h"

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <unistd.h>
#include <fcntl.h>
#include <string>
#include <thread>
#include <atomic>
#include <iostream>
#include <cstring>
#include <vector>

namespace kvstore {

class TcpServer {
public:
    TcpServer(KVStore& store, uint16_t port = 6380)
        : store_(store), port_(port) {}

    ~TcpServer() { stop(); }

    bool start() {
        server_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (server_fd_ < 0) { perror("socket"); return false; }

        int opt = 1;
        ::setsockopt(server_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

        sockaddr_in addr{};
        addr.sin_family      = AF_INET;
        addr.sin_addr.s_addr = INADDR_ANY;
        addr.sin_port        = htons(port_);

        if (::bind(server_fd_, (sockaddr*)&addr, sizeof(addr)) < 0) {
            perror("bind"); return false;
        }
        if (::listen(server_fd_, 64) < 0) {
            perror("listen"); return false;
        }

        running_.store(true);
        accept_thread_ = std::thread([this]{ accept_loop(); });
        std::cout << "[server] Listening on port " << port_ << "\n";
        return true;
    }

    void stop() {
        running_.store(false);
        if (server_fd_ >= 0) { ::close(server_fd_); server_fd_ = -1; }
        if (accept_thread_.joinable()) accept_thread_.join();
    }

private:
    KVStore&            store_;
    uint16_t            port_;
    int                 server_fd_ = -1;
    std::atomic<bool>   running_{false};
    std::thread         accept_thread_;

    void accept_loop() {
        while (running_.load()) {
            sockaddr_in client_addr{};
            socklen_t   len = sizeof(client_addr);
            int client_fd = ::accept(server_fd_,
                                     (sockaddr*)&client_addr, &len);
            if (client_fd < 0) {
                if (running_.load()) perror("accept");
                break;
            }
            char ip[INET_ADDRSTRLEN];
            inet_ntop(AF_INET, &client_addr.sin_addr, ip, sizeof(ip));
            std::cout << "[server] New client: " << ip
                      << ":" << ntohs(client_addr.sin_port) << "\n";

            std::thread([this, client_fd]{ handle_client(client_fd); }).detach();
        }
    }

    void handle_client(int fd) {
        std::shared_ptr<Subscriber> sub;
        std::string channel;

        // Send welcome banner
        std::string banner = "+kvstore 1.0 — type HELP for commands\r\n";
        ::send(fd, banner.data(), banner.size(), 0);

        std::string buf;
        char tmp[4096];

        while (true) {
            ssize_t n = ::recv(fd, tmp, sizeof(tmp)-1, 0);
            if (n <= 0) break;
            tmp[n] = '\0';
            buf += tmp;

            size_t pos;
            while ((pos = buf.find('\n')) != std::string::npos) {
                std::string line = buf.substr(0, pos);
                buf = buf.substr(pos + 1);

                // Strip \r
                if (!line.empty() && line.back() == '\r')
                    line.pop_back();
                if (line.empty()) continue;

                if (line == "QUIT" || line == "quit" || line == "EXIT") {
                    ::close(fd);
                    return;
                }

                std::string resp = process(store_, line, sub, channel);
                if (!resp.empty())
                    ::send(fd, resp.data(), resp.size(), 0);
            }
        }
        if (sub) store_.unsubscribe(channel, sub);
        ::close(fd);
        std::cout << "[server] Client disconnected\n";
    }
};

} // namespace kvstore
