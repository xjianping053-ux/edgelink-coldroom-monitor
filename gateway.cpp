#include <arpa/inet.h>
#include <cstdio>
#include <sys/socket.h>
#include <unistd.h>
#include <string>

int main() {
    const int server = socket(AF_INET, SOCK_STREAM, 0);
    if (server == -1) {
        std::perror("socket");
        return 1;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(9000);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (bind(server, reinterpret_cast<const sockaddr*>(&address),
             sizeof(address)) == -1) {
        std::perror("bind");
        close(server);
        return 1;
    }

    if (listen(server, 8) == -1) {
        std::perror("listen");
        close(server);
        return 1;
    }

    std::puts("Waiting for a client on 127.0.0.1:9000");

    while(true){
        const int client = accept(server, nullptr, nullptr);
        if (client == -1) {
            std::perror("accept");
            close(server);
            return 1;
        }

        std::puts("client connected");
        std::string received;
        char buffer[256];

        while (true) {
            const ssize_t count = recv(client, buffer, sizeof(buffer), 0);
            if (count == -1) {
                std::perror("recv");
                break;
            }
            if (count == 0) {
                break;
            }

            received.append(buffer, static_cast<std::size_t>(count));

            while (true) {
                const auto newline = received.find('\n');
                if (newline == std::string::npos) {
                    break;
                }

                std::printf("received: %s\n", received.substr(0, newline).c_str());
                received.erase(0, newline + 1);

                if (send(client, "OK\n", 3, MSG_NOSIGNAL) == -1) {
                    std::perror("send");
                    close(client);
                    close(server);
                    return 1;
                }
            }
        }
        close(client);
    }
}
