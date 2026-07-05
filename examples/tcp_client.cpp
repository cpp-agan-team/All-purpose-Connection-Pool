#include "universal_connection_pool/connection_pool.hpp"

#include <iostream>
#include <string>

struct tcp_like_client {
    std::string host;
    int port = 0;
    bool connected = true;

    void send(const std::string& payload) {
        std::cout << host << ":" << port << " <- " << payload << "\n";
    }
};

int main() {
    ucp::connection_factory<tcp_like_client> factory;
    factory.create = [] {
        return tcp_like_client{"127.0.0.1", 9000, true};
    };
    factory.close = [](tcp_like_client& client) {
        client.connected = false;
    };

    ucp::pool_options options;
    options.max_size = 2;
    options.borrow_timeout = std::chrono::milliseconds(100);

    ucp::connection_pool<tcp_like_client> pool(factory, options);
    auto client = pool.borrow();
    client->send("ping");
}
