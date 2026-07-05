#include "universal_connection_pool/connection_pool.hpp"

#include <iostream>
#include <string>

struct client {
    std::string endpoint;
};

int main() {
    ucp::pool_options options;
    options.max_size = 4;
    options.routing = ucp::routing_policy::read_write_split;
    options.endpoints = {
        ucp::endpoint_config{.id = "primary", .role = ucp::endpoint_role::write, .weight = 100},
        ucp::endpoint_config{.id = "replica-a", .role = ucp::endpoint_role::read, .weight = 50},
        ucp::endpoint_config{.id = "replica-b", .role = ucp::endpoint_role::read, .weight = 50},
    };

    ucp::connection_factory<client> factory;
    factory.create_for_endpoint = [](const ucp::endpoint_config& endpoint) {
        return client{endpoint.id};
    };

    ucp::connection_pool<client> pool(factory, options);
    auto read_conn = pool.borrow(ucp::borrow_options{.intent = ucp::borrow_intent::read});
    auto write_conn = pool.borrow(ucp::borrow_options{.intent = ucp::borrow_intent::write});

    std::cout << "read endpoint: " << read_conn->endpoint << "\n";
    std::cout << "write endpoint: " << write_conn->endpoint << "\n";
}
