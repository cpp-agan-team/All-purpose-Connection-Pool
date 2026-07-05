#include "universal_connection_pool/connection_pool.hpp"

#include <iostream>

struct connection {
    int value = 42;
};

int main() {
    ucp::connection_factory<connection> factory;
    factory.create = [] { return connection{}; };

    ucp::connection_pool<connection> pool(factory);
    auto future = pool.borrow_async();
    auto conn = future.get();
    std::cout << conn->value << "\n";
}
