#include "universal_connection_pool/connection_pool.hpp"

#include <iostream>
#include <string>

struct fake_connection {
    int id = 0;
    bool open = true;

    std::string query(const std::string& sql) {
        return open ? "conn#" + std::to_string(id) + ": " + sql : "closed";
    }

    void reset_session() {}
    void close() { open = false; }
};

int main() {
    int next_id = 1;
    ucp::connection_factory<fake_connection> factory;
    factory.create = [&] {
        return fake_connection{next_id++, true};
    };
    factory.reset = [](fake_connection& conn) {
        conn.reset_session();
    };
    factory.close = [](fake_connection& conn) {
        conn.close();
    };

    ucp::pool_options options;
    options.min_size = 1;
    options.max_size = 4;
    options.initial_size = 1;

    ucp::connection_pool<fake_connection> pool(factory, options);
    auto conn = pool.borrow();
    std::cout << conn->query("select 1") << "\n";
    std::cout << pool.dump_json() << "\n";
}
