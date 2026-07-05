#include "universal_connection_pool/connection_pool.hpp"

#include <iostream>
#include <string>

struct db_session {
    bool alive = true;
    int transaction_depth = 0;

    bool ping() const { return alive; }
    void execute(const std::string& sql) { std::cout << "sql: " << sql << "\n"; }
    void reset() { transaction_depth = 0; }
    void close() { alive = false; }
};

int main() {
    ucp::connection_factory<db_session> factory;
    factory.create = [] { return db_session{}; };
    factory.reset = [](db_session& session) { session.reset(); };
    factory.close = [](db_session& session) { session.close(); };

    ucp::health_checker<db_session> checker;
    checker.check = [](db_session& session) {
        return session.ping() ? ucp::health_result::healthy()
                              : ucp::health_result::broken("database ping failed");
    };

    ucp::pool_options options;
    options.min_size = 2;
    options.max_size = 8;
    options.initial_size = 2;
    options.validate_on_borrow = true;
    options.validate_on_return = true;

    ucp::connection_pool<db_session> pool(factory, checker, options);
    auto session = pool.borrow();
    session->execute("update account set balance = balance + 1");
}
