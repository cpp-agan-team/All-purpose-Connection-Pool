#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>

namespace {
struct health_connection {
    bool healthy = true;
    int id = 0;
};
} // namespace

UCP_TEST(ValidateOnBorrow_SkipsBrokenIdleConnectionAndCreatesReplacement) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::connection_factory<health_connection> factory;
    factory.create = [&] {
        const int id = ++created;
        return health_connection{id != 1, id};
    };
    factory.close = [&](health_connection&) {
        ++closed;
    };

    ucp::health_checker<health_connection> checker;
    checker.check = [](health_connection& connection) {
        return connection.healthy ? ucp::health_result::healthy()
                                  : ucp::health_result::broken("not healthy");
    };

    ucp::pool_options options;
    options.initial_size = 1;
    options.max_size = 2;
    options.validate_on_borrow = true;
    options.reaper_interval = std::chrono::milliseconds(0);

    ucp::connection_pool<health_connection> pool(factory, checker, options);
    auto connection = pool.borrow();

    UCP_EXPECT_TRUE(connection->healthy);
    UCP_EXPECT_EQ(connection->id, 2);
    UCP_EXPECT_EQ(pool.stats().health_failure_total, 1u);
    UCP_EXPECT_EQ(closed.load(), 1);
}
