#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <thread>
#include <vector>

namespace {
struct concurrent_connection {
    int id = 0;
};
} // namespace

UCP_TEST(ConcurrentBorrowReturn_PreservesCapacityAndCounters) {
    std::atomic<int> created{0};
    ucp::connection_factory<concurrent_connection> factory;
    factory.create = [&] { return concurrent_connection{++created}; };

    ucp::pool_options options;
    options.max_size = 4;
    options.initial_size = 4;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<concurrent_connection> pool(factory, options);

    constexpr int kThreads = 8;
    constexpr int kIterations = 200;
    std::vector<std::thread> threads;
    threads.reserve(kThreads);
    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([&] {
            for (int j = 0; j < kIterations; ++j) {
                auto connection = pool.borrow();
                UCP_EXPECT_TRUE(connection->id > 0);
            }
        });
    }
    for (auto& thread : threads) {
        thread.join();
    }

    auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.active_connections, 0u);
    UCP_EXPECT_TRUE(stats.total_connections <= 4);
    UCP_EXPECT_EQ(stats.borrowed_total, static_cast<std::uint64_t>(kThreads * kIterations));
}
