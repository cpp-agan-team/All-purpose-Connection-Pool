#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <stdexcept>
#include <string>

namespace {

struct resilience_connection {
    int id = 0;
    std::string endpoint_id;
};

ucp::endpoint_config endpoint(std::string id, std::string group) {
    ucp::endpoint_config config;
    config.id = std::move(id);
    config.group = std::move(group);
    config.weight = 1;
    return config;
}

} // namespace

UCP_TEST(ResilienceRetryBudget_StopsCreateRetriesWhenBudgetExhausted) {
    std::atomic<int> attempts{0};
    ucp::connection_factory<resilience_connection> factory;
    factory.create_for_endpoint = [&](const ucp::endpoint_config& endpoint_config) {
        ++attempts;
        throw std::runtime_error("synthetic create failure on " + endpoint_config.id);
        return resilience_connection{};
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.retry_initial_delay = std::chrono::milliseconds(1);
    options.retry_max_delay = std::chrono::milliseconds(1);
    options.retry_jitter = false;
    options.resilience.retry.enabled = true;
    options.resilience.retry.max_retries_per_window = 1;
    options.resilience.retry.window = std::chrono::seconds(1);
    options.endpoints = {endpoint("primary", "primary")};

    ucp::connection_pool<resilience_connection> pool(factory, options);

    bool failed = false;
    try {
        auto connection = pool.borrow_for(std::chrono::milliseconds(100));
        (void)connection;
    } catch (const ucp::connection_create_error&) {
        failed = true;
    }

    UCP_EXPECT_TRUE(failed);
    UCP_EXPECT_EQ(attempts.load(), 2);
    UCP_EXPECT_EQ(pool.stats().retry_budget_exhausted_total, 1u);
    UCP_EXPECT_TRUE(pool.to_prometheus("resilience").find(
                        "reason=\"retry_budget_exhausted\"") != std::string::npos);
}

UCP_TEST(ResilienceRetryDelay_MaxDelayCapsInitialDelay) {
    std::atomic<int> attempts{0};
    ucp::connection_factory<resilience_connection> factory;
    factory.create_for_endpoint = [&](const ucp::endpoint_config&) {
        ++attempts;
        throw std::runtime_error("synthetic create failure");
        return resilience_connection{};
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.retry_initial_delay = std::chrono::milliseconds(200);
    options.retry_max_delay = std::chrono::milliseconds(1);
    options.retry_jitter = false;
    options.circuit_breaker_failure_threshold = 0;
    options.endpoints = {endpoint("primary", "primary")};

    ucp::connection_pool<resilience_connection> pool(factory, options);

    bool completed_without_connection = false;
    try {
        auto connection = pool.borrow_for(std::chrono::milliseconds(150));
        completed_without_connection = !connection.has_value();
    } catch (const ucp::connection_create_error&) {
        completed_without_connection = true;
    }

    UCP_EXPECT_TRUE(completed_without_connection);
    UCP_EXPECT_TRUE(attempts.load() > 1);
}

UCP_TEST(ResilienceBrownout_ShedsLowPriorityAndAllowsHighPriority) {
    std::atomic<int> created{0};
    ucp::connection_factory<resilience_connection> factory;
    factory.create_for_endpoint = [&](const ucp::endpoint_config& endpoint_config) {
        return resilience_connection{++created, endpoint_config.id};
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.resilience.brownout.enabled = true;
    options.resilience.brownout.mode = ucp::brownout_mode::shed_low_priority;
    options.resilience.brownout.shed_below_priority = 10;
    options.endpoints = {endpoint("primary", "primary")};

    ucp::connection_pool<resilience_connection> pool(factory, options);

    ucp::borrow_options low;
    low.priority = 0;
    auto rejected = pool.try_borrow(low);

    ucp::borrow_options high;
    high.priority = 10;
    auto allowed = pool.borrow_for(std::chrono::milliseconds(50), high);

    UCP_EXPECT_FALSE(rejected.has_value());
    UCP_EXPECT_TRUE(allowed.has_value());
    UCP_EXPECT_EQ(pool.stats().brownout_rejected_total, 1u);
    UCP_EXPECT_TRUE(pool.dump_diagnostics_json().find(
                        "\"brownout_enabled\":true") != std::string::npos);
}

UCP_TEST(ResilienceFailover_RoutesToStandbyWhenPrimaryCircuitIsOpen) {
    std::atomic<int> created{0};
    ucp::connection_factory<resilience_connection> factory;
    factory.create_for_endpoint = [&](const ucp::endpoint_config& endpoint_config) {
        return resilience_connection{++created, endpoint_config.id};
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.circuit_breaker_failure_threshold = 1;
    options.circuit_breaker_open_interval = std::chrono::seconds(1);
    options.resilience.failover.enabled = true;
    options.resilience.failover.primary_group = "primary";
    options.resilience.failover.standby_group = "standby";
    options.endpoints = {
        endpoint("primary-a", "primary"),
        endpoint("standby-a", "standby"),
    };

    ucp::connection_pool<resilience_connection> pool(factory, options);
    pool.record_endpoint_latency("primary-a", std::chrono::milliseconds(1), false);

    auto connection = pool.borrow_for(std::chrono::milliseconds(50));

    UCP_EXPECT_TRUE(connection.has_value());
    UCP_EXPECT_EQ((*connection)->endpoint_id, std::string("standby-a"));
    UCP_EXPECT_EQ(pool.stats().failover_activated_total, 1u);
}

UCP_TEST(ResilienceRecoveryProbe_LimitsConcurrentHalfOpenCreates) {
    std::atomic<int> created{0};
    std::mutex mutex;
    std::condition_variable entered_cv;
    std::condition_variable release_cv;
    bool entered = false;
    bool release = false;

    ucp::connection_factory<resilience_connection> factory;
    factory.create_for_endpoint = [&](const ucp::endpoint_config& endpoint_config) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            entered = true;
            ++created;
        }
        entered_cv.notify_all();
        {
            std::unique_lock<std::mutex> lock(mutex);
            release_cv.wait(lock, [&] { return release; });
        }
        return resilience_connection{created.load(), endpoint_config.id};
    };

    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.circuit_breaker_failure_threshold = 1;
    options.circuit_breaker_open_interval = std::chrono::milliseconds(0);
    options.resilience.recovery.enabled = true;
    options.resilience.recovery.max_concurrent_probes = 1;
    options.endpoints = {endpoint("primary-a", "primary")};

    ucp::connection_pool<resilience_connection> pool(factory, options);
    pool.record_endpoint_latency("primary-a", std::chrono::milliseconds(1), false);

    auto first = std::async(std::launch::async, [&] {
        return pool.borrow_for(std::chrono::milliseconds(1000));
    });

    {
        std::unique_lock<std::mutex> lock(mutex);
        entered_cv.wait(lock, [&] { return entered; });
    }

    auto second = pool.borrow_for(std::chrono::milliseconds(5));
    UCP_EXPECT_FALSE(second.has_value());
    UCP_EXPECT_EQ(pool.stats().recovery_probe_total, 1u);

    {
        std::lock_guard<std::mutex> lock(mutex);
        release = true;
    }
    release_cv.notify_all();

    auto recovered = first.get();
    UCP_EXPECT_TRUE(recovered.has_value());
    UCP_EXPECT_EQ(pool.stats().recovery_probe_success_total, 1u);
    UCP_EXPECT_TRUE(pool.to_prometheus("resilience").find(
                        "ucp_recovery_probe_total") != std::string::npos);
}

UCP_TEST(ResilienceRecoveryProbe_TimeoutReleasesProbeSlot) {
    std::atomic<int> created{0};
    std::mutex mutex;
    std::condition_variable entered_cv;
    std::condition_variable release_cv;
    int entered = 0;
    bool release_first = false;

    ucp::connection_factory<resilience_connection> factory;
    factory.create_for_endpoint = [&](const ucp::endpoint_config& endpoint_config) {
        const auto attempt = ++created;
        if (attempt == 1) {
            {
                std::lock_guard<std::mutex> lock(mutex);
                ++entered;
            }
            entered_cv.notify_all();
            std::unique_lock<std::mutex> lock(mutex);
            release_cv.wait(lock, [&] { return release_first; });
        }
        return resilience_connection{attempt, endpoint_config.id};
    };

    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.circuit_breaker_failure_threshold = 1;
    options.circuit_breaker_open_interval = std::chrono::milliseconds(0);
    options.resilience.recovery.enabled = true;
    options.resilience.recovery.max_concurrent_probes = 1;
    options.endpoints = {endpoint("primary-a", "primary")};

    ucp::connection_pool<resilience_connection> pool(factory, options);
    pool.record_endpoint_latency("primary-a", std::chrono::milliseconds(1), false);

    auto first = std::async(std::launch::async, [&] {
        return pool.borrow_for(std::chrono::milliseconds(5));
    });
    {
        std::unique_lock<std::mutex> lock(mutex);
        entered_cv.wait_for(lock, std::chrono::seconds(1), [&] { return entered == 1; });
    }

    auto timed_out = first.get();
    UCP_EXPECT_FALSE(timed_out.has_value());
    UCP_EXPECT_EQ(pool.stats().recovery_probe_failure_total, 1u);

    auto second = pool.borrow_for(std::chrono::milliseconds(100));
    UCP_EXPECT_TRUE(second.has_value());
    UCP_EXPECT_EQ((*second)->id, 2);
    UCP_EXPECT_EQ(pool.stats().recovery_probe_success_total, 1u);

    {
        std::lock_guard<std::mutex> lock(mutex);
        release_first = true;
    }
    release_cv.notify_all();
}
