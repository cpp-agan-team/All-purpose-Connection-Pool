#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <stdexcept>

namespace {
struct lifecycle_connection {
    bool open = true;
};
} // namespace

UCP_TEST(ResetFailure_ReturnedConnectionIsRetired) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::connection_factory<lifecycle_connection> factory;
    factory.create = [&] {
        ++created;
        return lifecycle_connection{};
    };
    factory.reset = [](lifecycle_connection&) {
        throw std::runtime_error("reset failed");
    };
    factory.close = [&](lifecycle_connection& connection) {
        connection.open = false;
        ++closed;
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reset_on_return = true;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<lifecycle_connection> pool(factory, options);

    {
        auto connection = pool.borrow();
        UCP_EXPECT_TRUE(connection->open);
    }

    UCP_EXPECT_EQ(pool.stats().reset_failure_total, 1u);
    UCP_EXPECT_EQ(pool.stats().idle_connections, 0u);
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(Close_WakesFutureBorrowsAsClosed) {
    ucp::connection_factory<lifecycle_connection> factory;
    factory.create = [] { return lifecycle_connection{}; };
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<lifecycle_connection> pool(factory, options);
    pool.close();

    bool threw = false;
    try {
        (void)pool.borrow();
    } catch (const ucp::pool_closed&) {
        threw = true;
    }
    UCP_EXPECT_TRUE(threw);
}

UCP_TEST(Close_WaitsForAffinityExecutorCloseTaskBeforeReturning) {
    std::atomic<int> closed{0};
    std::mutex mutex;
    std::condition_variable queued_cv;
    std::function<void()> queued_task;

    ucp::connection_factory<lifecycle_connection> factory;
    factory.create = [] { return lifecycle_connection{}; };
    factory.close = [&](lifecycle_connection& connection) {
        connection.open = false;
        ++closed;
    };

    ucp::endpoint_config endpoint;
    endpoint.id = "affinity";
    endpoint.close = ucp::close_order::affinity_executor;

    ucp::pool_options options;
    options.max_size = 1;
    options.endpoints = {endpoint};
    options.resources.close_timeout = std::chrono::milliseconds(1);
    options.resources.close_executor = [&](std::function<void()> task) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            queued_task = std::move(task);
        }
        queued_cv.notify_all();
    };
    options.reaper_interval = std::chrono::milliseconds(0);

    ucp::connection_pool<lifecycle_connection> pool(factory, options);
    {
        auto connection = pool.borrow();
        UCP_EXPECT_TRUE(connection->open);
    }

    auto close_future = std::async(std::launch::async, [&] {
        pool.close();
    });

    std::function<void()> task;
    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] {
            return static_cast<bool>(queued_task);
        });
        UCP_EXPECT_TRUE(static_cast<bool>(queued_task));
        task = std::move(queued_task);
    }

    UCP_EXPECT_TRUE(
        close_future.wait_for(std::chrono::milliseconds(20)) == std::future_status::timeout);
    task();
    UCP_EXPECT_TRUE(
        close_future.wait_for(std::chrono::seconds(1)) == std::future_status::ready);
    close_future.get();

    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_EQ(pool.stats().close_timeout_total, 1u);
}

UCP_TEST(ReturnInvalidated_WaitsForAffinityExecutorCloseTaskBeforeReturning) {
    std::atomic<int> closed{0};
    std::mutex mutex;
    std::condition_variable queued_cv;
    std::function<void()> queued_task;

    ucp::connection_factory<lifecycle_connection> factory;
    factory.create = [] { return lifecycle_connection{}; };
    factory.close = [&](lifecycle_connection& connection) {
        connection.open = false;
        ++closed;
    };

    ucp::endpoint_config endpoint;
    endpoint.id = "affinity";
    endpoint.close = ucp::close_order::affinity_executor;

    ucp::pool_options options;
    options.max_size = 1;
    options.endpoints = {endpoint};
    options.resources.close_timeout = std::chrono::milliseconds(1);
    options.resources.timeout_policy = ucp::close_timeout_policy::wait_for_background;
    options.resources.close_executor = [&](std::function<void()> task) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            queued_task = std::move(task);
        }
        queued_cv.notify_all();
    };
    options.reaper_interval = std::chrono::milliseconds(0);

    ucp::connection_pool<lifecycle_connection> pool(factory, options);

    auto return_future = std::async(std::launch::async, [&] {
        auto connection = pool.borrow();
        connection.invalidate();
        connection.reset();
    });

    std::function<void()> task;
    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] {
            return static_cast<bool>(queued_task);
        });
        UCP_EXPECT_TRUE(static_cast<bool>(queued_task));
        task = std::move(queued_task);
    }

    UCP_EXPECT_TRUE(
        return_future.wait_for(std::chrono::milliseconds(20)) == std::future_status::timeout);
    task();
    UCP_EXPECT_TRUE(
        return_future.wait_for(std::chrono::seconds(1)) == std::future_status::ready);
    return_future.get();

    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_EQ(pool.stats().close_timeout_total, 1u);
}

UCP_TEST(ReturnInvalidated_AffinityExecutorThrowAfterRunningTaskDoesNotDoubleClose) {
    std::atomic<int> closed{0};

    ucp::connection_factory<lifecycle_connection> factory;
    factory.create = [] { return lifecycle_connection{}; };
    factory.close = [&](lifecycle_connection& connection) {
        connection.open = false;
        ++closed;
    };

    ucp::endpoint_config endpoint;
    endpoint.id = "affinity";
    endpoint.close = ucp::close_order::affinity_executor;

    ucp::pool_options options;
    options.max_size = 1;
    options.endpoints = {endpoint};
    options.resources.close_executor = [](std::function<void()> task) {
        task();
        throw std::runtime_error("executor failed after running close task");
    };
    options.reaper_interval = std::chrono::milliseconds(0);

    ucp::connection_pool<lifecycle_connection> pool(factory, options);
    {
        auto connection = pool.borrow();
        connection.invalidate();
    }

    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(Close_DetachAfterAffinityTimeoutDoesNotBlockClose) {
    std::atomic<int> closed{0};
    std::mutex mutex;
    std::condition_variable queued_cv;
    std::function<void()> queued_task;

    ucp::connection_factory<lifecycle_connection> factory;
    factory.create = [] { return lifecycle_connection{}; };
    factory.close = [&](lifecycle_connection& connection) {
        connection.open = false;
        ++closed;
    };

    ucp::endpoint_config endpoint;
    endpoint.id = "affinity";
    endpoint.close = ucp::close_order::affinity_executor;

    ucp::pool_options options;
    options.max_size = 1;
    options.endpoints = {endpoint};
    options.resources.close_timeout = std::chrono::milliseconds(1);
    options.resources.timeout_policy = ucp::close_timeout_policy::detach_after_timeout;
    options.resources.close_executor = [&](std::function<void()> task) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            queued_task = std::move(task);
        }
        queued_cv.notify_all();
    };
    options.reaper_interval = std::chrono::milliseconds(0);

    ucp::connection_pool<lifecycle_connection> pool(factory, options);
    {
        auto connection = pool.borrow();
        UCP_EXPECT_TRUE(connection->open);
    }

    auto close_future = std::async(std::launch::async, [&] {
        pool.close();
    });

    std::function<void()> task;
    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] {
            return static_cast<bool>(queued_task);
        });
        UCP_EXPECT_TRUE(static_cast<bool>(queued_task));
        task = std::move(queued_task);
    }

    UCP_EXPECT_TRUE(
        close_future.wait_for(std::chrono::seconds(1)) == std::future_status::ready);
    close_future.get();
    UCP_EXPECT_EQ(closed.load(), 0);
    UCP_EXPECT_EQ(pool.stats().close_timeout_total, 1u);

    task();
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(Close_FallbackSyncAfterAffinityTimeoutAvoidsDoubleClose) {
    std::atomic<int> closed{0};
    std::mutex mutex;
    std::condition_variable queued_cv;
    std::function<void()> queued_task;

    ucp::connection_factory<lifecycle_connection> factory;
    factory.create = [] { return lifecycle_connection{}; };
    factory.close = [&](lifecycle_connection& connection) {
        connection.open = false;
        ++closed;
    };

    ucp::endpoint_config endpoint;
    endpoint.id = "affinity";
    endpoint.close = ucp::close_order::affinity_executor;

    ucp::pool_options options;
    options.max_size = 1;
    options.endpoints = {endpoint};
    options.resources.close_timeout = std::chrono::milliseconds(1);
    options.resources.timeout_policy = ucp::close_timeout_policy::fallback_sync_after_timeout;
    options.resources.close_executor = [&](std::function<void()> task) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            queued_task = std::move(task);
        }
        queued_cv.notify_all();
    };
    options.reaper_interval = std::chrono::milliseconds(0);

    ucp::connection_pool<lifecycle_connection> pool(factory, options);
    {
        auto connection = pool.borrow();
        UCP_EXPECT_TRUE(connection->open);
    }

    auto close_future = std::async(std::launch::async, [&] {
        pool.close();
    });

    std::function<void()> task;
    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] {
            return static_cast<bool>(queued_task);
        });
        UCP_EXPECT_TRUE(static_cast<bool>(queued_task));
        task = std::move(queued_task);
    }

    UCP_EXPECT_TRUE(
        close_future.wait_for(std::chrono::seconds(1)) == std::future_status::ready);
    close_future.get();
    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_EQ(pool.stats().close_timeout_total, 1u);

    task();
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(Close_FromOtherPoolBackgroundStillWaitsForTargetBackgroundWork) {
    std::atomic<int> target_closed{0};
    std::atomic<bool> target_destroy_returned{false};
    std::promise<void> entered_create;
    auto entered_create_future = entered_create.get_future();
    std::promise<void> release_create;
    auto release_create_future = release_create.get_future().share();

    ucp::connection_factory<lifecycle_connection> target_factory;
    target_factory.create = [&] {
        entered_create.set_value();
        release_create_future.wait();
        return lifecycle_connection{};
    };
    target_factory.close = [&](lifecycle_connection&) {
        ++target_closed;
    };

    ucp::pool_options target_options;
    target_options.max_size = 1;
    target_options.reaper_interval = std::chrono::milliseconds(0);
    auto target_pool =
        std::make_unique<ucp::connection_pool<lifecycle_connection>>(
            target_factory, target_options);

    auto timed_out = target_pool->borrow_for(std::chrono::milliseconds(5));
    entered_create_future.wait();
    UCP_EXPECT_FALSE(timed_out.has_value());

    ucp::connection_factory<lifecycle_connection> owner_factory;
    owner_factory.create = [] { return lifecycle_connection{}; };
    owner_factory.close = [&](lifecycle_connection&) {
        target_pool.reset();
        target_destroy_returned.store(true, std::memory_order_release);
    };

    ucp::endpoint_config endpoint;
    endpoint.id = "owner";
    endpoint.close = ucp::close_order::affinity_executor;

    ucp::pool_options owner_options;
    owner_options.max_size = 1;
    owner_options.endpoints = {endpoint};
    owner_options.resources.close_executor = [](std::function<void()> task) {
        task();
    };
    owner_options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<lifecycle_connection> owner_pool(owner_factory, owner_options);
    {
        auto connection = owner_pool.borrow();
        UCP_EXPECT_TRUE(connection->open);
    }

    auto close_future = std::async(std::launch::async, [&] {
        owner_pool.close();
    });

    UCP_EXPECT_TRUE(
        close_future.wait_for(std::chrono::milliseconds(20)) == std::future_status::timeout);
    UCP_EXPECT_FALSE(target_destroy_returned.load(std::memory_order_acquire));

    release_create.set_value();
    UCP_EXPECT_TRUE(
        close_future.wait_for(std::chrono::seconds(1)) == std::future_status::ready);
    close_future.get();

    UCP_EXPECT_TRUE(target_destroy_returned.load(std::memory_order_acquire));
    UCP_EXPECT_EQ(target_closed.load(), 1);
}

UCP_TEST(Close_TimesOutWaitingForOrphanedCreateBackgroundWork) {
    std::atomic<int> closed{0};
    std::atomic<bool> entered_signalled{false};
    std::promise<void> entered_create;
    auto entered_create_future = entered_create.get_future();
    std::promise<void> release_create;
    auto release_create_future = release_create.get_future().share();
    std::mutex closed_mutex;
    std::condition_variable closed_cv;

    ucp::connection_factory<lifecycle_connection> factory;
    factory.create = [&] {
        if (!entered_signalled.exchange(true, std::memory_order_acq_rel)) {
            entered_create.set_value();
        }
        release_create_future.wait();
        return lifecycle_connection{};
    };
    factory.close = [&](lifecycle_connection&) {
        ++closed;
        closed_cv.notify_all();
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.resources.close_timeout = std::chrono::milliseconds(5);
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<lifecycle_connection> pool(factory, options);

    auto timed_out = pool.borrow_for(std::chrono::milliseconds(1));
    entered_create_future.wait();
    UCP_EXPECT_FALSE(timed_out.has_value());

    auto close_future = std::async(std::launch::async, [&] {
        pool.close();
    });
    UCP_EXPECT_TRUE(
        close_future.wait_for(std::chrono::seconds(1)) == std::future_status::ready);
    close_future.get();
    UCP_EXPECT_EQ(pool.stats().close_timeout_total, 1u);

    release_create.set_value();
    {
        std::unique_lock<std::mutex> lock(closed_mutex);
        closed_cv.wait_for(lock, std::chrono::seconds(1), [&] {
            return closed.load() == 1;
        });
    }
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(ForceShutdown_MarksActiveBorrowedConnectionInvalidAndRetiresOnReturn) {
    std::atomic<int> closed{0};
    std::atomic<int> invalidated_events{0};
    ucp::connection_factory<lifecycle_connection> factory;
    factory.create = [] { return lifecycle_connection{}; };
    factory.close = [&](lifecycle_connection& connection) {
        connection.open = false;
        ++closed;
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.shutdown = ucp::shutdown_policy::force;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.hooks.on_connection_invalidated = [&](const ucp::connection_event&) {
        ++invalidated_events;
    };
    ucp::connection_pool<lifecycle_connection> pool(factory, options);

    auto connection = pool.borrow();
    UCP_EXPECT_TRUE(connection.valid());
    UCP_EXPECT_TRUE(connection.is_valid());

    pool.close();

    UCP_EXPECT_FALSE(connection.valid());
    UCP_EXPECT_FALSE(connection.is_valid());
    UCP_EXPECT_EQ(invalidated_events.load(), 1);

    connection.reset();
    const auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.active_connections, 0u);
    UCP_EXPECT_EQ(stats.idle_connections, 0u);
    UCP_EXPECT_EQ(stats.invalidated_total, 1u);
    UCP_EXPECT_EQ(invalidated_events.load(), 1);
    UCP_EXPECT_EQ(closed.load(), 1);
}
