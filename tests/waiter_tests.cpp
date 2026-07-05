#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <mutex>
#include <string>
#include <vector>

namespace {
struct wait_connection {
    int id = 0;
};
} // namespace

UCP_TEST(BorrowFor_WhenCapacityUnavailable_TimesOutWithoutLeakingWaiter) {
    std::atomic<int> created{0};
    ucp::connection_factory<wait_connection> factory;
    factory.create = [&] { return wait_connection{++created}; };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<wait_connection> pool(factory, options);

    auto held = pool.borrow();
    auto waited = pool.borrow_for(std::chrono::milliseconds(5));

    UCP_EXPECT_FALSE(waited.has_value());
    UCP_EXPECT_EQ(pool.stats().waiting_requests, 0u);
    UCP_EXPECT_EQ(pool.stats().borrow_timeout_total, 1u);
}

UCP_TEST(PriorityWaitPolicy_HighPriorityWaiterBorrowsFirst) {
    std::atomic<int> created{0};
    ucp::connection_factory<wait_connection> factory;
    factory.create = [&] { return wait_connection{++created}; };

    std::mutex mutex;
    std::condition_variable queued_cv;
    int queued = 0;
    std::vector<std::string> order;

    ucp::pool_options options;
    options.max_size = 1;
    options.initial_size = 1;
    options.wait = ucp::wait_policy::priority;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.hooks.on_borrow_queued = [&](const ucp::borrow_event&) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            ++queued;
        }
        queued_cv.notify_all();
    };

    ucp::connection_pool<wait_connection> pool(factory, options);
    auto held = pool.borrow();

    auto low = std::async(std::launch::async, [&] {
        ucp::borrow_options borrow_options;
        borrow_options.priority = 1;
        auto connection = pool.borrow_for(std::chrono::milliseconds(1000), borrow_options);
        if (connection) {
            std::lock_guard<std::mutex> lock(mutex);
            order.push_back("low");
        }
    });

    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 1; });
    }

    auto high = std::async(std::launch::async, [&] {
        ucp::borrow_options borrow_options;
        borrow_options.priority = 10;
        auto connection = pool.borrow_for(std::chrono::milliseconds(1000), borrow_options);
        if (connection) {
            std::lock_guard<std::mutex> lock(mutex);
            order.push_back("high");
        }
    });

    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 2; });
    }

    held.reset();
    high.get();
    low.get();

    UCP_EXPECT_EQ(order.size(), 2u);
    UCP_EXPECT_EQ(order[0], std::string("high"));
    UCP_EXPECT_EQ(order[1], std::string("low"));
    UCP_EXPECT_EQ(pool.stats().waiting_requests, 0u);
}

UCP_TEST(FairWaitPolicy_FirstQueuedWaiterBorrowsFirst) {
    std::atomic<int> created{0};
    ucp::connection_factory<wait_connection> factory;
    factory.create = [&] { return wait_connection{++created}; };

    std::mutex mutex;
    std::condition_variable queued_cv;
    int queued = 0;
    std::vector<std::string> order;

    ucp::pool_options options;
    options.max_size = 1;
    options.initial_size = 1;
    options.wait = ucp::wait_policy::fair;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.hooks.on_borrow_queued = [&](const ucp::borrow_event&) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            ++queued;
        }
        queued_cv.notify_all();
    };

    ucp::connection_pool<wait_connection> pool(factory, options);
    auto held = pool.borrow();

    auto first = std::async(std::launch::async, [&] {
        auto connection = pool.borrow_for(std::chrono::milliseconds(1000));
        if (connection) {
            std::lock_guard<std::mutex> lock(mutex);
            order.push_back("first");
        }
    });

    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 1; });
    }

    auto second = std::async(std::launch::async, [&] {
        auto connection = pool.borrow_for(std::chrono::milliseconds(1000));
        if (connection) {
            std::lock_guard<std::mutex> lock(mutex);
            order.push_back("second");
        }
    });

    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 2; });
    }

    held.reset();
    first.get();
    second.get();

    UCP_EXPECT_EQ(order.size(), 2u);
    UCP_EXPECT_EQ(order[0], std::string("first"));
    UCP_EXPECT_EQ(order[1], std::string("second"));
    UCP_EXPECT_EQ(pool.stats().waiting_requests, 0u);
}

UCP_TEST(FairWaitPolicy_DifferentEndpointLanesDoNotHeadOfLineBlock) {
    std::atomic<int> created{0};
    ucp::connection_factory<wait_connection> factory;
    factory.create = [&] { return wait_connection{++created}; };

    std::mutex mutex;
    std::condition_variable queued_cv;
    int queued = 0;

    ucp::endpoint_config endpoint_a;
    endpoint_a.id = "a";
    endpoint_a.max_size = 1;
    ucp::endpoint_config endpoint_b;
    endpoint_b.id = "b";
    endpoint_b.max_size = 1;

    ucp::pool_options options;
    options.max_size = 2;
    options.endpoints = {endpoint_a, endpoint_b};
    options.wait = ucp::wait_policy::fair;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.hooks.on_borrow_queued = [&](const ucp::borrow_event&) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            ++queued;
        }
        queued_cv.notify_all();
    };

    ucp::connection_pool<wait_connection> pool(factory, options);
    ucp::borrow_options borrow_a;
    borrow_a.endpoint_hint = "a";
    ucp::borrow_options borrow_b;
    borrow_b.endpoint_hint = "b";

    auto held_a = pool.borrow(borrow_a);
    auto held_b = pool.borrow(borrow_b);

    auto waiting_a = std::async(std::launch::async, [&] {
        return pool.borrow_for(std::chrono::seconds(1), borrow_a);
    });
    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 1; });
    }

    auto waiting_b = std::async(std::launch::async, [&] {
        return pool.borrow_for(std::chrono::seconds(1), borrow_b);
    });
    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 2; });
    }

    held_b.reset();
    UCP_EXPECT_TRUE(
        waiting_b.wait_for(std::chrono::milliseconds(200)) == std::future_status::ready);
    auto borrowed_b = waiting_b.get();
    UCP_EXPECT_TRUE(borrowed_b.has_value());
    borrowed_b.reset();

    held_a.reset();
    UCP_EXPECT_TRUE(
        waiting_a.wait_for(std::chrono::seconds(1)) == std::future_status::ready);
    auto borrowed_a = waiting_a.get();
    UCP_EXPECT_TRUE(borrowed_a.has_value());
}

UCP_TEST(FairWaitPolicy_TenantQuotaDoesNotHeadOfLineBlockOtherTenant) {
    std::atomic<int> created{0};
    ucp::connection_factory<wait_connection> factory;
    factory.create = [&] { return wait_connection{++created}; };

    std::mutex mutex;
    std::condition_variable queued_cv;
    int queued = 0;

    ucp::tenant_quota quota;
    quota.tenant_id = "tenant-a";
    quota.max_active = 1;
    quota.overflow = ucp::quota_overflow_policy::queue;

    ucp::pool_options options;
    options.max_size = 2;
    options.wait = ucp::wait_policy::fair;
    options.tenant_quotas = {quota};
    options.reaper_interval = std::chrono::milliseconds(0);
    options.hooks.on_borrow_queued = [&](const ucp::borrow_event&) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            ++queued;
        }
        queued_cv.notify_all();
    };

    ucp::connection_pool<wait_connection> pool(factory, options);
    ucp::borrow_options tenant_a;
    tenant_a.tenant_id = "tenant-a";
    ucp::borrow_options tenant_b;
    tenant_b.tenant_id = "tenant-b";

    auto held_a = pool.borrow(tenant_a);

    auto waiting_a = std::async(std::launch::async, [&] {
        return pool.borrow_for(std::chrono::seconds(1), tenant_a);
    });
    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 1; });
    }

    auto waiting_b = std::async(std::launch::async, [&] {
        return pool.borrow_for(std::chrono::seconds(1), tenant_b);
    });

    UCP_EXPECT_TRUE(
        waiting_b.wait_for(std::chrono::milliseconds(200)) == std::future_status::ready);
    auto borrowed_b = waiting_b.get();
    UCP_EXPECT_TRUE(borrowed_b.has_value());
    borrowed_b.reset();

    held_a.reset();
    UCP_EXPECT_TRUE(
        waiting_a.wait_for(std::chrono::seconds(1)) == std::future_status::ready);
    auto borrowed_a = waiting_a.get();
    UCP_EXPECT_TRUE(borrowed_a.has_value());
}

UCP_TEST(PriorityWaitPolicy_UnusedHashKeyDoesNotSplitPriorityLane) {
    std::atomic<int> created{0};
    ucp::connection_factory<wait_connection> factory;
    factory.create = [&] { return wait_connection{++created}; };

    std::mutex mutex;
    std::condition_variable queued_cv;
    int queued = 0;
    std::vector<std::string> order;

    ucp::pool_options options;
    options.max_size = 1;
    options.initial_size = 1;
    options.wait = ucp::wait_policy::priority;
    options.routing = ucp::routing_policy::single;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.hooks.on_borrow_queued = [&](const ucp::borrow_event&) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            ++queued;
        }
        queued_cv.notify_all();
    };

    ucp::connection_pool<wait_connection> pool(factory, options);
    auto held = pool.borrow();

    auto low = std::async(std::launch::async, [&] {
        ucp::borrow_options borrow_options;
        borrow_options.priority = 1;
        borrow_options.hash_key = 1001;
        auto connection = pool.borrow_for(std::chrono::seconds(1), borrow_options);
        if (connection) {
            std::lock_guard<std::mutex> lock(mutex);
            order.push_back("low");
        }
    });
    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 1; });
    }

    auto high = std::async(std::launch::async, [&] {
        ucp::borrow_options borrow_options;
        borrow_options.priority = 10;
        borrow_options.hash_key = 2002;
        auto connection = pool.borrow_for(std::chrono::seconds(1), borrow_options);
        if (connection) {
            std::lock_guard<std::mutex> lock(mutex);
            order.push_back("high");
        }
    });
    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 2; });
    }

    held.reset();
    high.get();
    low.get();

    UCP_EXPECT_EQ(order.size(), 2u);
    UCP_EXPECT_EQ(order[0], std::string("high"));
    UCP_EXPECT_EQ(order[1], std::string("low"));
}

UCP_TEST(PriorityWaitPolicy_UnusedAffinityFieldsDoNotSplitPriorityLane) {
    std::atomic<int> created{0};
    ucp::connection_factory<wait_connection> factory;
    factory.create = [&] { return wait_connection{++created}; };

    std::mutex mutex;
    std::condition_variable queued_cv;
    int queued = 0;
    std::vector<std::string> order;

    ucp::pool_options options;
    options.max_size = 1;
    options.initial_size = 1;
    options.wait = ucp::wait_policy::priority;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.hooks.on_borrow_queued = [&](const ucp::borrow_event&) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            ++queued;
        }
        queued_cv.notify_all();
    };

    ucp::connection_pool<wait_connection> pool(factory, options);
    auto held = pool.borrow();

    auto low = std::async(std::launch::async, [&] {
        ucp::borrow_options borrow_options;
        borrow_options.priority = 1;
        borrow_options.affinity.kind = ucp::resource_affinity_kind::thread;
        borrow_options.affinity.numa_node = 1;
        auto connection = pool.borrow_for(std::chrono::seconds(1), borrow_options);
        if (connection) {
            std::lock_guard<std::mutex> lock(mutex);
            order.push_back("low");
        }
    });
    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 1; });
    }

    auto high = std::async(std::launch::async, [&] {
        ucp::borrow_options borrow_options;
        borrow_options.priority = 10;
        borrow_options.affinity.kind = ucp::resource_affinity_kind::thread;
        borrow_options.affinity.numa_node = 2;
        auto connection = pool.borrow_for(std::chrono::seconds(1), borrow_options);
        if (connection) {
            std::lock_guard<std::mutex> lock(mutex);
            order.push_back("high");
        }
    });
    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 2; });
    }

    held.reset();
    high.get();
    low.get();

    UCP_EXPECT_EQ(order.size(), 2u);
    UCP_EXPECT_EQ(order[0], std::string("high"));
    UCP_EXPECT_EQ(order[1], std::string("low"));
}

UCP_TEST(CustomOverload_WhenHookRejects_DoesNotQueueWaiter) {
    std::atomic<int> created{0};
    std::atomic<int> overload_calls{0};
    std::uint64_t observed_total = 0;
    std::uint64_t observed_active = 0;
    ucp::connection_factory<wait_connection> factory;
    factory.create = [&] { return wait_connection{++created}; };

    ucp::pool_options options;
    options.max_size = 1;
    options.initial_size = 1;
    options.overload = ucp::overload_policy::custom;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.custom_overload = [&](const ucp::overload_context& context) {
        ++overload_calls;
        observed_total = context.total_connections;
        observed_active = context.active_connections;
        return ucp::overload_decision{ucp::overload_action::reject};
    };

    ucp::connection_pool<wait_connection> pool(factory, options);
    auto held = pool.borrow();
    auto rejected = pool.borrow_for(std::chrono::milliseconds(1000));

    UCP_EXPECT_FALSE(rejected.has_value());
    UCP_EXPECT_EQ(overload_calls.load(), 1);
    UCP_EXPECT_EQ(observed_total, 1u);
    UCP_EXPECT_EQ(observed_active, 1u);
    UCP_EXPECT_EQ(pool.stats().waiting_requests, 0u);
    UCP_EXPECT_EQ(pool.stats().borrow_timeout_total, 1u);
}
