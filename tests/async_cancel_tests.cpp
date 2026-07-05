#include "test_utils.hpp"

#include "universal_connection_pool/async.hpp"
#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <functional>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <stop_token>
#include <thread>

namespace {

struct cancellable_connection {
    int id = 0;
};

template <class T>
class simple_task {
public:
    struct promise_type {
        std::promise<T> promise;

        simple_task get_return_object() {
            return simple_task(promise.get_future());
        }

        std::suspend_never initial_suspend() noexcept {
            return {};
        }

        std::suspend_never final_suspend() noexcept {
            return {};
        }

        void return_value(T value) {
            promise.set_value(std::move(value));
        }

        void unhandled_exception() {
            promise.set_exception(std::current_exception());
        }
    };

    explicit simple_task(std::future<T> future) : future_(std::move(future)) {}

    T get() {
        return future_.get();
    }

private:
    std::future<T> future_;
};

} // namespace

UCP_TEST(BorrowFor_WithStopTokenCancelsQueuedWaiter) {
    std::atomic<int> created{0};
    std::mutex mutex;
    std::condition_variable queued_cv;
    int queued = 0;

    ucp::connection_factory<cancellable_connection> factory;
    factory.create = [&] {
        return cancellable_connection{++created};
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.initial_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.hooks.on_borrow_queued = [&](const ucp::borrow_event&) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            ++queued;
        }
        queued_cv.notify_all();
    };

    ucp::connection_pool<cancellable_connection> pool(factory, options);
    auto held = pool.borrow();
    std::stop_source source;

    auto future = std::async(std::launch::async, [&] {
        return pool.borrow_for(std::chrono::seconds(5), source.get_token());
    });

    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued == 1; });
    }
    source.request_stop();

    auto cancelled = future.get();
    UCP_EXPECT_FALSE(cancelled.has_value());
    UCP_EXPECT_EQ(pool.stats().waiting_requests, 0u);
    UCP_EXPECT_EQ(pool.stats().borrow_cancelled_total, 1u);
}

UCP_TEST(BorrowFor_WithStopTokenCancelsSlowCreateWait) {
    std::atomic<int> closed{0};
    std::promise<void> entered_create;
    auto entered_create_future = entered_create.get_future();
    std::promise<void> release_create;
    auto release_create_future = release_create.get_future().share();
    std::mutex mutex;
    std::condition_variable closed_cv;

    ucp::connection_factory<cancellable_connection> factory;
    factory.create = [&] {
        entered_create.set_value();
        release_create_future.wait();
        return cancellable_connection{1};
    };
    factory.close = [&](cancellable_connection&) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            ++closed;
        }
        closed_cv.notify_all();
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<cancellable_connection> pool(factory, options);
    std::stop_source source;

    auto future = std::async(std::launch::async, [&] {
        return pool.borrow_for(std::chrono::seconds(5), source.get_token());
    });

    entered_create_future.wait();
    source.request_stop();
    auto cancelled = future.get();
    release_create.set_value();

    {
        std::unique_lock<std::mutex> lock(mutex);
        closed_cv.wait_for(lock, std::chrono::seconds(1), [&] { return closed.load() == 1; });
    }

    UCP_EXPECT_FALSE(cancelled.has_value());
    UCP_EXPECT_EQ(pool.stats().borrow_cancelled_total, 1u);
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(BorrowFor_OrphanedCreateLimitRejectsWhileTimedOutCreateIsStillRunning) {
    std::atomic<int> closed{0};
    std::promise<void> entered_create;
    auto entered_create_future = entered_create.get_future();
    std::promise<void> release_create;
    auto release_create_future = release_create.get_future().share();
    std::mutex mutex;
    std::condition_variable closed_cv;

    ucp::connection_factory<cancellable_connection> factory;
    factory.create = [&] {
        entered_create.set_value();
        release_create_future.wait();
        return cancellable_connection{1};
    };
    factory.close = [&](cancellable_connection&) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            ++closed;
        }
        closed_cv.notify_all();
    };

    ucp::pool_options options;
    options.max_size = 2;
    options.max_orphaned_creates = 1;
    options.retry_initial_delay = std::chrono::milliseconds(0);
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<cancellable_connection> pool(factory, options);

    auto timed_out = pool.borrow_for(std::chrono::milliseconds(5));
    entered_create_future.wait();
    UCP_EXPECT_FALSE(timed_out.has_value());

    bool rejected = false;
    try {
        (void)pool.borrow_for(std::chrono::milliseconds(5));
    } catch (const ucp::connection_create_error&) {
        rejected = true;
    }
    UCP_EXPECT_TRUE(rejected);

    release_create.set_value();
    {
        std::unique_lock<std::mutex> lock(mutex);
        closed_cv.wait_for(lock, std::chrono::seconds(1), [&] { return closed.load() == 1; });
    }
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(BorrowFor_OrphanedCreateCountsAgainstPoolCapacity) {
    std::atomic<int> create_calls{0};
    std::promise<void> entered_create;
    auto entered_create_future = entered_create.get_future();
    std::promise<void> release_create;
    auto release_create_future = release_create.get_future().share();

    ucp::connection_factory<cancellable_connection> factory;
    factory.create = [&] {
        ++create_calls;
        entered_create.set_value();
        release_create_future.wait();
        return cancellable_connection{1};
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.max_orphaned_creates = 64;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<cancellable_connection> pool(factory, options);

    auto timed_out = pool.borrow_for(std::chrono::milliseconds(5));
    entered_create_future.wait();
    UCP_EXPECT_FALSE(timed_out.has_value());

    auto blocked_by_capacity = pool.borrow_for(std::chrono::milliseconds(5));
    UCP_EXPECT_FALSE(blocked_by_capacity.has_value());
    UCP_EXPECT_EQ(create_calls.load(), 1);

    release_create.set_value();
}

UCP_TEST(BorrowFor_OrphanedCreateBudgetRejectsSecondSlowCreateBeforeTimeout) {
    std::atomic<int> create_calls{0};
    std::promise<void> entered_create;
    auto entered_create_future = entered_create.get_future();
    std::promise<void> release_create;
    auto release_create_future = release_create.get_future().share();

    ucp::connection_factory<cancellable_connection> factory;
    factory.create = [&] {
        const auto call = ++create_calls;
        if (call == 1) {
            entered_create.set_value();
            release_create_future.wait();
        }
        return cancellable_connection{call};
    };

    ucp::pool_options options;
    options.max_size = 2;
    options.max_orphaned_creates = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<cancellable_connection> pool(factory, options);

    auto first = std::async(std::launch::async, [&] {
        return pool.borrow_for(std::chrono::milliseconds(100));
    });
    entered_create_future.wait();

    bool rejected = false;
    try {
        (void)pool.borrow_for(std::chrono::milliseconds(5));
    } catch (const ucp::connection_create_error&) {
        rejected = true;
    }

    UCP_EXPECT_TRUE(rejected);
    UCP_EXPECT_EQ(create_calls.load(), 1);

    release_create.set_value();
    auto first_connection = first.get();
    UCP_EXPECT_TRUE(first_connection.has_value());
}

UCP_TEST(BorrowFor_ExtremeNegativeTimeoutIsImmediate) {
    std::atomic<int> create_calls{0};
    ucp::connection_factory<cancellable_connection> factory;
    factory.create = [&] {
        ++create_calls;
        return cancellable_connection{1};
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<cancellable_connection> pool(factory, options);

    auto borrowed = pool.borrow_for(std::chrono::milliseconds::min());
    UCP_EXPECT_FALSE(borrowed.has_value());
    auto stream = pool.borrow_stream_for(std::chrono::milliseconds::min());
    UCP_EXPECT_FALSE(stream.has_value());
    UCP_EXPECT_TRUE(pool.drain_endpoint_for("default", std::chrono::milliseconds::min()));
    UCP_EXPECT_EQ(create_calls.load(), 0);
}

UCP_TEST(PoolDestruction_WaitsForOrphanedCreateCleanup) {
    std::atomic<int> closed{0};
    std::promise<void> entered_create;
    auto entered_create_future = entered_create.get_future();
    std::promise<void> release_create;
    auto release_create_future = release_create.get_future().share();

    ucp::connection_factory<cancellable_connection> factory;
    factory.create = [&] {
        entered_create.set_value();
        release_create_future.wait();
        return cancellable_connection{1};
    };
    factory.close = [&](cancellable_connection&) {
        ++closed;
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    auto pool = std::make_unique<ucp::connection_pool<cancellable_connection>>(factory, options);

    auto timed_out = pool->borrow_for(std::chrono::milliseconds(5));
    entered_create_future.wait();
    UCP_EXPECT_FALSE(timed_out.has_value());

    auto destroy_future = std::async(std::launch::async, [&] {
        pool.reset();
    });
    UCP_EXPECT_TRUE(
        destroy_future.wait_for(std::chrono::milliseconds(20)) == std::future_status::timeout);

    release_create.set_value();
    UCP_EXPECT_TRUE(
        destroy_future.wait_for(std::chrono::seconds(1)) == std::future_status::ready);
    destroy_future.get();
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(BorrowAsync_UsesInjectedExecutor) {
    std::atomic<int> created{0};
    std::atomic<int> executor_calls{0};
    ucp::connection_factory<cancellable_connection> factory;
    factory.create = [&] {
        return cancellable_connection{++created};
    };

    ucp::pool_options options;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.async_executor = [&](std::function<void()> task) {
        ++executor_calls;
        task();
    };

    ucp::connection_pool<cancellable_connection> pool(factory, options);
    auto future = pool.borrow_async();
    auto connection = future.get();

    UCP_EXPECT_EQ(connection->id, 1);
    UCP_EXPECT_EQ(executor_calls.load(), 1);
}

UCP_TEST(AsyncFactory_CanBeUsedWithoutSynchronousCreateCallback) {
    std::atomic<int> created{0};
    ucp::connection_factory<cancellable_connection> factory;
    factory.create_async = [&] {
        std::promise<cancellable_connection> promise;
        promise.set_value(cancellable_connection{++created});
        return promise.get_future();
    };

    ucp::pool_options options;
    options.reaper_interval = std::chrono::milliseconds(0);

    ucp::connection_pool<cancellable_connection> pool(factory, options);
    auto connection = pool.borrow();

    UCP_EXPECT_EQ(connection->id, 1);
    UCP_EXPECT_EQ(created.load(), 1);
}

UCP_TEST(AsyncFactory_DeferredFutureIsRejectedWithoutRunningCreate) {
    std::atomic<int> created{0};
    ucp::connection_factory<cancellable_connection> factory;
    factory.create_async = [&] {
        return std::async(std::launch::deferred, [&] {
            return cancellable_connection{++created};
        });
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);

    ucp::connection_pool<cancellable_connection> pool(factory, options);

    bool rejected = false;
    try {
        (void)pool.borrow_for(std::chrono::milliseconds(5));
    } catch (const ucp::connection_create_error&) {
        rejected = true;
    }

    UCP_EXPECT_TRUE(rejected);
    UCP_EXPECT_EQ(created.load(), 0);
    UCP_EXPECT_EQ(pool.stats().create_failure_total, 1u);
}

UCP_TEST(FutureAwaitable_AwaitSuspendWaitsWithoutDetachedResumeHandle) {
    std::promise<int> promise;
    auto awaitable = ucp::make_awaitable(promise.get_future());
    UCP_EXPECT_TRUE(decltype(awaitable)::blocking_awaiter());

    auto suspended = std::async(std::launch::async, [&] {
        return awaitable.await_suspend(std::noop_coroutine());
    });
    UCP_EXPECT_TRUE(
        suspended.wait_for(std::chrono::milliseconds(20)) == std::future_status::timeout);

    promise.set_value(7);
    UCP_EXPECT_FALSE(suspended.get());
    UCP_EXPECT_EQ(awaitable.await_resume(), 7);
}

UCP_TEST(BorrowAwaitable_CanBeCoAwaitedFromCoroutine) {
    std::atomic<int> created{0};
    ucp::connection_factory<cancellable_connection> factory;
    factory.create = [&] {
        return cancellable_connection{++created};
    };

    ucp::pool_options options;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<cancellable_connection> pool(factory, options);

    auto borrow_in_coroutine = [&]() -> simple_task<int> {
        auto connection = co_await ucp::borrow_awaitable(pool);
        co_return connection->id;
    };

    auto task = borrow_in_coroutine();
    UCP_EXPECT_EQ(task.get(), 1);
}
