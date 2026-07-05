#pragma once

#include "universal_connection_pool/connection_pool.hpp"

#include <chrono>
#include <coroutine>
#include <future>
#include <memory>
#include <type_traits>
#include <utility>

namespace ucp {

template <class T>
class future_awaitable {
public:
    explicit future_awaitable(std::future<T> future) : future_(std::make_shared<std::future<T>>(std::move(future))) {}
    future_awaitable(const future_awaitable&) = delete;
    future_awaitable& operator=(const future_awaitable&) = delete;
    future_awaitable(future_awaitable&&) noexcept = default;
    future_awaitable& operator=(future_awaitable&&) noexcept = default;

    [[nodiscard]] bool await_ready() const {
        return future_->wait_for(std::chrono::milliseconds(0)) == std::future_status::ready;
    }

    [[nodiscard]] static constexpr bool blocking_awaiter() noexcept {
        return true;
    }

    // Synchronous awaiter: await_suspend waits on the current thread, then
    // resumes inline by returning false.
    bool await_suspend(std::coroutine_handle<>) {
        future_->wait();
        return false;
    }

    decltype(auto) await_resume() {
        if constexpr (std::is_void_v<T>) {
            future_->get();
        } else {
            return future_->get();
        }
    }

private:
    std::shared_ptr<std::future<T>> future_;
};

template <class T>
future_awaitable<T> make_awaitable(std::future<T> future) {
    return future_awaitable<T>(std::move(future));
}

template <class T>
future_awaitable<borrowed_connection<T>> borrow_awaitable(
    connection_pool<T>& pool,
    const borrow_options& options = {}) {
    return make_awaitable(pool.borrow_async(options));
}

} // namespace ucp
