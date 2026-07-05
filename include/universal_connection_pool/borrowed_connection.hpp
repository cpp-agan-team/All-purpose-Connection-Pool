#pragma once

#include "universal_connection_pool/options.hpp"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace ucp {

template <class T>
class connection_pool;

template <class T>
class transaction_scope;

template <class T>
class session_guard;

namespace detail {
template <class T>
class pool_state;

template <class T>
struct connection_record;
} // namespace detail

template <class T>
class borrowed_connection {
public:
    borrowed_connection() noexcept = default;
    borrowed_connection(const borrowed_connection&) = delete;
    borrowed_connection& operator=(const borrowed_connection&) = delete;

    borrowed_connection(borrowed_connection&& other) noexcept;
    borrowed_connection& operator=(borrowed_connection&& other) noexcept;
    ~borrowed_connection();

    [[nodiscard]] T& get() noexcept;
    [[nodiscard]] const T& get() const noexcept;
    [[nodiscard]] T* operator->() noexcept;
    [[nodiscard]] const T* operator->() const noexcept;
    [[nodiscard]] T& operator*() noexcept;
    [[nodiscard]] const T& operator*() const noexcept;

    void invalidate() noexcept;
    void mark_protocol_state(resource_cleanliness state) noexcept;
    void mark_clean() noexcept;
    void mark_dirty_resettable() noexcept;
    void mark_dirty_unresettable() noexcept;
    void quarantine() noexcept;
    void pin(std::string pin_token) noexcept;
    void unpin() noexcept;
    [[nodiscard]] resource_cleanliness protocol_state() const noexcept;
    [[nodiscard]] transaction_scope<T> begin_transaction() noexcept;
    [[nodiscard]] session_guard<T> pin_session(std::string pin_token) noexcept;
    void reset() noexcept;
    [[nodiscard]] bool is_valid() const noexcept;
    [[nodiscard]] bool valid() const noexcept;
    explicit operator bool() const noexcept;

private:
    borrowed_connection(std::shared_ptr<detail::pool_state<T>> state,
                        std::shared_ptr<detail::connection_record<T>> record,
                        std::uint64_t lease_generation) noexcept;

    std::shared_ptr<detail::pool_state<T>> state_;
    std::shared_ptr<detail::connection_record<T>> record_;
    std::uint64_t lease_generation_ = 0;
    bool invalidated_ = false;

    friend class connection_pool<T>;
    friend class detail::pool_state<T>;
    friend class transaction_scope<T>;
    friend class session_guard<T>;
};

template <class T>
class transaction_scope {
public:
    transaction_scope() noexcept = default;
    transaction_scope(const transaction_scope&) = delete;
    transaction_scope& operator=(const transaction_scope&) = delete;
    transaction_scope(transaction_scope&& other) noexcept;
    transaction_scope& operator=(transaction_scope&& other) noexcept;
    ~transaction_scope();

    void commit() noexcept;
    void rollback() noexcept;
    void reset() noexcept;
    [[nodiscard]] bool active() const noexcept;

private:
    transaction_scope(std::shared_ptr<detail::pool_state<T>> state,
                      std::shared_ptr<detail::connection_record<T>> record,
                      std::uint64_t lease_generation) noexcept;

    std::shared_ptr<detail::pool_state<T>> state_;
    std::shared_ptr<detail::connection_record<T>> record_;
    std::uint64_t lease_generation_ = 0;
    bool active_ = false;

    friend class borrowed_connection<T>;
};

template <class T>
class session_guard {
public:
    session_guard() noexcept = default;
    session_guard(const session_guard&) = delete;
    session_guard& operator=(const session_guard&) = delete;
    session_guard(session_guard&& other) noexcept;
    session_guard& operator=(session_guard&& other) noexcept;
    ~session_guard();

    void release() noexcept;
    [[nodiscard]] bool active() const noexcept;

private:
    session_guard(std::shared_ptr<detail::pool_state<T>> state,
                  std::shared_ptr<detail::connection_record<T>> record,
                  std::uint64_t lease_generation,
                  std::string pin_token) noexcept;

    std::shared_ptr<detail::pool_state<T>> state_;
    std::shared_ptr<detail::connection_record<T>> record_;
    std::uint64_t lease_generation_ = 0;
    std::string pin_token_;
    bool active_ = false;

    friend class borrowed_connection<T>;
};

template <class T>
class stream_lease {
public:
    stream_lease() noexcept = default;
    stream_lease(const stream_lease&) = delete;
    stream_lease& operator=(const stream_lease&) = delete;

    stream_lease(stream_lease&& other) noexcept;
    stream_lease& operator=(stream_lease&& other) noexcept;
    ~stream_lease();

    [[nodiscard]] T& get() noexcept;
    [[nodiscard]] const T& get() const noexcept;
    [[nodiscard]] T* operator->() noexcept;
    [[nodiscard]] const T* operator->() const noexcept;
    [[nodiscard]] T& operator*() noexcept;
    [[nodiscard]] const T& operator*() const noexcept;

    void invalidate() noexcept;
    void drain_connection() noexcept;
    void reset() noexcept;
    [[nodiscard]] bool is_valid() const noexcept;
    [[nodiscard]] bool valid() const noexcept;
    explicit operator bool() const noexcept;

private:
    stream_lease(std::shared_ptr<detail::pool_state<T>> state,
                 std::shared_ptr<detail::connection_record<T>> record,
                 std::string tenant_id) noexcept;

    std::shared_ptr<detail::pool_state<T>> state_;
    std::shared_ptr<detail::connection_record<T>> record_;
    std::string tenant_id_;
    bool invalidated_ = false;

    friend class connection_pool<T>;
    friend class detail::pool_state<T>;
};

template <class T>
class shadow_connection {
public:
    shadow_connection() noexcept = default;
    shadow_connection(const shadow_connection&) = delete;
    shadow_connection& operator=(const shadow_connection&) = delete;
    shadow_connection(shadow_connection&&) noexcept = default;
    shadow_connection& operator=(shadow_connection&&) noexcept = default;
    ~shadow_connection() = default;

    shadow_connection(borrowed_connection<T> primary,
                      std::optional<borrowed_connection<T>> shadow) noexcept
        : primary_(std::move(primary)),
          shadow_(std::move(shadow)) {}

    [[nodiscard]] borrowed_connection<T>& primary() noexcept {
        return primary_;
    }

    [[nodiscard]] const borrowed_connection<T>& primary() const noexcept {
        return primary_;
    }

    [[nodiscard]] std::optional<borrowed_connection<T>>& shadow() noexcept {
        return shadow_;
    }

    [[nodiscard]] const std::optional<borrowed_connection<T>>& shadow() const noexcept {
        return shadow_;
    }

    [[nodiscard]] bool has_shadow() const noexcept {
        return shadow_.has_value() && shadow_->valid();
    }

    void reset() noexcept {
        shadow_.reset();
        primary_.reset();
    }

private:
    borrowed_connection<T> primary_;
    std::optional<borrowed_connection<T>> shadow_;
};

} // namespace ucp
