#pragma once

#include "universal_connection_pool/options.hpp"

#include <functional>
#include <future>
#include <stdexcept>
#include <string>
#include <utility>

namespace ucp {

template <class T>
struct connection_factory {
    std::function<T()> create;
    std::function<T(const endpoint_config&)> create_for_endpoint;
    std::function<T(const security_context&)> create_with_security;
    std::function<T(const endpoint_config&, const security_context&)> create_for_endpoint_with_security;
    std::function<std::future<T>()> create_async;
    std::function<std::future<T>(const endpoint_config&)> create_async_for_endpoint;
    std::function<std::future<T>(const security_context&)> create_async_with_security;
    std::function<std::future<T>(const endpoint_config&, const security_context&)> create_async_for_endpoint_with_security;
    std::function<void(T&)> reset;
    std::function<reset_result(T&)> protocol_reset;
    std::function<return_decision(T&)> inspect_return;
    std::function<void(T&)> close;
    std::function<std::string(const T&)> describe;

    [[nodiscard]] T make(const endpoint_config& endpoint) const {
        return make(endpoint, security_context{});
    }

    [[nodiscard]] T make(const endpoint_config& endpoint, const security_context& security) const {
        if (create_for_endpoint_with_security) {
            return create_for_endpoint_with_security(endpoint, security);
        }
        if (create_with_security) {
            return create_with_security(security);
        }
        if (create_for_endpoint) {
            return create_for_endpoint(endpoint);
        }
        if (create) {
            return create();
        }
        if (create_async_for_endpoint_with_security) {
            return create_async_for_endpoint_with_security(endpoint, security).get();
        }
        if (create_async_with_security) {
            return create_async_with_security(security).get();
        }
        if (create_async_for_endpoint) {
            return create_async_for_endpoint(endpoint).get();
        }
        if (create_async) {
            return create_async().get();
        }
        throw std::runtime_error("connection_factory has no create callback");
    }

    [[nodiscard]] bool has_create() const noexcept {
        return create || create_for_endpoint ||
            create_with_security || create_for_endpoint_with_security ||
            create_async || create_async_for_endpoint ||
            create_async_with_security || create_async_for_endpoint_with_security;
    }

    [[nodiscard]] bool has_async_create() const noexcept {
        return create_async || create_async_for_endpoint ||
            create_async_with_security || create_async_for_endpoint_with_security;
    }

    [[nodiscard]] bool has_reset() const noexcept {
        return reset || protocol_reset;
    }

    [[nodiscard]] std::future<T> make_async(const endpoint_config& endpoint) const {
        return make_async(endpoint, security_context{});
    }

    [[nodiscard]] std::future<T> make_async(const endpoint_config& endpoint,
                                            const security_context& security) const {
        if (create_async_for_endpoint_with_security) {
            return create_async_for_endpoint_with_security(endpoint, security);
        }
        if (create_async_with_security) {
            return create_async_with_security(security);
        }
        if (create_async_for_endpoint) {
            return create_async_for_endpoint(endpoint);
        }
        if (create_async) {
            return create_async();
        }
        throw std::runtime_error("connection_factory has no async create callback");
    }

    void reset_connection(T& connection) const {
        if (reset) {
            reset(connection);
        }
    }

    reset_result reset_protocol(T& connection) const {
        if (protocol_reset) {
            return protocol_reset(connection);
        }
        if (reset) {
            reset(connection);
            return reset_result::success;
        }
        return reset_result::unsupported;
    }

    return_decision inspect_return_state(T& connection) const {
        if (inspect_return) {
            return inspect_return(connection);
        }
        return return_decision{};
    }

    void close_connection(T& connection) const noexcept {
        if (!close) {
            return;
        }
        try {
            close(connection);
        } catch (...) {
        }
    }
};

} // namespace ucp
