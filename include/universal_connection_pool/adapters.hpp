#pragma once

#include "universal_connection_pool/factory.hpp"
#include "universal_connection_pool/health_check.hpp"

#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

namespace ucp {

enum class adapter_kind {
    database,
    http,
    websocket,
    rpc,
    message_queue,
    cache,
    object_storage,
    device,
    search,
    custom
};

enum class adapter_maturity {
    experimental,
    beta,
    stable
};

enum class adapter_capability {
    health_check,
    reset,
    protocol_contract,
    transactions,
    pipeline,
    multiplexing,
    endpoint_routing,
    credential_rotation,
    thread_affinity,
    exclusive_resource
};

struct adapter_metadata {
    std::string name;
    adapter_kind kind = adapter_kind::custom;
    adapter_maturity maturity = adapter_maturity::experimental;
    std::vector<adapter_capability> capabilities;
    protocol_contract contract;
    std::string summary;
    std::vector<std::string> supported_scenarios;
    std::vector<std::string> not_recommended_for;
};

class adapter_registry {
public:
    void add(adapter_metadata metadata) {
        entries_.push_back(std::move(metadata));
    }

    [[nodiscard]] const adapter_metadata* find(std::string_view name) const noexcept {
        for (const auto& entry : entries_) {
            if (entry.name == name) {
                return &entry;
            }
        }
        return nullptr;
    }

    [[nodiscard]] std::vector<adapter_metadata> by_kind(adapter_kind kind) const {
        std::vector<adapter_metadata> matches;
        for (const auto& entry : entries_) {
            if (entry.kind == kind) {
                matches.push_back(entry);
            }
        }
        return matches;
    }

    [[nodiscard]] std::vector<adapter_metadata> by_maturity(adapter_maturity maturity) const {
        std::vector<adapter_metadata> matches;
        for (const auto& entry : entries_) {
            if (entry.maturity == maturity) {
                matches.push_back(entry);
            }
        }
        return matches;
    }

    [[nodiscard]] const std::vector<adapter_metadata>& entries() const noexcept {
        return entries_;
    }

private:
    std::vector<adapter_metadata> entries_;
};

namespace detail {

template <class Traits, class = void>
struct has_metadata : std::false_type {};

template <class Traits>
struct has_metadata<Traits, std::void_t<decltype(Traits::metadata())>> : std::true_type {};

template <class Traits, class = void>
struct has_adapter_contract : std::false_type {};

template <class Traits>
struct has_adapter_contract<Traits, std::void_t<decltype(Traits::contract())>> : std::true_type {};

template <class Traits, class T, class = void>
struct has_protocol_reset : std::false_type {};

template <class Traits, class T>
struct has_protocol_reset<Traits, T, std::void_t<decltype(Traits::protocol_reset(std::declval<T&>()))>>
    : std::true_type {};

template <class Traits, class T, class = void>
struct has_inspect_return : std::false_type {};

template <class Traits, class T>
struct has_inspect_return<Traits, T, std::void_t<decltype(Traits::inspect_return(std::declval<T&>()))>>
    : std::true_type {};

template <class Traits, class = void>
struct has_name : std::false_type {};

template <class Traits>
struct has_name<Traits, std::void_t<decltype(Traits::name())>> : std::true_type {};

inline const char* adapter_kind_name(adapter_kind kind) noexcept {
    switch (kind) {
        case adapter_kind::database:
            return "database";
        case adapter_kind::http:
            return "http";
        case adapter_kind::websocket:
            return "websocket";
        case adapter_kind::rpc:
            return "rpc";
        case adapter_kind::message_queue:
            return "message_queue";
        case adapter_kind::cache:
            return "cache";
        case adapter_kind::object_storage:
            return "object_storage";
        case adapter_kind::device:
            return "device";
        case adapter_kind::search:
            return "search";
        case adapter_kind::custom:
        default:
            return "custom";
    }
}

} // namespace detail

inline const char* to_string(adapter_kind kind) noexcept {
    return detail::adapter_kind_name(kind);
}

inline const char* to_string(adapter_maturity maturity) noexcept {
    switch (maturity) {
        case adapter_maturity::beta:
            return "beta";
        case adapter_maturity::stable:
            return "stable";
        case adapter_maturity::experimental:
        default:
            return "experimental";
    }
}

inline const char* to_string(adapter_capability capability) noexcept {
    switch (capability) {
        case adapter_capability::health_check:
            return "health_check";
        case adapter_capability::reset:
            return "reset";
        case adapter_capability::protocol_contract:
            return "protocol_contract";
        case adapter_capability::transactions:
            return "transactions";
        case adapter_capability::pipeline:
            return "pipeline";
        case adapter_capability::multiplexing:
            return "multiplexing";
        case adapter_capability::endpoint_routing:
            return "endpoint_routing";
        case adapter_capability::credential_rotation:
            return "credential_rotation";
        case adapter_capability::thread_affinity:
            return "thread_affinity";
        case adapter_capability::exclusive_resource:
            return "exclusive_resource";
        default:
            return "unknown";
    }
}

template <class Traits>
adapter_metadata adapter_metadata_for() {
    if constexpr (detail::has_metadata<Traits>::value) {
        auto metadata = Traits::metadata();
        if constexpr (detail::has_adapter_contract<Traits>::value) {
            metadata.contract = Traits::contract();
        }
        return metadata;
    } else {
        adapter_metadata metadata;
        if constexpr (detail::has_name<Traits>::value) {
            metadata.name = Traits::name();
        }
        if constexpr (detail::has_adapter_contract<Traits>::value) {
            metadata.contract = Traits::contract();
            metadata.capabilities.push_back(adapter_capability::protocol_contract);
        }
        return metadata;
    }
}

template <class Traits>
pool_options apply_adapter_contract(pool_options options) {
    if constexpr (detail::has_adapter_contract<Traits>::value) {
        options.protocol = Traits::contract();
    } else if constexpr (detail::has_metadata<Traits>::value) {
        options.protocol = Traits::metadata().contract;
    }
    return options;
}

template <class T, class Traits>
connection_factory<T> make_adapter_factory() {
    connection_factory<T> factory;
    factory.create_for_endpoint = [](const endpoint_config& endpoint) {
        return Traits::create(endpoint);
    };
    factory.reset = [](T& connection) {
        Traits::reset(connection);
    };
    if constexpr (detail::has_protocol_reset<Traits, T>::value) {
        factory.protocol_reset = [](T& connection) {
            return Traits::protocol_reset(connection);
        };
    }
    if constexpr (detail::has_inspect_return<Traits, T>::value) {
        factory.inspect_return = [](T& connection) {
            return Traits::inspect_return(connection);
        };
    }
    factory.close = [](T& connection) {
        Traits::close(connection);
    };
    factory.describe = [](const T& connection) {
        return Traits::describe(connection);
    };
    return factory;
}

template <class T, class Traits>
health_checker<T> make_adapter_health_checker() {
    health_checker<T> checker;
    checker.check = [](T& connection) {
        return Traits::check(connection);
    };
    return checker;
}

} // namespace ucp
