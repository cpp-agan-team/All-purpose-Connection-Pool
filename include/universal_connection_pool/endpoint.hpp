#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <functional>
#include <limits>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace ucp {

enum class endpoint_role {
    any,
    read,
    write
};

enum class borrow_intent {
    any,
    read,
    write
};

enum class routing_policy {
    single,
    round_robin,
    weighted,
    read_write_split,
    consistent_hash,
    latency_aware
};

enum class fallback_mode {
    fail_fast,
    same_group,
    same_region,
    any_healthy
};

enum class resource_affinity_kind {
    none,
    thread,
    numa_node,
    device_id,
    workload_tag
};

enum class exclusive_resource_policy {
    shared,
    exclusive
};

enum class close_order {
    normal,
    affinity_executor
};

struct resource_affinity {
    resource_affinity_kind kind = resource_affinity_kind::none;
    std::string key;
    int numa_node = -1;
};

struct device_topology {
    std::string device_id;
    int numa_node = -1;
    std::vector<std::string> workload_tags;
    bool online = true;
};

struct compatibility_contract {
    bool allow_primary = true;
    bool allow_shadow = true;
    std::string version;
};

struct endpoint_config {
    std::string id = "default";
    std::string group;
    std::string region;
    endpoint_role role = endpoint_role::any;
    std::size_t weight = 1;
    std::size_t max_size = 0;
    std::size_t stream_capacity = 0;
    std::vector<std::string> tags;
    std::vector<std::string> tenant_ids;
    resource_affinity affinity;
    exclusive_resource_policy exclusivity = exclusive_resource_policy::shared;
    device_topology device;
    close_order close = close_order::normal;
    std::string resource_class;
    std::vector<std::string> capability_tags;
    std::vector<std::string> fallback_chain;
    compatibility_contract compatibility;
};

struct endpoint_update {
    std::vector<endpoint_config> endpoints;
    std::string version;
    bool full_snapshot = true;
};

class endpoint_provider {
public:
    virtual ~endpoint_provider() = default;
    virtual endpoint_update snapshot() = 0;
};

struct endpoint_score {
    double ewma_latency_ms = 0.0;
    double error_rate = 0.0;
    std::size_t inflight = 0;
    bool circuit_open = false;
    double score = 0.0;
};

struct borrow_options {
    borrow_intent intent = borrow_intent::any;
    std::string endpoint_hint;
    std::string route_hint;
    std::string group_hint;
    std::string region_hint;
    std::string tenant_id;
    std::string shard_key;
    std::string affinity_key;
    std::string resource_class;
    std::string tag;
    std::vector<std::string> required_tags;
    std::vector<std::string> required_capabilities;
    std::vector<std::string> excluded_endpoint_ids;
    std::vector<std::string> attach_tags;
    std::string pin_token;
    resource_affinity affinity;
    std::string device_id;
    int numa_node = -1;
    std::string workload_tag;
    bool require_exclusive = false;
    bool shadow_request = false;
    std::size_t hash_key = 0;
    int priority = 0;
};

struct resource_affinity_view {
    resource_affinity_kind kind = resource_affinity_kind::none;
    std::string_view key;
    int numa_node = -1;
};

struct borrow_options_view {
    borrow_intent intent = borrow_intent::any;
    std::string_view endpoint_hint;
    std::string_view route_hint;
    std::string_view group_hint;
    std::string_view region_hint;
    std::string_view tenant_id;
    std::string_view shard_key;
    std::string_view affinity_key;
    std::string_view resource_class;
    std::string_view tag;
    std::span<const std::string_view> required_tags;
    std::span<const std::string_view> required_capabilities;
    std::span<const std::string_view> excluded_endpoint_ids;
    std::span<const std::string_view> attach_tags;
    std::string_view pin_token;
    resource_affinity_view affinity;
    std::string_view device_id;
    int numa_node = -1;
    std::string_view workload_tag;
    bool require_exclusive = false;
    bool shadow_request = false;
    std::size_t hash_key = 0;
    int priority = 0;
};

inline std::string materialize_string(std::string_view value) {
    return std::string(value.data(), value.size());
}

inline std::vector<std::string> materialize_string_list(
    std::span<const std::string_view> values) {
    std::vector<std::string> out;
    out.reserve(values.size());
    for (const auto value : values) {
        out.push_back(materialize_string(value));
    }
    return out;
}

inline borrow_options materialize_borrow_options(borrow_options_view view) {
    borrow_options out;
    out.intent = view.intent;
    out.endpoint_hint = materialize_string(view.endpoint_hint);
    out.route_hint = materialize_string(view.route_hint);
    out.group_hint = materialize_string(view.group_hint);
    out.region_hint = materialize_string(view.region_hint);
    out.tenant_id = materialize_string(view.tenant_id);
    out.shard_key = materialize_string(view.shard_key);
    out.affinity_key = materialize_string(view.affinity_key);
    out.resource_class = materialize_string(view.resource_class);
    out.tag = materialize_string(view.tag);
    out.required_tags = materialize_string_list(view.required_tags);
    out.required_capabilities = materialize_string_list(view.required_capabilities);
    out.excluded_endpoint_ids = materialize_string_list(view.excluded_endpoint_ids);
    out.attach_tags = materialize_string_list(view.attach_tags);
    out.pin_token = materialize_string(view.pin_token);
    out.affinity.kind = view.affinity.kind;
    out.affinity.key = materialize_string(view.affinity.key);
    out.affinity.numa_node = view.affinity.numa_node;
    out.device_id = materialize_string(view.device_id);
    out.numa_node = view.numa_node;
    out.workload_tag = materialize_string(view.workload_tag);
    out.require_exclusive = view.require_exclusive;
    out.shadow_request = view.shadow_request;
    out.hash_key = view.hash_key;
    out.priority = view.priority;
    return out;
}

namespace detail {

inline std::size_t effective_endpoint_weight(const endpoint_config& endpoint) noexcept {
    return endpoint.weight == 0 ? std::size_t{1} : endpoint.weight;
}

inline bool add_endpoint_weight_checked(std::size_t& total,
                                        const endpoint_config& endpoint) noexcept {
    const auto weight = effective_endpoint_weight(endpoint);
    if (total > std::numeric_limits<std::size_t>::max() - weight) {
        return false;
    }
    total += weight;
    return true;
}

} // namespace detail

class endpoint_router {
public:
    endpoint_config select(const std::vector<endpoint_config>& endpoints,
                           routing_policy policy,
                           const borrow_options& options) const {
        auto candidates = filter_candidates(endpoints, policy, options);
        return select_pre_filtered(candidates, policy, options);
    }

    endpoint_config select_pre_filtered(const std::vector<endpoint_config>& candidates,
                                        routing_policy policy,
                                        const borrow_options& options) const {
        if (candidates.empty()) {
            return endpoint_config{};
        }
        switch (policy) {
            case routing_policy::round_robin:
                return select_round_robin(candidates);
            case routing_policy::weighted:
                return select_weighted(candidates);
            case routing_policy::read_write_split:
                return select_by_role(candidates, options.intent);
            case routing_policy::latency_aware:
                return select_weighted(candidates);
            case routing_policy::consistent_hash:
                return candidates[route_hash(options) % candidates.size()];
            case routing_policy::single:
            default:
                return candidates.front();
        }
    }

private:
    static bool contains_value(const std::vector<std::string>& values,
                               const std::string& expected) {
        return std::find(values.begin(), values.end(), expected) != values.end();
    }

    static bool contains_all_values(const std::vector<std::string>& values,
                                    const std::vector<std::string>& required) {
        return std::all_of(required.begin(), required.end(), [&](const std::string& item) {
            return contains_value(values, item);
        });
    }

    static bool endpoint_supports_workload_tag(const endpoint_config& endpoint,
                                               const std::string& workload_tag) {
        if (workload_tag.empty()) {
            return true;
        }
        return contains_value(endpoint.device.workload_tags, workload_tag) ||
            contains_value(endpoint.tags, workload_tag);
    }

    static bool endpoint_matches_affinity(const endpoint_config& endpoint,
                                          const resource_affinity& affinity) {
        switch (affinity.kind) {
            case resource_affinity_kind::thread:
                return affinity.key.empty() ||
                    endpoint.affinity.key.empty() ||
                    endpoint.affinity.key == affinity.key;
            case resource_affinity_kind::numa_node:
                return affinity.numa_node < 0 ||
                    endpoint.device.numa_node < 0 ||
                    endpoint.device.numa_node == affinity.numa_node;
            case resource_affinity_kind::device_id:
                return affinity.key.empty() || endpoint.device.device_id == affinity.key;
            case resource_affinity_kind::workload_tag:
                return endpoint_supports_workload_tag(endpoint, affinity.key);
            case resource_affinity_kind::none:
            default:
                return true;
        }
    }

    static bool endpoint_matches_options(const endpoint_config& endpoint,
                                         routing_policy policy,
                                         const borrow_options& options) {
        if (!options.endpoint_hint.empty() && endpoint.id != options.endpoint_hint) {
            return false;
        }
        if (!options.route_hint.empty() &&
            endpoint.id != options.route_hint &&
            endpoint.group != options.route_hint) {
            return false;
        }
        if (!options.group_hint.empty() && endpoint.group != options.group_hint) {
            return false;
        }
        if (!options.region_hint.empty() && endpoint.region != options.region_hint) {
            return false;
        }
        if (!options.tenant_id.empty() &&
            !endpoint.tenant_ids.empty() &&
            !contains_value(endpoint.tenant_ids, options.tenant_id)) {
            return false;
        }
        if (contains_value(options.excluded_endpoint_ids, endpoint.id)) {
            return false;
        }
        if (!contains_all_values(endpoint.tags, options.required_tags)) {
            return false;
        }
        if (!options.resource_class.empty() &&
            endpoint.resource_class != options.resource_class) {
            return false;
        }
        if (!contains_all_values(endpoint.capability_tags, options.required_capabilities)) {
            return false;
        }
        if (options.shadow_request) {
            if (!endpoint.compatibility.allow_shadow) {
                return false;
            }
        } else if (!endpoint.compatibility.allow_primary) {
            return false;
        }
        if (!endpoint.device.online) {
            return false;
        }
        if (options.require_exclusive &&
            endpoint.exclusivity != exclusive_resource_policy::exclusive) {
            return false;
        }
        if (!options.device_id.empty() && endpoint.device.device_id != options.device_id) {
            return false;
        }
        if (options.numa_node >= 0 &&
            endpoint.device.numa_node >= 0 &&
            endpoint.device.numa_node != options.numa_node) {
            return false;
        }
        if (!endpoint_supports_workload_tag(endpoint, options.workload_tag)) {
            return false;
        }
        if (policy == routing_policy::read_write_split ||
            policy == routing_policy::latency_aware) {
            if (options.intent == borrow_intent::read) {
                if (endpoint.role != endpoint_role::read &&
                    endpoint.role != endpoint_role::any) {
                    return false;
                }
            }
            if (options.intent == borrow_intent::write) {
                if (endpoint.role != endpoint_role::write &&
                    endpoint.role != endpoint_role::any) {
                    return false;
                }
            }
        }
        return endpoint_matches_affinity(endpoint, options.affinity);
    }

    static std::vector<endpoint_config> filter_candidates(
        const std::vector<endpoint_config>& endpoints,
        routing_policy policy,
        const borrow_options& options) {
        std::vector<endpoint_config> candidates;
        candidates.reserve(endpoints.size());
        for (const auto& endpoint : endpoints) {
            if (endpoint_matches_options(endpoint, policy, options)) {
                candidates.push_back(endpoint);
            }
        }
        return candidates;
    }

    endpoint_config select_round_robin(const std::vector<endpoint_config>& endpoints) const {
        const auto index = cursor_.fetch_add(1, std::memory_order_relaxed);
        return endpoints[index % endpoints.size()];
    }

    endpoint_config select_weighted(const std::vector<endpoint_config>& endpoints) const {
        std::size_t total = 0;
        for (const auto& endpoint : endpoints) {
            if (!detail::add_endpoint_weight_checked(total, endpoint)) {
                return select_round_robin(endpoints);
            }
        }
        if (total == 0) {
            return select_round_robin(endpoints);
        }
        const auto ticket = cursor_.fetch_add(1, std::memory_order_relaxed) % total;
        std::size_t cumulative = 0;
        for (const auto& endpoint : endpoints) {
            cumulative += detail::effective_endpoint_weight(endpoint);
            if (ticket < cumulative) {
                return endpoint;
            }
        }
        return endpoints.back();
    }

    endpoint_config select_by_role(const std::vector<endpoint_config>& endpoints,
                                   borrow_intent intent) const {
        const auto wanted = intent == borrow_intent::write
            ? endpoint_role::write
            : (intent == borrow_intent::read ? endpoint_role::read : endpoint_role::any);
        if (wanted != endpoint_role::any) {
            std::vector<endpoint_config> matches;
            for (const auto& endpoint : endpoints) {
                if (endpoint.role == wanted || endpoint.role == endpoint_role::any) {
                    matches.push_back(endpoint);
                }
            }
            if (!matches.empty()) {
                return select_weighted(matches);
            }
        }
        return select_weighted(endpoints);
    }

    std::size_t route_hash(const borrow_options& options) const {
        if (!options.shard_key.empty()) {
            return std::hash<std::string>{}(options.shard_key);
        }
        if (!options.tenant_id.empty()) {
            return std::hash<std::string>{}(options.tenant_id);
        }
        if (!options.affinity_key.empty()) {
            return std::hash<std::string>{}(options.affinity_key);
        }
        return options.hash_key;
    }

    mutable std::atomic<std::size_t> cursor_{0};
};

} // namespace ucp
