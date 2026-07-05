#include "universal_connection_pool/connection_pool.hpp"

#include "universal_connection_pool/detail/format.hpp"
#include "universal_connection_pool/errors.hpp"

#include <algorithm>
#include <cmath>
#include <sstream>
#include <unordered_set>
#include <utility>

namespace ucp {
namespace {

std::string escape_json(std::string_view value) {
    return detail::escape_json_string(value);
}

const char* bool_name(bool value) {
    return value ? "true" : "false";
}

std::string ms_value(std::chrono::milliseconds value) {
    return std::to_string(value.count()) + "ms";
}

std::string policy_template_kind_name(policy_template_kind kind) {
    switch (kind) {
        case policy_template_kind::database_read_write_split:
            return "database_read_write_split";
        case policy_template_kind::latency_sensitive_gateway:
            return "latency_sensitive_gateway";
        case policy_template_kind::batch_worker:
            return "batch_worker";
        case policy_template_kind::grpc_multiplexed:
            return "grpc_multiplexed";
        case policy_template_kind::device_exclusive:
            return "device_exclusive";
        case policy_template_kind::custom:
        default:
            return "custom";
    }
}

std::string routing_policy_name(routing_policy policy) {
    switch (policy) {
        case routing_policy::round_robin:
            return "round_robin";
        case routing_policy::weighted:
            return "weighted";
        case routing_policy::read_write_split:
            return "read_write_split";
        case routing_policy::consistent_hash:
            return "consistent_hash";
        case routing_policy::latency_aware:
            return "latency_aware";
        case routing_policy::single:
        default:
            return "single";
    }
}

std::string wait_policy_name(wait_policy policy) {
    switch (policy) {
        case wait_policy::priority:
            return "priority";
        case wait_policy::fair:
            return "fair";
        case wait_policy::fifo:
        default:
            return "fifo";
    }
}

std::string overload_policy_name(overload_policy policy) {
    switch (policy) {
        case overload_policy::fail_fast:
            return "fail_fast";
        case overload_policy::block:
            return "block";
        case overload_policy::custom:
            return "custom";
        case overload_policy::timeout:
        default:
            return "timeout";
    }
}

std::string performance_profile_name(performance_profile profile) {
    switch (profile) {
        case performance_profile::low_latency:
            return "low_latency";
        case performance_profile::high_throughput:
            return "high_throughput";
        case performance_profile::diagnostics:
            return "diagnostics";
        case performance_profile::balanced:
        default:
            return "balanced";
    }
}

std::string locality_policy_name(locality_policy policy) {
    switch (policy) {
        case locality_policy::prefer_warm:
            return "prefer_warm";
        case locality_policy::strict_affinity:
            return "strict_affinity";
        case locality_policy::disabled:
        default:
            return "disabled";
    }
}

std::string migration_policy_name(migration_policy policy) {
    switch (policy) {
        case migration_policy::reject_cross_locality:
            return "reject_cross_locality";
        case migration_policy::allow:
        default:
            return "allow";
    }
}

std::string endpoint_role_name(endpoint_role role) {
    switch (role) {
        case endpoint_role::read:
            return "read";
        case endpoint_role::write:
            return "write";
        case endpoint_role::any:
        default:
            return "any";
    }
}

std::string endpoint_summary(const std::vector<endpoint_config>& endpoints) {
    std::ostringstream out;
    out << endpoints.size() << " endpoint";
    if (endpoints.size() != 1) {
        out << "s";
    }
    if (!endpoints.empty()) {
        out << " [";
        for (std::size_t i = 0; i < endpoints.size(); ++i) {
            if (i != 0) {
                out << ",";
            }
            out << endpoints[i].id << ":" << endpoint_role_name(endpoints[i].role);
        }
        out << "]";
    }
    return out.str();
}

std::string feature_gate_summary(const std::vector<feature_gate>& gates) {
    std::ostringstream out;
    out << gates.size() << " gate";
    if (gates.size() != 1) {
        out << "s";
    }
    if (!gates.empty()) {
        out << " [";
        for (std::size_t i = 0; i < gates.size(); ++i) {
            if (i != 0) {
                out << ",";
            }
            out << gates[i].name << "=" << bool_name(gates[i].enabled);
        }
        out << "]";
    }
    return out.str();
}

std::string tenant_quota_summary(const std::vector<tenant_quota>& quotas) {
    std::ostringstream out;
    out << quotas.size() << " tenant quota";
    if (quotas.size() != 1) {
        out << "s";
    }
    if (!quotas.empty()) {
        out << " [";
        for (std::size_t i = 0; i < quotas.size(); ++i) {
            if (i != 0) {
                out << ",";
            }
            out << quotas[i].tenant_id << ":" << quotas[i].max_active;
        }
        out << "]";
    }
    return out.str();
}

endpoint_config make_template_endpoint(std::string id,
                                       std::string group,
                                       std::string region,
                                       endpoint_role role = endpoint_role::any,
                                       std::size_t weight = 1) {
    endpoint_config endpoint;
    endpoint.id = std::move(id);
    endpoint.group = std::move(group);
    endpoint.region = std::move(region);
    endpoint.role = role;
    endpoint.weight = weight;
    return endpoint;
}

void apply_template_performance_profile(pool_options& options) {
    switch (options.performance.profile) {
        case performance_profile::low_latency:
        case performance_profile::high_throughput:
            options.statistics = stats_mode::counters_only;
            options.enable_histograms = false;
            break;
        case performance_profile::diagnostics:
            options.enable_stats = true;
            options.statistics = stats_mode::full;
            options.enable_histograms = true;
            break;
        case performance_profile::balanced:
        default:
            break;
    }
}

void validate_feature_gates_for_template(const std::vector<feature_gate>& gates) {
    std::unordered_set<std::string> names;
    for (const auto& gate : gates) {
        if (gate.name.empty()) {
            throw invalid_pool_options("feature gate name must not be empty");
        }
        if (!names.insert(gate.name).second) {
            throw invalid_pool_options("feature gate name must be unique: " + gate.name);
        }
    }
}

void validate_tenant_quotas_for_template(const std::vector<tenant_quota>& quotas) {
    std::unordered_set<std::string> tenants;
    for (const auto& quota : quotas) {
        if (quota.tenant_id.empty()) {
            throw invalid_pool_options("tenant quota tenant_id must not be empty");
        }
        if (!tenants.insert(quota.tenant_id).second) {
            throw invalid_pool_options("tenant quota tenant_id must be unique: " + quota.tenant_id);
        }
    }
}

void validate_endpoints_for_template(const std::vector<endpoint_config>& endpoints,
                                     bool allow_empty_endpoints) {
    if (!allow_empty_endpoints && endpoints.empty()) {
        throw invalid_pool_options("at least one endpoint is required");
    }
    std::unordered_set<std::string> ids;
    ids.reserve(endpoints.size());
    std::size_t total_weight = 0;
    for (const auto& endpoint : endpoints) {
        if (endpoint.id.empty()) {
            throw invalid_pool_options("endpoint id must not be empty");
        }
        if (!ids.insert(endpoint.id).second) {
            throw invalid_pool_options("endpoint id must be unique: " + endpoint.id);
        }
        if (!detail::add_endpoint_weight_checked(total_weight, endpoint)) {
            throw invalid_pool_options("endpoint weight total overflows size_t");
        }
    }
    for (const auto& endpoint : endpoints) {
        for (const auto& fallback_id : endpoint.fallback_chain) {
            if (fallback_id.empty()) {
                throw invalid_pool_options("endpoint fallback id must not be empty");
            }
            if (fallback_id == endpoint.id) {
                throw invalid_pool_options(
                    "endpoint fallback chain must not reference itself: " + endpoint.id);
            }
            if (ids.find(fallback_id) == ids.end()) {
                throw invalid_pool_options(
                    "endpoint fallback chain references unknown endpoint: " + fallback_id);
            }
        }
    }
}

void normalize_template_options(pool_options& options) {
    apply_template_performance_profile(options);
}

template <class T>
std::string source_for(bool from_overlay, const T& template_value, const T& library_value) {
    if (from_overlay) {
        return "overlay";
    }
    return template_value == library_value ? "library_default" : "template";
}

void add_entry(option_explain_report& report,
               std::string field,
               std::string value,
               std::string source,
               std::string note = {}) {
    report.entries.push_back(option_explanation{
        std::move(field), std::move(value), std::move(source), std::move(note)});
}

pool_options database_read_write_split_defaults() {
    pool_options options;
    options.metrics_label = "database_read_write_split";
    options.policy_generation = "database_read_write_split/1.0";
    options.min_size = 2;
    options.initial_size = 2;
    options.max_size = 16;
    options.max_pending_waiters = 4096;
    options.borrow_timeout = std::chrono::milliseconds(250);
    options.wait = wait_policy::fair;
    options.routing = routing_policy::read_write_split;
    options.latency_routing.fallback = fallback_mode::same_region;
    options.feature_gates = {
        feature_gate{.name = "rw-split", .enabled = true},
        feature_gate{.name = "tenant-safety", .enabled = true},
    };
    auto writer = make_template_endpoint("writer", "primary", "local", endpoint_role::write);
    writer.capability_tags = {"transaction", "write"};
    auto reader = make_template_endpoint("reader", "replica", "local", endpoint_role::read, 2);
    reader.capability_tags = {"read"};
    options.endpoints = {std::move(writer), std::move(reader)};
    return options;
}

pool_options latency_sensitive_gateway_defaults() {
    pool_options options;
    options.metrics_label = "latency_sensitive_gateway";
    options.policy_generation = "latency_sensitive_gateway/1.0";
    options.min_size = 4;
    options.initial_size = 4;
    options.max_size = 64;
    options.max_pending_waiters = 8192;
    options.borrow_timeout = std::chrono::milliseconds(25);
    options.wait = wait_policy::priority;
    options.overload = overload_policy::fail_fast;
    options.routing = routing_policy::latency_aware;
    options.latency_routing.fallback = fallback_mode::same_region;
    options.performance.profile = performance_profile::low_latency;
    options.locality.policy = locality_policy::prefer_warm;
    options.resilience.brownout.enabled = true;
    options.resilience.brownout.shed_below_priority = 0;
    options.feature_gates = {
        feature_gate{.name = "low-latency", .enabled = true},
        feature_gate{.name = "brownout", .enabled = true},
    };
    options.endpoints = {
        make_template_endpoint("gateway-a", "edge", "local"),
        make_template_endpoint("gateway-b", "edge", "local"),
    };
    return options;
}

pool_options batch_worker_defaults() {
    pool_options options;
    options.metrics_label = "batch_worker";
    options.policy_generation = "batch_worker/1.0";
    options.min_size = 0;
    options.initial_size = 0;
    options.max_size = 8;
    options.max_pending_waiters = 2048;
    options.borrow_timeout = std::chrono::seconds(5);
    options.idle_timeout = std::chrono::minutes(10);
    options.max_lifetime = std::chrono::hours(1);
    options.wait = wait_policy::fifo;
    options.overload = overload_policy::block;
    options.performance.profile = performance_profile::high_throughput;
    options.feature_gates = {
        feature_gate{.name = "batch-defaults", .enabled = true},
    };
    options.endpoints = {make_template_endpoint("batch-default", "batch", "local")};
    return options;
}

pool_options grpc_multiplexed_defaults() {
    pool_options options;
    options.metrics_label = "grpc_multiplexed";
    options.policy_generation = "grpc_multiplexed/1.0";
    options.min_size = 1;
    options.initial_size = 1;
    options.max_size = 4;
    options.max_pending_waiters = 8192;
    options.borrow_timeout = std::chrono::milliseconds(100);
    options.routing = routing_policy::latency_aware;
    options.latency_routing.fallback = fallback_mode::same_group;
    options.protocol.multiplexed = true;
    options.protocol.max_streams = 128;
    options.streams.max_streams_per_connection = 128;
    options.streams.create_new_connection_on_saturation = true;
    options.feature_gates = {
        feature_gate{.name = "stream-aware", .enabled = true},
        feature_gate{.name = "latency-routing", .enabled = true},
    };
    auto grpc = make_template_endpoint("grpc-primary", "grpc", "local");
    grpc.stream_capacity = 128;
    options.endpoints = {std::move(grpc)};
    return options;
}

pool_options device_exclusive_defaults() {
    pool_options options;
    options.metrics_label = "device_exclusive";
    options.policy_generation = "device_exclusive/1.0";
    options.min_size = 0;
    options.initial_size = 0;
    options.max_size = 1;
    options.max_pending_waiters = 128;
    options.borrow_timeout = std::chrono::seconds(2);
    options.wait = wait_policy::fair;
    options.protocol.thread_affine = true;
    options.resources.close_timeout = std::chrono::seconds(10);
    options.feature_gates = {
        feature_gate{.name = "exclusive-resource", .enabled = true},
    };
    auto device = make_template_endpoint("device-0", "device", "local");
    device.max_size = 1;
    device.exclusivity = exclusive_resource_policy::exclusive;
    device.device.device_id = "device-template";
    device.device.workload_tags = {"default"};
    options.endpoints = {std::move(device)};
    return options;
}

} // namespace

std::string option_explain_report::to_json() const {
    std::ostringstream out;
    out << "{";
    out << "\"template_name\":\"" << escape_json(template_name) << "\",";
    out << "\"template_version\":\"" << escape_json(template_version) << "\",";
    out << "\"template_kind\":\"" << escape_json(template_kind) << "\",";
    out << "\"overlay_name\":\"" << escape_json(overlay_name) << "\",";
    out << "\"entries\":[";
    for (std::size_t i = 0; i < entries.size(); ++i) {
        if (i != 0) {
            out << ",";
        }
        const auto& entry = entries[i];
        out << "{";
        out << "\"field\":\"" << escape_json(entry.field) << "\",";
        out << "\"value\":\"" << escape_json(entry.value) << "\",";
        out << "\"source\":\"" << escape_json(entry.source) << "\",";
        out << "\"note\":\"" << escape_json(entry.note) << "\"";
        out << "}";
    }
    out << "],";
    out << "\"warnings\":[";
    for (std::size_t i = 0; i < warnings.size(); ++i) {
        if (i != 0) {
            out << ",";
        }
        out << "\"" << escape_json(warnings[i]) << "\"";
    }
    out << "]";
    out << "}";
    return out.str();
}

pool_options policy_template::instantiate(const option_overlay& overlay) const {
    auto options = apply_overlay(defaults, overlay);
    validate_options(options, true);
    return options;
}

option_explain_report policy_template::explain(const option_overlay& overlay) const {
    return explain_options(*this, overlay);
}

void template_registry::register_template(policy_template tmpl) {
    if (tmpl.name.empty()) {
        throw invalid_pool_options("policy template name must not be empty");
    }
    if (tmpl.version.empty()) {
        throw invalid_pool_options("policy template version must not be empty");
    }
    validate_options(tmpl.defaults, true);
    const auto duplicate = std::find_if(
        templates_.begin(), templates_.end(), [&](const policy_template& existing) {
            return existing.name == tmpl.name && existing.version == tmpl.version;
        });
    if (duplicate != templates_.end()) {
        throw invalid_pool_options(
            "policy template version already registered: " + tmpl.name + "@" + tmpl.version);
    }
    templates_.push_back(std::move(tmpl));
}

std::optional<policy_template> template_registry::find(std::string_view name,
                                                       std::string_view version) const {
    for (auto it = templates_.rbegin(); it != templates_.rend(); ++it) {
        if (it->name != name) {
            continue;
        }
        if (version.empty() || it->version == version) {
            return *it;
        }
    }
    return std::nullopt;
}

pool_options template_registry::instantiate(std::string_view name,
                                            const option_overlay& overlay,
                                            std::string_view version) const {
    auto tmpl = find(name, version);
    if (!tmpl) {
        throw invalid_pool_options("policy template not found: " + std::string(name));
    }
    return tmpl->instantiate(overlay);
}

option_explain_report template_registry::explain(std::string_view name,
                                                 const option_overlay& overlay,
                                                 std::string_view version) const {
    auto tmpl = find(name, version);
    if (!tmpl) {
        throw invalid_pool_options("policy template not found: " + std::string(name));
    }
    return tmpl->explain(overlay);
}

const std::vector<policy_template>& template_registry::templates() const noexcept {
    return templates_;
}

policy_template make_policy_template(policy_template_kind kind) {
    policy_template tmpl;
    tmpl.kind = kind;
    tmpl.version = "1.0";
    tmpl.min_compatible_version = "0.9";
    tmpl.name = policy_template_kind_name(kind);
    tmpl.description = "Built-in universal_connection_pool policy template";
    switch (kind) {
        case policy_template_kind::database_read_write_split:
            tmpl.description = "Read/write split database pool defaults";
            tmpl.defaults = database_read_write_split_defaults();
            tmpl.notes = {
                "writer endpoint is protected from read fallback",
                "override endpoint addresses or ids before production use"};
            break;
        case policy_template_kind::latency_sensitive_gateway:
            tmpl.description = "Low-latency gateway defaults with brownout enabled";
            tmpl.defaults = latency_sensitive_gateway_defaults();
            tmpl.notes = {
                "low_latency profile disables full histograms",
                "brownout should be paired with business priority classes"};
            break;
        case policy_template_kind::batch_worker:
            tmpl.description = "Batch worker defaults favoring throughput and long waits";
            tmpl.defaults = batch_worker_defaults();
            tmpl.notes = {
                "block overload mode can hold worker threads during dependency outages"};
            break;
        case policy_template_kind::grpc_multiplexed:
            tmpl.description = "gRPC/HTTP2-style multiplexed stream defaults";
            tmpl.defaults = grpc_multiplexed_defaults();
            tmpl.notes = {
                "stream capacity is a pool semantic and does not implement a gRPC protocol stack"};
            break;
        case policy_template_kind::device_exclusive:
            tmpl.description = "Exclusive external device or license-handle defaults";
            tmpl.defaults = device_exclusive_defaults();
            tmpl.notes = {
                "device id is a placeholder and should be overlaid for real deployments"};
            break;
        case policy_template_kind::custom:
        default:
            tmpl.description = "Custom template seed using library defaults";
            tmpl.defaults = pool_options{};
            tmpl.defaults.endpoints = {endpoint_config{}};
            break;
    }
    validate_options(tmpl.defaults, true);
    return tmpl;
}

template_registry make_default_template_registry() {
    template_registry registry;
    registry.register_template(make_policy_template(policy_template_kind::database_read_write_split));
    registry.register_template(make_policy_template(policy_template_kind::latency_sensitive_gateway));
    registry.register_template(make_policy_template(policy_template_kind::batch_worker));
    registry.register_template(make_policy_template(policy_template_kind::grpc_multiplexed));
    registry.register_template(make_policy_template(policy_template_kind::device_exclusive));
    return registry;
}

pool_options apply_overlay(pool_options base, const option_overlay& overlay) {
    if (overlay.min_size) {
        base.min_size = *overlay.min_size;
    }
    if (overlay.max_size) {
        base.max_size = *overlay.max_size;
    }
    if (overlay.initial_size) {
        base.initial_size = *overlay.initial_size;
    }
    if (overlay.max_pending_waiters) {
        base.max_pending_waiters = *overlay.max_pending_waiters;
    }
    if (overlay.max_active_per_tenant) {
        base.max_active_per_tenant = *overlay.max_active_per_tenant;
    }
    if (overlay.create_rate_limit_per_second) {
        base.create_rate_limit_per_second = *overlay.create_rate_limit_per_second;
    }
    if (overlay.borrow_timeout) {
        base.borrow_timeout = *overlay.borrow_timeout;
    }
    if (overlay.idle_timeout) {
        base.idle_timeout = *overlay.idle_timeout;
    }
    if (overlay.max_lifetime) {
        base.max_lifetime = *overlay.max_lifetime;
    }
    if (overlay.wait) {
        base.wait = *overlay.wait;
    }
    if (overlay.overload) {
        base.overload = *overlay.overload;
    }
    if (overlay.routing) {
        base.routing = *overlay.routing;
    }
    if (overlay.latency_routing) {
        base.latency_routing = *overlay.latency_routing;
    }
    if (overlay.performance) {
        base.performance = *overlay.performance;
    }
    if (overlay.resilience) {
        base.resilience = *overlay.resilience;
    }
    if (overlay.locality) {
        base.locality = *overlay.locality;
    }
    if (overlay.streams) {
        base.streams = *overlay.streams;
    }
    if (overlay.protocol) {
        base.protocol = *overlay.protocol;
    }
    if (overlay.metrics_label) {
        base.metrics_label = *overlay.metrics_label;
    }
    if (overlay.policy_generation) {
        base.policy_generation = *overlay.policy_generation;
    }
    if (overlay.replace_endpoints) {
        base.endpoints = overlay.endpoints;
    } else {
        base.endpoints.insert(base.endpoints.end(), overlay.endpoints.begin(), overlay.endpoints.end());
    }
    if (overlay.replace_tenant_quotas) {
        base.tenant_quotas = overlay.tenant_quotas;
    } else {
        base.tenant_quotas.insert(
            base.tenant_quotas.end(), overlay.tenant_quotas.begin(), overlay.tenant_quotas.end());
    }
    if (overlay.replace_feature_gates) {
        base.feature_gates = overlay.feature_gates;
    } else {
        base.feature_gates.insert(
            base.feature_gates.end(), overlay.feature_gates.begin(), overlay.feature_gates.end());
    }
    normalize_template_options(base);
    validate_options(base, true);
    return base;
}

void validate_options(const pool_options& options, bool allow_empty_endpoints) {
    if (options.max_size == 0) {
        throw invalid_pool_options("max_size must be greater than 0");
    }
    if (options.min_size > options.max_size) {
        throw invalid_pool_options("min_size must not exceed max_size");
    }
    if (options.initial_size > options.max_size) {
        throw invalid_pool_options("initial_size must not exceed max_size");
    }
    if (options.borrow_timeout.count() < 0) {
        throw invalid_pool_options("borrow_timeout must not be negative");
    }
    if (options.shadow_borrow_timeout.count() < 0) {
        throw invalid_pool_options("shadow_borrow_timeout must not be negative");
    }
    if (options.idle_timeout.count() < 0) {
        throw invalid_pool_options("idle_timeout must not be negative");
    }
    if (options.max_lifetime.count() < 0) {
        throw invalid_pool_options("max_lifetime must not be negative");
    }
    if (options.health_check_interval.count() < 0) {
        throw invalid_pool_options("health_check_interval must not be negative");
    }
    if (options.reaper_interval.count() < 0) {
        throw invalid_pool_options("reaper_interval must not be negative");
    }
    if (options.leak_detection_threshold.count() < 0) {
        throw invalid_pool_options("leak_detection_threshold must not be negative");
    }
    if (options.resources.close_timeout.count() < 0) {
        throw invalid_pool_options("resources.close_timeout must not be negative");
    }
    if (options.topology.refresh_interval.count() < 0) {
        throw invalid_pool_options("topology.refresh_interval must not be negative");
    }
    if (options.topology.drain_timeout.count() < 0) {
        throw invalid_pool_options("topology.drain_timeout must not be negative");
    }
    if (options.performance.lock_shard_count == 0) {
        throw invalid_pool_options("performance.lock_shard_count must be greater than 0");
    }
    if (options.performance.metrics_sampling.wait_time_histogram_sample_rate == 0) {
        throw invalid_pool_options(
            "performance.metrics_sampling.wait_time_histogram_sample_rate must be greater than 0");
    }
    if (options.locality.warm_score_ttl.count() < 0) {
        throw invalid_pool_options("locality.warm_score_ttl must not be negative");
    }
    if (options.latency_routing.cold_start_latency.count() < 0) {
        throw invalid_pool_options("latency_routing.cold_start_latency must not be negative");
    }
    if (!std::isfinite(options.latency_routing.ewma_alpha) ||
        options.latency_routing.ewma_alpha <= 0.0 ||
        options.latency_routing.ewma_alpha > 1.0) {
        throw invalid_pool_options("latency_routing.ewma_alpha must be between 0 and 1");
    }
    if (!std::isfinite(options.latency_routing.error_penalty) ||
        options.latency_routing.error_penalty < 0.0) {
        throw invalid_pool_options("latency_routing.error_penalty must be finite and non-negative");
    }
    if (!std::isfinite(options.latency_routing.inflight_penalty) ||
        options.latency_routing.inflight_penalty < 0.0) {
        throw invalid_pool_options("latency_routing.inflight_penalty must be finite and non-negative");
    }
    if (options.retry_initial_delay.count() < 0) {
        throw invalid_pool_options("retry_initial_delay must not be negative");
    }
    if (options.retry_max_delay.count() < 0) {
        throw invalid_pool_options("retry_max_delay must not be negative");
    }
    if (options.circuit_breaker_open_interval.count() < 0) {
        throw invalid_pool_options("circuit_breaker_open_interval must not be negative");
    }
    if (options.resilience.retry.enabled && options.resilience.retry.window.count() <= 0) {
        throw invalid_pool_options("resilience.retry.window must be greater than 0");
    }
    if (options.credentials.pre_expire_drain.count() < 0) {
        throw invalid_pool_options("credentials.pre_expire_drain must not be negative");
    }
    if (options.credentials.force_retire_after.count() < 0) {
        throw invalid_pool_options("credentials.force_retire_after must not be negative");
    }
    if (options.resilience.recovery.enabled &&
        options.resilience.recovery.max_concurrent_probes == 0) {
        throw invalid_pool_options(
            "resilience.recovery.max_concurrent_probes must be greater than 0");
    }
    validate_feature_gates_for_template(options.feature_gates);
    validate_tenant_quotas_for_template(options.tenant_quotas);
    validate_endpoints_for_template(options.endpoints, allow_empty_endpoints);
}

option_explain_report explain_options(const policy_template& tmpl,
                                      const option_overlay& overlay) {
    auto final_options = tmpl.instantiate(overlay);
    const pool_options library_defaults;
    option_explain_report report;
    report.template_name = tmpl.name;
    report.template_version = tmpl.version;
    report.template_kind = policy_template_kind_name(tmpl.kind);
    report.overlay_name = overlay.name;

    add_entry(report, "metrics_label", final_options.metrics_label,
              source_for(overlay.metrics_label.has_value(), tmpl.defaults.metrics_label,
                         library_defaults.metrics_label));
    add_entry(report, "policy_generation", final_options.policy_generation,
              source_for(overlay.policy_generation.has_value(), tmpl.defaults.policy_generation,
                         library_defaults.policy_generation));
    add_entry(report, "min_size", std::to_string(final_options.min_size),
              source_for(overlay.min_size.has_value(), tmpl.defaults.min_size,
                         library_defaults.min_size));
    add_entry(report, "initial_size", std::to_string(final_options.initial_size),
              source_for(overlay.initial_size.has_value(), tmpl.defaults.initial_size,
                         library_defaults.initial_size));
    add_entry(report, "max_size", std::to_string(final_options.max_size),
              source_for(overlay.max_size.has_value(), tmpl.defaults.max_size,
                         library_defaults.max_size));
    add_entry(report, "max_pending_waiters", std::to_string(final_options.max_pending_waiters),
              source_for(overlay.max_pending_waiters.has_value(),
                         tmpl.defaults.max_pending_waiters,
                         library_defaults.max_pending_waiters));
    add_entry(report, "borrow_timeout", ms_value(final_options.borrow_timeout),
              source_for(overlay.borrow_timeout.has_value(), tmpl.defaults.borrow_timeout,
                         library_defaults.borrow_timeout));
    add_entry(report, "idle_timeout", ms_value(final_options.idle_timeout),
              source_for(overlay.idle_timeout.has_value(), tmpl.defaults.idle_timeout,
                         library_defaults.idle_timeout));
    add_entry(report, "max_lifetime", ms_value(final_options.max_lifetime),
              source_for(overlay.max_lifetime.has_value(), tmpl.defaults.max_lifetime,
                         library_defaults.max_lifetime));
    add_entry(report, "wait", wait_policy_name(final_options.wait),
              source_for(overlay.wait.has_value(), tmpl.defaults.wait, library_defaults.wait));
    add_entry(report, "overload", overload_policy_name(final_options.overload),
              source_for(overlay.overload.has_value(), tmpl.defaults.overload,
                         library_defaults.overload));
    add_entry(report, "routing", routing_policy_name(final_options.routing),
              source_for(overlay.routing.has_value(), tmpl.defaults.routing,
                         library_defaults.routing));
    add_entry(report, "performance.profile",
              performance_profile_name(final_options.performance.profile),
              overlay.performance.has_value() ? "overlay" : "template",
              final_options.enable_histograms ? "" : "histograms are disabled by this profile");
    add_entry(report, "stream.max_streams_per_connection",
              std::to_string(final_options.streams.max_streams_per_connection),
              overlay.streams.has_value() ? "overlay" : "template");
    add_entry(report, "protocol.multiplexed", bool_name(final_options.protocol.multiplexed),
              overlay.protocol.has_value() ? "overlay" : "template");
    add_entry(report, "resilience.retry.enabled",
              bool_name(final_options.resilience.retry.enabled),
              overlay.resilience.has_value() ? "overlay" : "template");
    add_entry(report, "locality.policy", locality_policy_name(final_options.locality.policy),
              overlay.locality.has_value() ? "overlay" : "template",
              "migration=" + migration_policy_name(final_options.locality.migration) +
                  ", warm_score_ttl_ms=" +
                  std::to_string(final_options.locality.warm_score_ttl.count()));
    add_entry(report, "endpoints", endpoint_summary(final_options.endpoints),
              (overlay.replace_endpoints || !overlay.endpoints.empty()) ? "overlay" : "template");
    add_entry(report, "tenant_quotas", tenant_quota_summary(final_options.tenant_quotas),
              (overlay.replace_tenant_quotas || !overlay.tenant_quotas.empty())
                  ? "overlay"
                  : "template");
    add_entry(report, "feature_gates", feature_gate_summary(final_options.feature_gates),
              (overlay.replace_feature_gates || !overlay.feature_gates.empty())
                  ? "overlay"
                  : "template");

    report.warnings = tmpl.notes;
    if (!tmpl.min_compatible_version.empty() && tmpl.version < tmpl.min_compatible_version) {
        report.warnings.push_back(
            "template version is older than the declared minimum compatible version");
    }
    if (!overlay.reason.empty()) {
        report.warnings.push_back("overlay reason: " + overlay.reason);
    }
    if (final_options.max_size <= final_options.min_size && final_options.max_size <= 1) {
        report.warnings.push_back("capacity leaves little headroom for burst traffic");
    }
    return report;
}

} // namespace ucp
