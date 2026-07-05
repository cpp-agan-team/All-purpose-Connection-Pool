#define UCP_DISABLE_INIT_SIZE_MACROS
#include "universal_connection_pool/c_api.h"

#include "universal_connection_pool/connection_pool.hpp"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

struct ucp_callback_config {
    void* user_data = nullptr;
    ucp_create_fn create = nullptr;
    ucp_reset_fn reset = nullptr;
    ucp_close_fn close = nullptr;
    ucp_check_fn check = nullptr;
};

struct ucp_pool_control {
    std::shared_ptr<ucp_callback_config> callbacks;
    std::unique_ptr<ucp::connection_pool<void*>> impl;
    mutable std::mutex mutex;
    std::condition_variable cv;
    std::string last_error;
    std::string last_json;
    std::vector<ucp::endpoint_stats> last_endpoint_stats;
    bool destroying = false;
    std::size_t active_calls = 0;
};

struct ucp_pool {
    std::shared_ptr<ucp_pool_control> control;
};

struct ucp_connection {
    std::uintptr_t owner_id = 0;
    std::shared_ptr<ucp_pool_control> owner_control;
    ucp::borrowed_connection<void*> handle;
};

namespace {

constexpr std::uint64_t default_sentinel = std::numeric_limits<std::uint64_t>::max();
constexpr std::uint64_t feature_flags =
    UCP_FEATURE_STRUCT_SIZE_COMPAT |
    UCP_FEATURE_ENDPOINT_ROUTING |
    UCP_FEATURE_BORROW_OPTIONS |
    UCP_FEATURE_ENDPOINT_STATS |
    UCP_FEATURE_ERROR_MESSAGE |
    UCP_FEATURE_ALLOCATED_STRINGS |
    UCP_FEATURE_ALLOCATED_ENDPOINT_STATS |
    UCP_FEATURE_CREATE_EX |
    UCP_FEATURE_EXTENDED_POOL_OPTIONS |
    UCP_FEATURE_SIZE_AWARE_INIT |
    UCP_FEATURE_POOLLESS_CONNECTION_RELEASE |
    UCP_FEATURE_SHADOW_BORROW_TIMEOUT |
    UCP_FEATURE_IDLE_ENQUEUE_FAILURE_STATS;
constexpr std::uint64_t max_duration_ms =
    static_cast<std::uint64_t>(std::numeric_limits<std::chrono::milliseconds::rep>::max());

thread_local std::string last_create_error;
thread_local char last_create_error_buffer[512] = {};
thread_local bool last_create_error_uses_buffer = false;

std::mutex live_pools_mutex;
std::unordered_map<ucp_pool*, std::shared_ptr<ucp_pool_control>> live_pools;

std::chrono::milliseconds convert_milliseconds(std::uint64_t value, std::uint64_t default_value) {
    const auto resolved = value == default_sentinel ? default_value : value;
    if (resolved > max_duration_ms) {
        throw std::invalid_argument("duration milliseconds overflow");
    }
    return std::chrono::milliseconds(
        static_cast<std::chrono::milliseconds::rep>(resolved));
}

bool valid_milliseconds(std::uint64_t value) noexcept {
    return value == default_sentinel || value <= max_duration_ms;
}

bool has_field(std::size_t struct_size, std::size_t offset, std::size_t field_size) {
    return struct_size >= offset + field_size;
}

#define UCP_HAS_FIELD(options, field) \
    has_field((options).struct_size, offsetof(ucp_pool_options, field), sizeof((options).field))

#define UCP_STATS_HAS_FIELD(stats, field) \
    has_field((stats).struct_size, offsetof(ucp_pool_stats, field), sizeof((stats).field))

#define UCP_ENDPOINT_HAS_FIELD(endpoint, field) \
    has_field((endpoint).struct_size, offsetof(ucp_endpoint_config, field), sizeof((endpoint).field))

#define UCP_BORROW_HAS_FIELD(options, field) \
    has_field((options).struct_size, offsetof(ucp_borrow_options, field), sizeof((options).field))

#define UCP_ENDPOINT_STATS_HAS_FIELD(stats, field) \
    has_field((stats).struct_size, offsetof(ucp_endpoint_stats, field), sizeof((stats).field))

#define UCP_ERROR_HAS_FIELD(error, field) \
    has_field((error).struct_size, offsetof(ucp_error_info, field), sizeof((error).field))

std::string copy_c_string(const char* value) {
    return value ? std::string(value) : std::string{};
}

std::vector<std::string> split_csv(const char* value) {
    std::vector<std::string> out;
    if (!value) {
        return out;
    }
    std::stringstream stream(value);
    std::string item;
    while (std::getline(stream, item, ',')) {
        const auto first = item.find_first_not_of(" \t\r\n");
        if (first == std::string::npos) {
            continue;
        }
        const auto last = item.find_last_not_of(" \t\r\n");
        out.push_back(item.substr(first, last - first + 1));
    }
    return out;
}

ucp::endpoint_role convert_role(int role) {
    switch (role) {
        case UCP_ENDPOINT_READ:
            return ucp::endpoint_role::read;
        case UCP_ENDPOINT_WRITE:
            return ucp::endpoint_role::write;
        case UCP_ENDPOINT_ANY:
            return ucp::endpoint_role::any;
        default:
            throw std::invalid_argument("invalid endpoint role");
    }
}

ucp::borrow_intent convert_intent(int intent) {
    switch (intent) {
        case UCP_BORROW_READ:
            return ucp::borrow_intent::read;
        case UCP_BORROW_WRITE:
            return ucp::borrow_intent::write;
        case UCP_BORROW_ANY:
            return ucp::borrow_intent::any;
        default:
            throw std::invalid_argument("invalid borrow intent");
    }
}

ucp::routing_policy convert_routing(int routing) {
    switch (routing) {
        case UCP_ROUTING_ROUND_ROBIN:
            return ucp::routing_policy::round_robin;
        case UCP_ROUTING_WEIGHTED:
            return ucp::routing_policy::weighted;
        case UCP_ROUTING_READ_WRITE_SPLIT:
            return ucp::routing_policy::read_write_split;
        case UCP_ROUTING_CONSISTENT_HASH:
            return ucp::routing_policy::consistent_hash;
        case UCP_ROUTING_LATENCY_AWARE:
            return ucp::routing_policy::latency_aware;
        case UCP_ROUTING_SINGLE:
            return ucp::routing_policy::single;
        default:
            throw std::invalid_argument("invalid routing policy");
    }
}

ucp::wait_policy convert_wait_policy(int policy) {
    switch (policy) {
        case UCP_WAIT_PRIORITY:
            return ucp::wait_policy::priority;
        case UCP_WAIT_FAIR:
            return ucp::wait_policy::fair;
        case UCP_WAIT_FIFO:
            return ucp::wait_policy::fifo;
        default:
            throw std::invalid_argument("invalid wait policy");
    }
}

ucp::overload_policy convert_overload_policy(int policy) {
    switch (policy) {
        case UCP_OVERLOAD_FAIL_FAST:
            return ucp::overload_policy::fail_fast;
        case UCP_OVERLOAD_BLOCK:
            return ucp::overload_policy::block;
        case UCP_OVERLOAD_TIMEOUT:
            return ucp::overload_policy::timeout;
        default:
            throw std::invalid_argument("invalid overload policy");
    }
}

ucp::stats_mode convert_stats_mode(int mode) {
    switch (mode) {
        case UCP_STATS_DISABLED:
            return ucp::stats_mode::disabled;
        case UCP_STATS_COUNTERS_ONLY:
            return ucp::stats_mode::counters_only;
        case UCP_STATS_FULL:
            return ucp::stats_mode::full;
        default:
            throw std::invalid_argument("invalid stats mode");
    }
}

ucp::shutdown_policy convert_shutdown_policy(int policy) {
    switch (policy) {
        case UCP_SHUTDOWN_FORCE:
            return ucp::shutdown_policy::force;
        case UCP_SHUTDOWN_GRACEFUL:
            return ucp::shutdown_policy::graceful;
        default:
            throw std::invalid_argument("invalid shutdown policy");
    }
}

ucp::close_timeout_policy convert_close_timeout_policy(int policy) {
    switch (policy) {
        case UCP_CLOSE_DETACH_AFTER_TIMEOUT:
            return ucp::close_timeout_policy::detach_after_timeout;
        case UCP_CLOSE_FALLBACK_SYNC_AFTER_TIMEOUT:
            return ucp::close_timeout_policy::fallback_sync_after_timeout;
        case UCP_CLOSE_WAIT_FOR_BACKGROUND:
            return ucp::close_timeout_policy::wait_for_background;
        default:
            throw std::invalid_argument("invalid close timeout policy");
    }
}

ucp::fallback_mode convert_latency_fallback(int fallback) {
    switch (fallback) {
        case UCP_LATENCY_FALLBACK_SAME_GROUP:
            return ucp::fallback_mode::same_group;
        case UCP_LATENCY_FALLBACK_SAME_REGION:
            return ucp::fallback_mode::same_region;
        case UCP_LATENCY_FALLBACK_ANY_HEALTHY:
            return ucp::fallback_mode::any_healthy;
        case UCP_LATENCY_FALLBACK_FAIL_FAST:
            return ucp::fallback_mode::fail_fast;
        default:
            throw std::invalid_argument("invalid latency fallback mode");
    }
}

ucp::locality_policy convert_locality_policy(int policy) {
    switch (policy) {
        case UCP_LOCALITY_PREFER_WARM:
            return ucp::locality_policy::prefer_warm;
        case UCP_LOCALITY_STRICT_AFFINITY:
            return ucp::locality_policy::strict_affinity;
        case UCP_LOCALITY_DISABLED:
            return ucp::locality_policy::disabled;
        default:
            throw std::invalid_argument("invalid locality policy");
    }
}

ucp::brownout_mode convert_brownout_mode(int mode) {
    switch (mode) {
        case UCP_BROWNOUT_REJECT_NEW:
            return ucp::brownout_mode::reject_new;
        case UCP_BROWNOUT_SHED_LOW_PRIORITY:
            return ucp::brownout_mode::shed_low_priority;
        case UCP_BROWNOUT_DISABLED:
            return ucp::brownout_mode::disabled;
        default:
            throw std::invalid_argument("invalid brownout mode");
    }
}

ucp::endpoint_config convert_endpoint(const ucp_endpoint_config& endpoint) {
    ucp::endpoint_config converted;
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, id)) {
        converted.id = copy_c_string(endpoint.id);
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, group)) {
        converted.group = copy_c_string(endpoint.group);
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, region)) {
        converted.region = copy_c_string(endpoint.region);
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, role)) {
        converted.role = convert_role(endpoint.role);
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, weight)) {
        converted.weight = endpoint.weight == 0 ? 1 : endpoint.weight;
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, max_size)) {
        converted.max_size = endpoint.max_size;
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, tags_csv)) {
        converted.tags = split_csv(endpoint.tags_csv);
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, tenant_ids_csv)) {
        converted.tenant_ids = split_csv(endpoint.tenant_ids_csv);
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, stream_capacity)) {
        converted.stream_capacity = endpoint.stream_capacity;
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, resource_class)) {
        converted.resource_class = copy_c_string(endpoint.resource_class);
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, capability_tags_csv)) {
        converted.capability_tags = split_csv(endpoint.capability_tags_csv);
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, fallback_chain_csv)) {
        converted.fallback_chain = split_csv(endpoint.fallback_chain_csv);
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, device_id)) {
        converted.device.device_id = copy_c_string(endpoint.device_id);
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, numa_node)) {
        converted.device.numa_node = endpoint.numa_node;
    }
    if (UCP_ENDPOINT_HAS_FIELD(endpoint, exclusive)) {
        converted.exclusivity = endpoint.exclusive != 0
            ? ucp::exclusive_resource_policy::exclusive
            : ucp::exclusive_resource_policy::shared;
    }
    return converted;
}

ucp::borrow_options convert_borrow_options(const ucp_borrow_options& options) {
    ucp::borrow_options converted;
    if (UCP_BORROW_HAS_FIELD(options, intent)) {
        converted.intent = convert_intent(options.intent);
    }
    if (UCP_BORROW_HAS_FIELD(options, endpoint_hint)) {
        converted.endpoint_hint = copy_c_string(options.endpoint_hint);
    }
    if (UCP_BORROW_HAS_FIELD(options, route_hint)) {
        converted.route_hint = copy_c_string(options.route_hint);
    }
    if (UCP_BORROW_HAS_FIELD(options, group_hint)) {
        converted.group_hint = copy_c_string(options.group_hint);
    }
    if (UCP_BORROW_HAS_FIELD(options, region_hint)) {
        converted.region_hint = copy_c_string(options.region_hint);
    }
    if (UCP_BORROW_HAS_FIELD(options, tenant_id)) {
        converted.tenant_id = copy_c_string(options.tenant_id);
    }
    if (UCP_BORROW_HAS_FIELD(options, shard_key)) {
        converted.shard_key = copy_c_string(options.shard_key);
    }
    if (UCP_BORROW_HAS_FIELD(options, tag)) {
        converted.tag = copy_c_string(options.tag);
    }
    if (UCP_BORROW_HAS_FIELD(options, required_tags_csv)) {
        converted.required_tags = split_csv(options.required_tags_csv);
    }
    if (UCP_BORROW_HAS_FIELD(options, attach_tags_csv)) {
        converted.attach_tags = split_csv(options.attach_tags_csv);
    }
    if (UCP_BORROW_HAS_FIELD(options, pin_token)) {
        converted.pin_token = copy_c_string(options.pin_token);
    }
    if (UCP_BORROW_HAS_FIELD(options, hash_key)) {
        converted.hash_key = options.hash_key;
    }
    if (UCP_BORROW_HAS_FIELD(options, priority)) {
        converted.priority = options.priority;
    }
    if (UCP_BORROW_HAS_FIELD(options, affinity_key)) {
        converted.affinity_key = copy_c_string(options.affinity_key);
    }
    if (UCP_BORROW_HAS_FIELD(options, resource_class)) {
        converted.resource_class = copy_c_string(options.resource_class);
    }
    if (UCP_BORROW_HAS_FIELD(options, required_capabilities_csv)) {
        converted.required_capabilities = split_csv(options.required_capabilities_csv);
    }
    if (UCP_BORROW_HAS_FIELD(options, excluded_endpoint_ids_csv)) {
        converted.excluded_endpoint_ids = split_csv(options.excluded_endpoint_ids_csv);
    }
    if (UCP_BORROW_HAS_FIELD(options, device_id)) {
        converted.device_id = copy_c_string(options.device_id);
    }
    if (UCP_BORROW_HAS_FIELD(options, numa_node)) {
        converted.numa_node = options.numa_node;
    }
    if (UCP_BORROW_HAS_FIELD(options, workload_tag)) {
        converted.workload_tag = copy_c_string(options.workload_tag);
    }
    if (UCP_BORROW_HAS_FIELD(options, require_exclusive)) {
        converted.require_exclusive = options.require_exclusive != 0;
    }
    return converted;
}

ucp::pool_options convert_options(const ucp_pool_options& options) {
    ucp::pool_options converted;
    if (UCP_HAS_FIELD(options, min_size)) {
        converted.min_size = options.min_size;
    }
    if (UCP_HAS_FIELD(options, max_size)) {
        converted.max_size = options.max_size == 0 ? 32 : options.max_size;
    }
    if (UCP_HAS_FIELD(options, initial_size)) {
        converted.initial_size = options.initial_size;
    }
    if (UCP_HAS_FIELD(options, max_pending_waiters)) {
        converted.max_pending_waiters = options.max_pending_waiters;
    }
    if (UCP_HAS_FIELD(options, borrow_timeout_ms)) {
        converted.borrow_timeout = convert_milliseconds(options.borrow_timeout_ms, 500);
    }
    if (UCP_HAS_FIELD(options, idle_timeout_ms)) {
        converted.idle_timeout = convert_milliseconds(options.idle_timeout_ms, 300000);
    }
    if (UCP_HAS_FIELD(options, max_lifetime_ms)) {
        converted.max_lifetime = convert_milliseconds(options.max_lifetime_ms, 1800000);
    }
    if (UCP_HAS_FIELD(options, reaper_interval_ms)) {
        converted.reaper_interval = convert_milliseconds(options.reaper_interval_ms, 10000);
    }
    if (UCP_HAS_FIELD(options, reset_on_return)) {
        converted.reset_on_return = options.reset_on_return != 0;
    }
    if (UCP_HAS_FIELD(options, validate_on_borrow)) {
        converted.validate_on_borrow = options.validate_on_borrow != 0;
    }
    if (UCP_HAS_FIELD(options, validate_on_return)) {
        converted.validate_on_return = options.validate_on_return != 0;
    }
    if (UCP_HAS_FIELD(options, routing)) {
        converted.routing = convert_routing(options.routing);
    }
    if (UCP_HAS_FIELD(options, max_active_per_tenant)) {
        converted.max_active_per_tenant = options.max_active_per_tenant;
    }
    if (UCP_HAS_FIELD(options, wait_policy)) {
        converted.wait = convert_wait_policy(options.wait_policy);
    }
    if (UCP_HAS_FIELD(options, overload_policy)) {
        converted.overload = convert_overload_policy(options.overload_policy);
    }
    if (UCP_HAS_FIELD(options, stats_mode)) {
        converted.statistics = convert_stats_mode(options.stats_mode);
    }
    if (UCP_HAS_FIELD(options, enable_stats)) {
        converted.enable_stats = options.enable_stats != 0;
    }
    if (UCP_HAS_FIELD(options, enable_histograms)) {
        converted.enable_histograms = options.enable_histograms != 0;
    }
    if (UCP_HAS_FIELD(options, enable_leak_detection)) {
        converted.enable_leak_detection = options.enable_leak_detection != 0;
    }
    if (UCP_HAS_FIELD(options, shutdown_policy)) {
        converted.shutdown = convert_shutdown_policy(options.shutdown_policy);
    }
    if (UCP_HAS_FIELD(options, close_timeout_ms)) {
        converted.resources.close_timeout =
            convert_milliseconds(options.close_timeout_ms, 30000);
    }
    if (UCP_HAS_FIELD(options, close_timeout_policy)) {
        converted.resources.timeout_policy =
            convert_close_timeout_policy(options.close_timeout_policy);
    }
    if (UCP_HAS_FIELD(options, create_rate_limit_per_second)) {
        converted.create_rate_limit_per_second = options.create_rate_limit_per_second;
    }
    if (UCP_HAS_FIELD(options, max_orphaned_creates)) {
        converted.max_orphaned_creates = options.max_orphaned_creates;
    }
    if (UCP_HAS_FIELD(options, health_check_interval_ms)) {
        converted.health_check_interval =
            convert_milliseconds(options.health_check_interval_ms, 30000);
    }
    if (UCP_HAS_FIELD(options, leak_detection_threshold_ms)) {
        converted.leak_detection_threshold =
            convert_milliseconds(options.leak_detection_threshold_ms, 30000);
    }
    if (UCP_HAS_FIELD(options, latency_ewma_alpha)) {
        converted.latency_routing.ewma_alpha = options.latency_ewma_alpha;
    }
    if (UCP_HAS_FIELD(options, latency_error_penalty)) {
        converted.latency_routing.error_penalty = options.latency_error_penalty;
    }
    if (UCP_HAS_FIELD(options, latency_inflight_penalty)) {
        converted.latency_routing.inflight_penalty = options.latency_inflight_penalty;
    }
    if (UCP_HAS_FIELD(options, latency_cold_start_ms)) {
        converted.latency_routing.cold_start_latency =
            convert_milliseconds(options.latency_cold_start_ms, 10);
    }
    if (UCP_HAS_FIELD(options, latency_fallback)) {
        converted.latency_routing.fallback =
            convert_latency_fallback(options.latency_fallback);
    }
    if (UCP_HAS_FIELD(options, locality_policy)) {
        converted.locality.policy = convert_locality_policy(options.locality_policy);
    }
    if (UCP_HAS_FIELD(options, locality_warm_score_ttl_ms)) {
        converted.locality.warm_score_ttl =
            convert_milliseconds(options.locality_warm_score_ttl_ms, 0);
    }
    if (UCP_HAS_FIELD(options, brownout_mode)) {
        const auto mode = convert_brownout_mode(options.brownout_mode);
        converted.resilience.brownout.enabled = mode != ucp::brownout_mode::disabled;
        converted.resilience.brownout.mode = mode;
    }
    if (UCP_HAS_FIELD(options, brownout_shed_below_priority)) {
        converted.resilience.brownout.shed_below_priority =
            options.brownout_shed_below_priority;
    }
    if (UCP_HAS_FIELD(options, retry_enabled)) {
        converted.resilience.retry.enabled = options.retry_enabled != 0;
    }
    if (UCP_HAS_FIELD(options, retry_max_retries_per_window)) {
        converted.resilience.retry.max_retries_per_window =
            options.retry_max_retries_per_window;
        if (!UCP_HAS_FIELD(options, retry_enabled)) {
            converted.resilience.retry.enabled =
                options.retry_max_retries_per_window > 0;
        }
    }
    if (UCP_HAS_FIELD(options, retry_window_ms)) {
        converted.resilience.retry.window =
            convert_milliseconds(options.retry_window_ms, 1000);
    }
    if (UCP_HAS_FIELD(options, recovery_enabled)) {
        converted.resilience.recovery.enabled = options.recovery_enabled != 0;
    }
    if (UCP_HAS_FIELD(options, recovery_max_concurrent_probes)) {
        converted.resilience.recovery.max_concurrent_probes =
            options.recovery_max_concurrent_probes;
        if (!UCP_HAS_FIELD(options, recovery_enabled)) {
            converted.resilience.recovery.enabled =
                options.recovery_max_concurrent_probes > 0;
        }
    }
    if (UCP_HAS_FIELD(options, shadow_borrow_timeout_ms)) {
        converted.shadow_borrow_timeout =
            convert_milliseconds(options.shadow_borrow_timeout_ms, 1);
    }
    if (UCP_HAS_FIELD(options, endpoint_configs) &&
        UCP_HAS_FIELD(options, endpoint_count) &&
        options.endpoint_configs &&
        options.endpoint_count > 0) {
        converted.endpoints.clear();
        converted.endpoints.reserve(options.endpoint_count);
        for (std::size_t i = 0; i < options.endpoint_count; ++i) {
            converted.endpoints.push_back(convert_endpoint(options.endpoint_configs[i]));
        }
    }
    return converted;
}

std::shared_ptr<ucp_callback_config> copy_callbacks(const ucp_pool_options& options) {
    auto callbacks = std::make_shared<ucp_callback_config>();
    if (UCP_HAS_FIELD(options, user_data)) {
        callbacks->user_data = options.user_data;
    }
    if (UCP_HAS_FIELD(options, create)) {
        callbacks->create = options.create;
    }
    if (UCP_HAS_FIELD(options, reset)) {
        callbacks->reset = options.reset;
    }
    if (UCP_HAS_FIELD(options, close)) {
        callbacks->close = options.close;
    }
    if (UCP_HAS_FIELD(options, check)) {
        callbacks->check = options.check;
    }
    return callbacks;
}

class pool_call_guard {
public:
    explicit pool_call_guard(ucp_pool* pool, bool require_impl = true) noexcept {
        if (!pool) {
            status_ = UCP_INVALID_ARGUMENT;
            return;
        }
        try {
            std::shared_ptr<ucp_pool_control> control;
            {
                std::lock_guard<std::mutex> registry_lock(live_pools_mutex);
                const auto found = live_pools.find(pool);
                if (found == live_pools.end()) {
                    status_ = UCP_INVALID_ARGUMENT;
                    return;
                }
                control = found->second;
            }
            if (!control) {
                status_ = UCP_INVALID_ARGUMENT;
                return;
            }
            {
                std::lock_guard<std::mutex> lock(control->mutex);
                if (control->destroying) {
                    status_ = UCP_CLOSED;
                    return;
                }
                if (require_impl && !control->impl) {
                    status_ = UCP_INVALID_ARGUMENT;
                    return;
                }
                ++control->active_calls;
            }
            control_ = std::move(control);
            active_ = true;
            status_ = UCP_OK;
        } catch (...) {
            status_ = UCP_INTERNAL_ERROR;
        }
    }

    pool_call_guard(const pool_call_guard&) = delete;
    pool_call_guard& operator=(const pool_call_guard&) = delete;

    ~pool_call_guard() noexcept {
        if (!active_ || !control_) {
            return;
        }
        try {
            std::lock_guard<std::mutex> lock(control_->mutex);
            if (control_->active_calls > 0) {
                --control_->active_calls;
            }
            if (control_->active_calls == 0) {
                control_->cv.notify_all();
            }
        } catch (...) {
        }
    }

    [[nodiscard]] bool active() const noexcept {
        return active_;
    }

    [[nodiscard]] ucp_status status() const noexcept {
        return status_;
    }

    [[nodiscard]] ucp::connection_pool<void*>* impl() const noexcept {
        return control_ ? control_->impl.get() : nullptr;
    }

    [[nodiscard]] const std::shared_ptr<ucp_pool_control>& control() const noexcept {
        return control_;
    }

private:
    std::shared_ptr<ucp_pool_control> control_;
    bool active_ = false;
    ucp_status status_ = UCP_INVALID_ARGUMENT;
};

void copy_message(char* destination, std::size_t capacity, std::string_view message) noexcept {
    if (!destination || capacity == 0) {
        return;
    }
    const auto to_copy = std::min(capacity - 1, message.size());
    std::memcpy(destination, message.data(), to_copy);
    destination[to_copy] = '\0';
}

void remember_last_create_error(std::string_view message) noexcept {
    copy_message(last_create_error_buffer, sizeof(last_create_error_buffer), message);
    last_create_error_uses_buffer = false;
    try {
        last_create_error.assign(message.data(), message.size());
    } catch (...) {
        last_create_error.clear();
        last_create_error_uses_buffer = true;
    }
}

void set_error(const std::shared_ptr<ucp_pool_control>& control, const std::exception& ex) noexcept {
    if (control) {
        try {
            std::lock_guard<std::mutex> lock(control->mutex);
            control->last_error = ex.what();
        } catch (...) {
        }
    }
}

void set_error_message(
    const std::shared_ptr<ucp_pool_control>& control,
    std::string_view message) noexcept {
    if (control) {
        try {
            std::lock_guard<std::mutex> lock(control->mutex);
            control->last_error.assign(message.data(), message.size());
        } catch (...) {
        }
    }
}

std::uintptr_t pool_owner_id(const ucp_pool* pool) noexcept {
    return reinterpret_cast<std::uintptr_t>(pool);
}

bool connection_owner_matches_pool(ucp_pool* pool, const ucp_connection* connection) noexcept {
    if (!pool || !connection || connection->owner_id != pool_owner_id(pool)) {
        return false;
    }
    try {
        std::shared_ptr<ucp_pool_control> live_control;
        {
            std::lock_guard<std::mutex> registry_lock(live_pools_mutex);
            const auto found = live_pools.find(pool);
            if (found != live_pools.end()) {
                live_control = found->second;
            }
        }
        if (live_control && live_control != connection->owner_control) {
            return false;
        }
        return true;
    } catch (...) {
        return false;
    }
}

ucp_status release_connection_handle(
    ucp_connection* connection,
    bool invalidate,
    std::string_view operation) noexcept {
    if (!connection) {
        return UCP_INVALID_ARGUMENT;
    }
    auto control = connection->owner_control;
    try {
        if (invalidate) {
            connection->handle.invalidate();
        }
        delete connection;
        return UCP_OK;
    } catch (const std::exception& ex) {
        set_error(control, ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        std::string message;
        try {
            message = "unknown ";
            message += operation;
            message += " failure";
        } catch (...) {
            message = "unknown connection release failure";
        }
        set_error_message(control, message);
        return UCP_INTERNAL_ERROR;
    }
}

void fill_error_info(ucp_error_info* error, ucp_status status, std::string_view message) noexcept {
    remember_last_create_error(message);
    if (!error || error->struct_size < sizeof(error->struct_size)) {
        return;
    }
    if (UCP_ERROR_HAS_FIELD(*error, status)) {
        error->status = status;
    }
    const auto message_offset = offsetof(ucp_error_info, message);
    if (error->struct_size <= message_offset) {
        return;
    }
    const auto capacity = std::min(
        sizeof(error->message), error->struct_size - message_offset);
    if (capacity == 0) {
        return;
    }
    copy_message(error->message, capacity, message);
}

ucp_status allocate_string(std::string_view value, char** out) noexcept {
    if (!out) {
        return UCP_INVALID_ARGUMENT;
    }
    *out = nullptr;
    if (value.size() == std::numeric_limits<std::size_t>::max()) {
        return UCP_INTERNAL_ERROR;
    }
    auto* buffer = static_cast<char*>(std::malloc(value.size() + 1));
    if (!buffer) {
        return UCP_INTERNAL_ERROR;
    }
    std::memcpy(buffer, value.data(), value.size());
    buffer[value.size()] = '\0';
    *out = buffer;
    return UCP_OK;
}

char* duplicate_c_string(const std::string& value) {
    auto* buffer = static_cast<char*>(std::malloc(value.size() + 1));
    if (!buffer) {
        return nullptr;
    }
    std::memcpy(buffer, value.data(), value.size());
    buffer[value.size()] = '\0';
    return buffer;
}

void release_endpoint_stats_array(ucp_endpoint_stats* stats, std::size_t count) {
    if (!stats) {
        return;
    }
    for (std::size_t i = 0; i < count; ++i) {
        std::free(const_cast<char*>(stats[i].id));
        std::free(const_cast<char*>(stats[i].group));
        std::free(const_cast<char*>(stats[i].region));
        std::free(const_cast<char*>(stats[i].role));
        std::free(const_cast<char*>(stats[i].device_id));
    }
    std::free(stats);
}

bool fill_allocated_endpoint_stats(ucp_endpoint_stats& out,
                                   const ucp::endpoint_stats& endpoint) {
    out = {};
    out.struct_size = sizeof(ucp_endpoint_stats);
    out.id = duplicate_c_string(endpoint.id);
    out.group = duplicate_c_string(endpoint.group);
    out.region = duplicate_c_string(endpoint.region);
    out.role = duplicate_c_string(endpoint.role);
    out.device_id = duplicate_c_string(endpoint.device_id);
    if (!out.id || !out.group || !out.region || !out.role || !out.device_id) {
        return false;
    }
    out.total_connections = endpoint.total_connections;
    out.idle_connections = endpoint.idle_connections;
    out.active_connections = endpoint.active_connections;
    out.creating_connections = endpoint.creating_connections;
    out.checking_connections = endpoint.checking_connections;
    out.create_failure_total = endpoint.create_failure_total;
    out.health_failure_total = endpoint.health_failure_total;
    out.circuit_open = endpoint.circuit_open ? 1 : 0;
    out.circuit_open_remaining_ms = endpoint.circuit_open_remaining_ms;
    out.numa_node = endpoint.numa_node;
    out.device_online = endpoint.device_online ? 1 : 0;
    out.exclusive = endpoint.exclusive ? 1 : 0;
    return true;
}

template <class Struct>
std::size_t init_struct_prefix(Struct* value, std::size_t requested_size) noexcept {
    if (!value || requested_size == 0) {
        return 0;
    }
    const auto effective_size = std::min(requested_size, sizeof(Struct));
    std::memset(value, 0, effective_size);
    if (effective_size >= sizeof(value->struct_size)) {
        value->struct_size = effective_size;
    }
    return effective_size;
}

void init_pool_options_with_size(ucp_pool_options* options, std::size_t struct_size) {
    if (!options || init_struct_prefix(options, struct_size) < sizeof(options->struct_size)) {
        return;
    }
    if (UCP_HAS_FIELD(*options, max_size)) {
        options->max_size = 32;
    }
    if (UCP_HAS_FIELD(*options, max_pending_waiters)) {
        options->max_pending_waiters = 1024;
    }
    if (UCP_HAS_FIELD(*options, borrow_timeout_ms)) {
        options->borrow_timeout_ms = 500;
    }
    if (UCP_HAS_FIELD(*options, idle_timeout_ms)) {
        options->idle_timeout_ms = 300000;
    }
    if (UCP_HAS_FIELD(*options, max_lifetime_ms)) {
        options->max_lifetime_ms = 1800000;
    }
    if (UCP_HAS_FIELD(*options, reaper_interval_ms)) {
        options->reaper_interval_ms = 10000;
    }
    if (UCP_HAS_FIELD(*options, reset_on_return)) {
        options->reset_on_return = 1;
    }
    if (UCP_HAS_FIELD(*options, wait_policy)) {
        options->wait_policy = UCP_WAIT_FIFO;
    }
    if (UCP_HAS_FIELD(*options, overload_policy)) {
        options->overload_policy = UCP_OVERLOAD_TIMEOUT;
    }
    if (UCP_HAS_FIELD(*options, stats_mode)) {
        options->stats_mode = UCP_STATS_FULL;
    }
    if (UCP_HAS_FIELD(*options, enable_stats)) {
        options->enable_stats = 1;
    }
    if (UCP_HAS_FIELD(*options, enable_histograms)) {
        options->enable_histograms = 1;
    }
    if (UCP_HAS_FIELD(*options, enable_leak_detection)) {
        options->enable_leak_detection = 1;
    }
    if (UCP_HAS_FIELD(*options, shutdown_policy)) {
        options->shutdown_policy = UCP_SHUTDOWN_GRACEFUL;
    }
    if (UCP_HAS_FIELD(*options, close_timeout_ms)) {
        options->close_timeout_ms = 30000;
    }
    if (UCP_HAS_FIELD(*options, close_timeout_policy)) {
        options->close_timeout_policy = UCP_CLOSE_WAIT_FOR_BACKGROUND;
    }
    if (UCP_HAS_FIELD(*options, create_rate_limit_per_second)) {
        options->create_rate_limit_per_second = 100;
    }
    if (UCP_HAS_FIELD(*options, max_orphaned_creates)) {
        options->max_orphaned_creates = 64;
    }
    if (UCP_HAS_FIELD(*options, health_check_interval_ms)) {
        options->health_check_interval_ms = 30000;
    }
    if (UCP_HAS_FIELD(*options, leak_detection_threshold_ms)) {
        options->leak_detection_threshold_ms = 30000;
    }
    if (UCP_HAS_FIELD(*options, latency_ewma_alpha)) {
        options->latency_ewma_alpha = 0.2;
    }
    if (UCP_HAS_FIELD(*options, latency_error_penalty)) {
        options->latency_error_penalty = 1000.0;
    }
    if (UCP_HAS_FIELD(*options, latency_inflight_penalty)) {
        options->latency_inflight_penalty = 1.0;
    }
    if (UCP_HAS_FIELD(*options, latency_cold_start_ms)) {
        options->latency_cold_start_ms = 10;
    }
    if (UCP_HAS_FIELD(*options, latency_fallback)) {
        options->latency_fallback = UCP_LATENCY_FALLBACK_FAIL_FAST;
    }
    if (UCP_HAS_FIELD(*options, locality_policy)) {
        options->locality_policy = UCP_LOCALITY_DISABLED;
    }
    if (UCP_HAS_FIELD(*options, locality_warm_score_ttl_ms)) {
        options->locality_warm_score_ttl_ms = 0;
    }
    if (UCP_HAS_FIELD(*options, brownout_mode)) {
        options->brownout_mode = UCP_BROWNOUT_DISABLED;
    }
    if (UCP_HAS_FIELD(*options, brownout_shed_below_priority)) {
        options->brownout_shed_below_priority = 0;
    }
    if (UCP_HAS_FIELD(*options, retry_enabled)) {
        options->retry_enabled = 0;
    }
    if (UCP_HAS_FIELD(*options, retry_window_ms)) {
        options->retry_window_ms = 1000;
    }
    if (UCP_HAS_FIELD(*options, recovery_enabled)) {
        options->recovery_enabled = 0;
    }
    if (UCP_HAS_FIELD(*options, recovery_max_concurrent_probes)) {
        options->recovery_max_concurrent_probes = 1;
    }
    if (UCP_HAS_FIELD(*options, shadow_borrow_timeout_ms)) {
        options->shadow_borrow_timeout_ms = 1;
    }
}

void init_endpoint_config_with_size(ucp_endpoint_config* endpoint, std::size_t struct_size) {
    if (!endpoint || init_struct_prefix(endpoint, struct_size) < sizeof(endpoint->struct_size)) {
        return;
    }
    if (UCP_ENDPOINT_HAS_FIELD(*endpoint, role)) {
        endpoint->role = UCP_ENDPOINT_ANY;
    }
    if (UCP_ENDPOINT_HAS_FIELD(*endpoint, weight)) {
        endpoint->weight = 1;
    }
    if (UCP_ENDPOINT_HAS_FIELD(*endpoint, numa_node)) {
        endpoint->numa_node = -1;
    }
}

void init_borrow_options_with_size(ucp_borrow_options* options, std::size_t struct_size) {
    if (!options || init_struct_prefix(options, struct_size) < sizeof(options->struct_size)) {
        return;
    }
    if (UCP_BORROW_HAS_FIELD(*options, timeout_ms)) {
        options->timeout_ms = UCP_DURATION_DEFAULT;
    }
    if (UCP_BORROW_HAS_FIELD(*options, intent)) {
        options->intent = UCP_BORROW_ANY;
    }
    if (UCP_BORROW_HAS_FIELD(*options, numa_node)) {
        options->numa_node = -1;
    }
}

constexpr std::size_t legacy_pool_options_size = offsetof(ucp_pool_options, wait_policy);
constexpr std::size_t legacy_endpoint_config_size =
    offsetof(ucp_endpoint_config, stream_capacity);
constexpr std::size_t legacy_borrow_options_size =
    offsetof(ucp_borrow_options, affinity_key);
constexpr std::size_t legacy_pool_stats_size =
    offsetof(ucp_pool_stats, close_timeout_total);
constexpr std::size_t legacy_endpoint_stats_size =
    offsetof(ucp_endpoint_stats, device_id);

} // namespace

void ucp_pool_options_init(ucp_pool_options* options) {
    init_pool_options_with_size(options, legacy_pool_options_size);
}

void ucp_pool_options_init_s(ucp_pool_options* options, size_t struct_size) {
    init_pool_options_with_size(options, struct_size);
}

void ucp_endpoint_config_init(ucp_endpoint_config* endpoint) {
    init_endpoint_config_with_size(endpoint, legacy_endpoint_config_size);
}

void ucp_endpoint_config_init_s(ucp_endpoint_config* endpoint, size_t struct_size) {
    init_endpoint_config_with_size(endpoint, struct_size);
}

void ucp_borrow_options_init(ucp_borrow_options* options) {
    init_borrow_options_with_size(options, legacy_borrow_options_size);
}

void ucp_borrow_options_init_s(ucp_borrow_options* options, size_t struct_size) {
    init_borrow_options_with_size(options, struct_size);
}

void ucp_pool_stats_init(ucp_pool_stats* stats) {
    init_struct_prefix(stats, legacy_pool_stats_size);
}

void ucp_pool_stats_init_s(ucp_pool_stats* stats, size_t struct_size) {
    init_struct_prefix(stats, struct_size);
}

void ucp_endpoint_stats_init(ucp_endpoint_stats* stats) {
    init_struct_prefix(stats, legacy_endpoint_stats_size);
}

void ucp_endpoint_stats_init_s(ucp_endpoint_stats* stats, size_t struct_size) {
    init_struct_prefix(stats, struct_size);
}

void ucp_error_info_init(ucp_error_info* error) {
    init_struct_prefix(error, sizeof(ucp_error_info));
}

void ucp_error_info_init_s(ucp_error_info* error, size_t struct_size) {
    init_struct_prefix(error, struct_size);
}

uint32_t ucp_get_abi_version(void) {
    return UCP_ABI_VERSION;
}

uint64_t ucp_get_feature_flags(void) {
    return feature_flags;
}

ucp_pool* ucp_pool_create(const ucp_pool_options* options) {
    ucp_pool* pool = nullptr;
    const auto status = ucp_pool_create_ex(options, &pool, nullptr);
    return status == UCP_OK ? pool : nullptr;
}

ucp_status ucp_pool_create_ex(
    const ucp_pool_options* options,
    ucp_pool** out_pool,
    ucp_error_info* error) {
    if (out_pool) {
        *out_pool = nullptr;
    }
    if (!options ||
        options->struct_size < offsetof(ucp_pool_options, create) + sizeof(options->create) ||
        !options->create ||
        !out_pool) {
        fill_error_info(error, UCP_INVALID_ARGUMENT, "invalid pool create arguments");
        return UCP_INVALID_ARGUMENT;
    }
    try {
        auto pool = std::make_unique<ucp_pool>();
        auto control = std::make_shared<ucp_pool_control>();
        control->callbacks = copy_callbacks(*options);
        pool->control = control;
        ucp::connection_factory<void*> factory;
        factory.create = [callbacks = control->callbacks] {
            auto* connection = callbacks->create(callbacks->user_data);
            if (!connection) {
                throw ucp::connection_create_error("C create callback returned null");
            }
            return connection;
        };
        factory.reset = [callbacks = control->callbacks](void*& connection) {
            if (callbacks->reset && callbacks->reset(connection, callbacks->user_data) != 0) {
                throw std::runtime_error("C reset callback failed");
            }
        };
        factory.close = [callbacks = control->callbacks](void*& connection) {
            if (callbacks->close) {
                callbacks->close(connection, callbacks->user_data);
            }
            connection = nullptr;
        };

        ucp::health_checker<void*> checker;
        checker.check = [callbacks = control->callbacks](void*& connection) {
            if (!callbacks->check || callbacks->check(connection, callbacks->user_data) == 0) {
                return ucp::health_result::healthy();
            }
            return ucp::health_result::broken("C health callback failed");
        };

        control->impl = std::make_unique<ucp::connection_pool<void*>>(
            std::move(factory), std::move(checker), convert_options(*options));
        {
            std::lock_guard<std::mutex> registry_lock(live_pools_mutex);
            live_pools.emplace(pool.get(), control);
        }
        *out_pool = pool.release();
        fill_error_info(error, UCP_OK, "");
        return UCP_OK;
    } catch (const ucp::invalid_pool_options& ex) {
        fill_error_info(error, UCP_INVALID_ARGUMENT, ex.what());
        return UCP_INVALID_ARGUMENT;
    } catch (const std::invalid_argument& ex) {
        fill_error_info(error, UCP_INVALID_ARGUMENT, ex.what());
        return UCP_INVALID_ARGUMENT;
    } catch (const ucp::connection_create_error& ex) {
        fill_error_info(error, UCP_CREATE_FAILED, ex.what());
        return UCP_CREATE_FAILED;
    } catch (const std::bad_alloc& ex) {
        fill_error_info(error, UCP_INTERNAL_ERROR, ex.what());
        return UCP_INTERNAL_ERROR;
    } catch (const std::exception& ex) {
        fill_error_info(error, UCP_INTERNAL_ERROR, ex.what());
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        fill_error_info(error, UCP_INTERNAL_ERROR, "unknown pool create failure");
        return UCP_INTERNAL_ERROR;
    }
}

ucp_status ucp_pool_destroy(ucp_pool* pool) {
    if (!pool) {
        return UCP_INVALID_ARGUMENT;
    }
    try {
        std::shared_ptr<ucp_pool_control> control;
        {
            std::lock_guard<std::mutex> registry_lock(live_pools_mutex);
            const auto found = live_pools.find(pool);
            if (found == live_pools.end()) {
                return UCP_INVALID_ARGUMENT;
            }
            control = found->second;
            live_pools.erase(found);
        }
        std::unique_ptr<ucp::connection_pool<void*>> impl;
        if (control) {
            std::unique_lock<std::mutex> lock(control->mutex);
            control->destroying = true;
            control->cv.wait(lock, [&control] {
                return control->active_calls == 0;
            });
            impl = std::move(control->impl);
        }
        impl.reset();
        delete pool;
        return UCP_OK;
    } catch (...) {
        return UCP_INTERNAL_ERROR;
    }
}

ucp_status ucp_pool_warmup(ucp_pool* pool) {
    pool_call_guard call(pool);
    if (!call.active()) {
        return call.status();
    }
    auto* impl = call.impl();
    if (!impl) {
        return UCP_INVALID_ARGUMENT;
    }
    try {
        impl->warmup();
        return UCP_OK;
    } catch (const std::invalid_argument& ex) {
        set_error(call.control(), ex);
        return UCP_INVALID_ARGUMENT;
    } catch (const ucp::invalid_pool_options& ex) {
        set_error(call.control(), ex);
        return UCP_INVALID_ARGUMENT;
    } catch (const ucp::pool_closed& ex) {
        set_error(call.control(), ex);
        return UCP_CLOSED;
    } catch (const ucp::connection_create_error& ex) {
        set_error(call.control(), ex);
        return UCP_CREATE_FAILED;
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        set_error_message(call.control(), "unknown warmup failure");
        return UCP_INTERNAL_ERROR;
    }
}

ucp_status ucp_pool_resize(ucp_pool* pool, size_t min_size, size_t max_size) {
    pool_call_guard call(pool);
    if (!call.active()) {
        return call.status();
    }
    auto* impl = call.impl();
    if (!impl) {
        return UCP_INVALID_ARGUMENT;
    }
    try {
        impl->resize(ucp::pool_resize_options{min_size, max_size});
        return UCP_OK;
    } catch (const std::invalid_argument& ex) {
        set_error(call.control(), ex);
        return UCP_INVALID_ARGUMENT;
    } catch (const ucp::invalid_pool_options& ex) {
        set_error(call.control(), ex);
        return UCP_INVALID_ARGUMENT;
    } catch (const ucp::pool_closed& ex) {
        set_error(call.control(), ex);
        return UCP_CLOSED;
    } catch (const ucp::connection_create_error& ex) {
        set_error(call.control(), ex);
        return UCP_CREATE_FAILED;
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        set_error_message(call.control(), "unknown resize failure");
        return UCP_INTERNAL_ERROR;
    }
}

ucp_status ucp_borrow_for(ucp_pool* pool, ucp_connection** out_connection, uint64_t timeout_ms) {
    if (!out_connection) {
        return UCP_INVALID_ARGUMENT;
    }
    if (!valid_milliseconds(timeout_ms)) {
        return UCP_INVALID_ARGUMENT;
    }
    pool_call_guard call(pool);
    if (!call.active()) {
        return call.status();
    }
    auto* impl = call.impl();
    if (!impl) {
        return UCP_INVALID_ARGUMENT;
    }
    *out_connection = nullptr;
    try {
        std::optional<ucp::borrowed_connection<void*>> handle;
        if (timeout_ms == UCP_DURATION_DEFAULT) {
            handle = impl->borrow();
        } else {
            handle = impl->borrow_for(convert_milliseconds(timeout_ms, 0));
        }
        if (!handle) {
            return UCP_TIMEOUT;
        }
        auto wrapper = std::make_unique<ucp_connection>();
        wrapper->owner_id = pool_owner_id(pool);
        wrapper->owner_control = call.control();
        wrapper->handle = std::move(*handle);
        *out_connection = wrapper.release();
        return UCP_OK;
    } catch (const std::invalid_argument& ex) {
        set_error(call.control(), ex);
        return UCP_INVALID_ARGUMENT;
    } catch (const ucp::pool_closed& ex) {
        set_error(call.control(), ex);
        return UCP_CLOSED;
    } catch (const ucp::borrow_timeout& ex) {
        set_error(call.control(), ex);
        return UCP_TIMEOUT;
    } catch (const ucp::connection_create_error& ex) {
        set_error(call.control(), ex);
        return UCP_CREATE_FAILED;
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        set_error_message(call.control(), "unknown borrow failure");
        return UCP_INTERNAL_ERROR;
    }
}

ucp_status ucp_borrow_with_options(
    ucp_pool* pool,
    const ucp_borrow_options* options,
    ucp_connection** out_connection) {
    if (!options || !out_connection ||
        options->struct_size < sizeof(options->struct_size)) {
        return UCP_INVALID_ARGUMENT;
    }
    pool_call_guard call(pool);
    if (!call.active()) {
        return call.status();
    }
    auto* impl = call.impl();
    if (!impl) {
        return UCP_INVALID_ARGUMENT;
    }
    *out_connection = nullptr;
    try {
        const auto borrow_options = convert_borrow_options(*options);
        std::optional<ucp::borrowed_connection<void*>> handle;
        const bool has_timeout = UCP_BORROW_HAS_FIELD(*options, timeout_ms) &&
            options->timeout_ms != UCP_DURATION_DEFAULT;
        if (has_timeout && !valid_milliseconds(options->timeout_ms)) {
            return UCP_INVALID_ARGUMENT;
        }
        if (has_timeout) {
            handle = impl->borrow_for(
                convert_milliseconds(options->timeout_ms, 0), borrow_options);
        } else {
            handle = impl->borrow(borrow_options);
        }
        if (!handle) {
            return UCP_TIMEOUT;
        }
        auto wrapper = std::make_unique<ucp_connection>();
        wrapper->owner_id = pool_owner_id(pool);
        wrapper->owner_control = call.control();
        wrapper->handle = std::move(*handle);
        *out_connection = wrapper.release();
        return UCP_OK;
    } catch (const std::invalid_argument& ex) {
        set_error(call.control(), ex);
        return UCP_INVALID_ARGUMENT;
    } catch (const ucp::pool_closed& ex) {
        set_error(call.control(), ex);
        return UCP_CLOSED;
    } catch (const ucp::borrow_timeout& ex) {
        set_error(call.control(), ex);
        return UCP_TIMEOUT;
    } catch (const ucp::borrow_cancelled& ex) {
        set_error(call.control(), ex);
        return UCP_CANCELLED;
    } catch (const ucp::connection_create_error& ex) {
        set_error(call.control(), ex);
        return UCP_CREATE_FAILED;
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        set_error_message(call.control(), "unknown borrow failure");
        return UCP_INTERNAL_ERROR;
    }
}

ucp_status ucp_borrow(ucp_pool* pool, ucp_connection** out_connection, uint64_t timeout_ms) {
    return ucp_borrow_for(pool, out_connection, timeout_ms);
}

ucp_status ucp_try_borrow(ucp_pool* pool, ucp_connection** out_connection) {
    if (!out_connection) {
        return UCP_INVALID_ARGUMENT;
    }
    pool_call_guard call(pool);
    if (!call.active()) {
        return call.status();
    }
    auto* impl = call.impl();
    if (!impl) {
        return UCP_INVALID_ARGUMENT;
    }
    *out_connection = nullptr;
    try {
        auto handle = impl->try_borrow();
        if (!handle) {
            return UCP_TIMEOUT;
        }
        auto wrapper = std::make_unique<ucp_connection>();
        wrapper->owner_id = pool_owner_id(pool);
        wrapper->owner_control = call.control();
        wrapper->handle = std::move(*handle);
        *out_connection = wrapper.release();
        return UCP_OK;
    } catch (const std::invalid_argument& ex) {
        set_error(call.control(), ex);
        return UCP_INVALID_ARGUMENT;
    } catch (const ucp::pool_closed& ex) {
        set_error(call.control(), ex);
        return UCP_CLOSED;
    } catch (const ucp::connection_create_error& ex) {
        set_error(call.control(), ex);
        return UCP_CREATE_FAILED;
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        set_error_message(call.control(), "unknown try_borrow failure");
        return UCP_INTERNAL_ERROR;
    }
}

void* ucp_connection_get(ucp_connection* connection) {
    if (!connection || !connection->handle) {
        return nullptr;
    }
    return connection->handle.get();
}

ucp_status ucp_return(ucp_pool* pool, ucp_connection* connection) {
    if (!pool || !connection) {
        return UCP_INVALID_ARGUMENT;
    }
    if (!connection_owner_matches_pool(pool, connection)) {
        return UCP_INVALID_ARGUMENT;
    }
    return release_connection_handle(connection, false, "return");
}

ucp_status ucp_invalidate(ucp_pool* pool, ucp_connection* connection) {
    if (!pool || !connection) {
        return UCP_INVALID_ARGUMENT;
    }
    if (!connection_owner_matches_pool(pool, connection)) {
        return UCP_INVALID_ARGUMENT;
    }
    return release_connection_handle(connection, true, "invalidate");
}

ucp_status ucp_connection_release(ucp_connection* connection) {
    return release_connection_handle(connection, false, "connection release");
}

ucp_status ucp_connection_invalidate(ucp_connection* connection) {
    return release_connection_handle(connection, true, "connection invalidate");
}

ucp_status ucp_pool_get_stats(ucp_pool* pool, ucp_pool_stats* stats) {
    if (!stats || stats->struct_size < sizeof(stats->struct_size)) {
        return UCP_INVALID_ARGUMENT;
    }
    pool_call_guard call(pool);
    if (!call.active()) {
        return call.status();
    }
    auto* impl = call.impl();
    if (!impl) {
        return UCP_INVALID_ARGUMENT;
    }
    try {
        const auto snapshot = impl->stats();
        if (UCP_STATS_HAS_FIELD(*stats, total_connections)) {
            stats->total_connections = snapshot.total_connections;
        }
        if (UCP_STATS_HAS_FIELD(*stats, idle_connections)) {
            stats->idle_connections = snapshot.idle_connections;
        }
        if (UCP_STATS_HAS_FIELD(*stats, active_connections)) {
            stats->active_connections = snapshot.active_connections;
        }
        if (UCP_STATS_HAS_FIELD(*stats, creating_connections)) {
            stats->creating_connections = snapshot.creating_connections;
        }
        if (UCP_STATS_HAS_FIELD(*stats, waiting_requests)) {
            stats->waiting_requests = snapshot.waiting_requests;
        }
        if (UCP_STATS_HAS_FIELD(*stats, borrowed_total)) {
            stats->borrowed_total = snapshot.borrowed_total;
        }
        if (UCP_STATS_HAS_FIELD(*stats, returned_total)) {
            stats->returned_total = snapshot.returned_total;
        }
        if (UCP_STATS_HAS_FIELD(*stats, invalidated_total)) {
            stats->invalidated_total = snapshot.invalidated_total;
        }
        if (UCP_STATS_HAS_FIELD(*stats, borrow_timeout_total)) {
            stats->borrow_timeout_total = snapshot.borrow_timeout_total;
        }
        if (UCP_STATS_HAS_FIELD(*stats, borrow_cancelled_total)) {
            stats->borrow_cancelled_total = snapshot.borrow_cancelled_total;
        }
        if (UCP_STATS_HAS_FIELD(*stats, tenant_quota_reject_total)) {
            stats->tenant_quota_reject_total = snapshot.tenant_quota_reject_total;
        }
        if (UCP_STATS_HAS_FIELD(*stats, create_failure_total)) {
            stats->create_failure_total = snapshot.create_failure_total;
        }
        if (UCP_STATS_HAS_FIELD(*stats, reset_failure_total)) {
            stats->reset_failure_total = snapshot.reset_failure_total;
        }
        if (UCP_STATS_HAS_FIELD(*stats, health_failure_total)) {
            stats->health_failure_total = snapshot.health_failure_total;
        }
        if (UCP_STATS_HAS_FIELD(*stats, retired_total)) {
            stats->retired_total = snapshot.retired_total;
        }
        if (UCP_STATS_HAS_FIELD(*stats, close_timeout_total)) {
            stats->close_timeout_total = snapshot.close_timeout_total;
        }
        if (UCP_STATS_HAS_FIELD(*stats, idle_enqueue_failure_total)) {
            stats->idle_enqueue_failure_total = snapshot.idle_enqueue_failure_total;
        }
        return UCP_OK;
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        set_error_message(call.control(), "unknown stats failure");
        return UCP_INTERNAL_ERROR;
    }
}

ucp_status ucp_pool_get_endpoint_stats(
    ucp_pool* pool,
    ucp_endpoint_stats* stats,
    size_t capacity,
    size_t* out_count) {
    if (!out_count) {
        return UCP_INVALID_ARGUMENT;
    }
    pool_call_guard call(pool);
    if (!call.active()) {
        return call.status();
    }
    auto* impl = call.impl();
    if (!impl) {
        return UCP_INVALID_ARGUMENT;
    }
    try {
        const auto snapshot = impl->stats();
        {
            std::lock_guard<std::mutex> lock(call.control()->mutex);
            call.control()->last_endpoint_stats = snapshot.endpoints;
            *out_count = call.control()->last_endpoint_stats.size();
            if (!stats || capacity == 0) {
                return UCP_OK;
            }
            const auto limit = std::min(capacity, call.control()->last_endpoint_stats.size());
            for (std::size_t i = 0; i < limit; ++i) {
                if (stats[i].struct_size < sizeof(stats[i].struct_size)) {
                    return UCP_INVALID_ARGUMENT;
                }
                const auto& endpoint = call.control()->last_endpoint_stats[i];
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], id)) {
                    stats[i].id = nullptr;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], group)) {
                    stats[i].group = nullptr;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], region)) {
                    stats[i].region = nullptr;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], role)) {
                    stats[i].role = nullptr;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], total_connections)) {
                    stats[i].total_connections = endpoint.total_connections;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], idle_connections)) {
                    stats[i].idle_connections = endpoint.idle_connections;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], active_connections)) {
                    stats[i].active_connections = endpoint.active_connections;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], creating_connections)) {
                    stats[i].creating_connections = endpoint.creating_connections;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], checking_connections)) {
                    stats[i].checking_connections = endpoint.checking_connections;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], create_failure_total)) {
                    stats[i].create_failure_total = endpoint.create_failure_total;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], health_failure_total)) {
                    stats[i].health_failure_total = endpoint.health_failure_total;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], circuit_open)) {
                    stats[i].circuit_open = endpoint.circuit_open ? 1 : 0;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], circuit_open_remaining_ms)) {
                    stats[i].circuit_open_remaining_ms = endpoint.circuit_open_remaining_ms;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], device_id)) {
                    stats[i].device_id = nullptr;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], numa_node)) {
                    stats[i].numa_node = endpoint.numa_node;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], device_online)) {
                    stats[i].device_online = endpoint.device_online ? 1 : 0;
                }
                if (UCP_ENDPOINT_STATS_HAS_FIELD(stats[i], exclusive)) {
                    stats[i].exclusive = endpoint.exclusive ? 1 : 0;
                }
            }
        }
        return UCP_OK;
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        set_error_message(call.control(), "unknown endpoint stats failure");
        return UCP_INTERNAL_ERROR;
    }
}

ucp_status ucp_pool_get_endpoint_stats_alloc(
    ucp_pool* pool,
    ucp_endpoint_stats** out_stats,
    size_t* out_count) {
    if (!out_stats || !out_count) {
        return UCP_INVALID_ARGUMENT;
    }
    pool_call_guard call(pool);
    if (!call.active()) {
        return call.status();
    }
    auto* impl = call.impl();
    if (!impl) {
        return UCP_INVALID_ARGUMENT;
    }
    *out_stats = nullptr;
    *out_count = 0;
    try {
        const auto snapshot = impl->stats();
        const auto count = snapshot.endpoints.size();
        if (count == 0) {
            return UCP_OK;
        }
        auto* buffer = static_cast<ucp_endpoint_stats*>(
            std::calloc(count, sizeof(ucp_endpoint_stats)));
        if (!buffer) {
            return UCP_INTERNAL_ERROR;
        }
        for (std::size_t i = 0; i < count; ++i) {
            if (!fill_allocated_endpoint_stats(buffer[i], snapshot.endpoints[i])) {
                release_endpoint_stats_array(buffer, count);
                return UCP_INTERNAL_ERROR;
            }
        }
        *out_stats = buffer;
        *out_count = count;
        return UCP_OK;
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        set_error_message(call.control(), "unknown endpoint stats allocation failure");
        return UCP_INTERNAL_ERROR;
    }
}

void ucp_endpoint_stats_free(ucp_endpoint_stats* stats, size_t count) {
    release_endpoint_stats_array(stats, count);
}

const char* ucp_pool_dump_json(ucp_pool* pool) {
    pool_call_guard call(pool);
    if (!call.active()) {
        return "";
    }
    auto* impl = call.impl();
    if (!impl) {
        return "";
    }
    static thread_local std::string json;
    try {
        json = impl->dump_json();
        {
            std::lock_guard<std::mutex> lock(call.control()->mutex);
            call.control()->last_json = json;
        }
        return json.c_str();
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return "";
    } catch (...) {
        set_error_message(call.control(), "unknown json dump failure");
        return "";
    }
}

const char* ucp_pool_dump_diagnostics_json(ucp_pool* pool) {
    pool_call_guard call(pool);
    if (!call.active()) {
        return "";
    }
    auto* impl = call.impl();
    if (!impl) {
        return "";
    }
    static thread_local std::string json;
    try {
        json = impl->dump_diagnostics_json();
        {
            std::lock_guard<std::mutex> lock(call.control()->mutex);
            call.control()->last_json = json;
        }
        return json.c_str();
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return "";
    } catch (...) {
        set_error_message(call.control(), "unknown diagnostics dump failure");
        return "";
    }
}

const char* ucp_status_message(ucp_status status) {
    switch (status) {
        case UCP_OK:
            return "ok";
        case UCP_INVALID_ARGUMENT:
            return "invalid argument";
        case UCP_TIMEOUT:
            return "timeout";
        case UCP_CLOSED:
            return "pool closed";
        case UCP_CREATE_FAILED:
            return "connection create failed";
        case UCP_CANCELLED:
            return "cancelled";
        case UCP_INTERNAL_ERROR:
        default:
            return "internal error";
    }
}

const char* ucp_error_message(ucp_status status) {
    return ucp_status_message(status);
}

const char* ucp_last_create_error(void) {
    return last_create_error_uses_buffer
        ? last_create_error_buffer
        : last_create_error.c_str();
}

const char* ucp_pool_last_error(ucp_pool* pool) {
    pool_call_guard call(pool, false);
    if (!call.active()) {
        return "";
    }
    static thread_local std::string error;
    try {
        {
            std::lock_guard<std::mutex> lock(call.control()->mutex);
            error = call.control()->last_error;
        }
    } catch (...) {
        return "";
    }
    return error.c_str();
}

ucp_status ucp_pool_dump_json_alloc(ucp_pool* pool, char** out_json) {
    if (!out_json) {
        return UCP_INVALID_ARGUMENT;
    }
    pool_call_guard call(pool);
    if (!call.active()) {
        return call.status();
    }
    auto* impl = call.impl();
    if (!impl) {
        return UCP_INVALID_ARGUMENT;
    }
    try {
        return allocate_string(impl->dump_json(), out_json);
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        set_error_message(call.control(), "unknown json allocation failure");
        return UCP_INTERNAL_ERROR;
    }
}

ucp_status ucp_pool_dump_diagnostics_json_alloc(ucp_pool* pool, char** out_json) {
    if (!out_json) {
        return UCP_INVALID_ARGUMENT;
    }
    pool_call_guard call(pool);
    if (!call.active()) {
        return call.status();
    }
    auto* impl = call.impl();
    if (!impl) {
        return UCP_INVALID_ARGUMENT;
    }
    try {
        return allocate_string(impl->dump_diagnostics_json(), out_json);
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        set_error_message(call.control(), "unknown diagnostics allocation failure");
        return UCP_INTERNAL_ERROR;
    }
}

ucp_status ucp_last_create_error_alloc(char** out_error) {
    return allocate_string(ucp_last_create_error(), out_error);
}

ucp_status ucp_pool_last_error_alloc(ucp_pool* pool, char** out_error) {
    if (!out_error) {
        return UCP_INVALID_ARGUMENT;
    }
    pool_call_guard call(pool, false);
    if (!call.active()) {
        return call.status();
    }
    try {
        std::string error;
        {
            std::lock_guard<std::mutex> lock(call.control()->mutex);
            error = call.control()->last_error;
        }
        return allocate_string(error, out_error);
    } catch (const std::exception& ex) {
        set_error(call.control(), ex);
        return UCP_INTERNAL_ERROR;
    } catch (...) {
        set_error_message(call.control(), "unknown last error allocation failure");
        return UCP_INTERNAL_ERROR;
    }
}

void ucp_string_free(char* value) {
    std::free(value);
}
