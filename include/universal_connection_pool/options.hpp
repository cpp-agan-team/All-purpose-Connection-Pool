#pragma once

#include "universal_connection_pool/endpoint.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace ucp {

enum class wait_policy {
    fifo,
    priority,
    fair
};

enum class overload_policy {
    timeout,
    fail_fast,
    block,
    custom
};

enum class overload_action {
    reject,
    enqueue,
    shed_low_priority,
    create_if_allowed
};

enum class stats_mode {
    disabled,
    counters_only,
    full
};

enum class validation_policy {
    never,
    on_borrow,
    on_return,
    background
};

enum class purge_policy {
    lazy,
    eager,
    manual
};

enum class shutdown_policy {
    graceful,
    force
};

enum class close_timeout_policy {
    wait_for_background,
    detach_after_timeout,
    fallback_sync_after_timeout
};

enum class priority_class {
    low,
    normal,
    high,
    critical
};

enum class quota_overflow_policy {
    reject,
    queue,
    borrow_from_shared,
    shed_low_priority
};

enum class performance_profile {
    balanced,
    low_latency,
    high_throughput,
    diagnostics
};

enum class brownout_mode {
    disabled,
    reject_new,
    shed_low_priority
};

enum class locality_policy {
    disabled,
    prefer_warm,
    strict_affinity
};

enum class migration_policy {
    allow,
    reject_cross_locality
};

enum class policy_template_kind {
    custom,
    database_read_write_split,
    latency_sensitive_gateway,
    batch_worker,
    grpc_multiplexed,
    device_exclusive
};

enum class connection_state {
    idle,
    active,
    checking,
    closing,
    broken,
    retired
};

enum class resource_cleanliness {
    clean,
    dirty_resettable,
    dirty_unresettable,
    pinned,
    quarantined
};

enum class return_policy {
    reuse,
    reset_then_reuse,
    close,
    quarantine
};

enum class reset_result {
    success,
    failed,
    unsupported
};

struct return_decision {
    resource_cleanliness state = resource_cleanliness::clean;
    return_policy policy = return_policy::reuse;
    bool close_instead_of_reuse = false;
};

struct protocol_contract {
    bool reusable = true;
    bool resettable = true;
    bool thread_affine = false;
    bool multiplexed = false;
    bool allow_cross_tenant_reuse = true;
    std::size_t max_streams = 1;
    resource_cleanliness default_state = resource_cleanliness::clean;
    return_policy dirty_unresettable_policy = return_policy::close;
    return_policy quarantined_policy = return_policy::quarantine;
};

struct topology_options {
    std::chrono::milliseconds refresh_interval{std::chrono::seconds(30)};
    std::chrono::milliseconds drain_timeout{std::chrono::seconds(60)};
    bool prewarm_new_endpoints = true;
    bool keep_retired_until_active_return = true;
};

struct latency_routing_options {
    fallback_mode fallback = fallback_mode::fail_fast;
    std::chrono::milliseconds cold_start_latency{std::chrono::milliseconds(10)};
    double ewma_alpha = 0.2;
    double error_penalty = 1000.0;
    double inflight_penalty = 1.0;
};

struct multiplexed_connection_traits {
    bool multiplexed = true;
    std::size_t max_streams_per_connection = 1;
};

struct stream_pool_options {
    std::size_t max_streams_per_connection = 1;
    bool create_new_connection_on_saturation = true;
};

struct resource_pool_options {
    std::function<void(std::function<void()>)> close_executor;
    std::chrono::milliseconds close_timeout{std::chrono::seconds(30)};
    close_timeout_policy timeout_policy = close_timeout_policy::wait_for_background;
};

struct metrics_sampling_options {
    std::size_t wait_time_histogram_sample_rate = 1;
};

struct fast_path_options {
    bool skip_redundant_notify = true;
    bool prefer_idle_fast_path = true;
};

struct performance_options {
    performance_profile profile = performance_profile::balanced;
    // Reserved for future sharded pool-state implementations; current pools use one state mutex.
    std::size_t lock_shard_count = 1;
    metrics_sampling_options metrics_sampling;
    fast_path_options fast_path;
};

struct tenant_quota {
    std::string tenant_id;
    std::size_t max_active = 0;
    std::size_t burst_active = 0;
    priority_class priority = priority_class::normal;
    quota_overflow_policy overflow = quota_overflow_policy::queue;
    std::size_t circuit_breaker_failure_threshold = 0;
    std::chrono::milliseconds circuit_breaker_open_interval{std::chrono::seconds(10)};
};

class tenant_policy_provider {
public:
    virtual ~tenant_policy_provider() = default;
    virtual std::optional<tenant_quota> lookup(std::string_view tenant_id) = 0;
};

struct feature_gate {
    std::string name;
    bool enabled = true;
};

struct policy_snapshot {
    std::string generation;
    std::optional<std::size_t> min_size;
    std::optional<std::size_t> max_size;
    std::optional<std::size_t> max_pending_waiters;
    std::optional<std::chrono::milliseconds> borrow_timeout;
    std::optional<routing_policy> routing;
    std::optional<latency_routing_options> latency_routing;
    std::optional<performance_options> performance;
    bool replace_tenant_quotas = false;
    std::vector<tenant_quota> tenant_quotas;
    std::vector<feature_gate> feature_gates;
};

class policy_provider {
public:
    virtual ~policy_provider() = default;
    virtual policy_snapshot snapshot() = 0;
};

struct retry_budget {
    bool enabled = false;
    std::size_t max_retries_per_window = 0;
    std::chrono::milliseconds window{std::chrono::seconds(1)};
};

struct brownout_policy {
    bool enabled = false;
    brownout_mode mode = brownout_mode::shed_low_priority;
    int shed_below_priority = 0;
};

struct failover_plan {
    bool enabled = false;
    std::string primary_group;
    std::string standby_group;
};

struct recovery_probe {
    bool enabled = false;
    std::size_t max_concurrent_probes = 1;
};

struct resilience_policy {
    retry_budget retry;
    brownout_policy brownout;
    failover_plan failover;
    recovery_probe recovery;
};

struct locality_options {
    locality_policy policy = locality_policy::disabled;
    migration_policy migration = migration_policy::allow;
    bool prefer_warm_connection = true;
    bool derive_from_shard_key = true;
    bool derive_from_tenant_id = true;
    std::chrono::milliseconds warm_score_ttl{0};
};

struct credential_snapshot {
    std::string generation;
    std::chrono::system_clock::time_point expires_at{};
    std::string secret;
};

struct security_context {
    std::string credential_generation;
    std::chrono::system_clock::time_point expires_at{};
    std::string secret;
};

class credential_provider {
public:
    virtual ~credential_provider() = default;
    virtual credential_snapshot current() = 0;
};

struct credential_rotation_options {
    std::chrono::milliseconds pre_expire_drain{std::chrono::minutes(5)};
    std::chrono::milliseconds force_retire_after{std::chrono::minutes(10)};
    bool redact_generation_in_logs = false;
    std::string redacted_generation_label = "<redacted>";
};

struct borrow_event {
    std::string endpoint_id;
    std::string tag;
};

struct overload_context {
    borrow_options borrow;
    std::uint64_t total_connections = 0;
    std::uint64_t idle_connections = 0;
    std::uint64_t active_connections = 0;
    std::uint64_t creating_connections = 0;
    std::uint64_t waiting_requests = 0;
    std::uint64_t max_connections = 0;
    std::uint64_t max_pending_waiters = 0;
    std::uint64_t active_streams = 0;
    std::uint64_t stream_capacity = 0;
    std::uint64_t available_stream_slots = 0;
    std::uint64_t max_streams_per_connection = 0;
};

struct overload_decision {
    overload_action action = overload_action::enqueue;
};

struct connection_event {
    std::uint64_t connection_id = 0;
    std::string endpoint_id;
    connection_state state = connection_state::idle;
};

struct health_event {
    std::uint64_t connection_id = 0;
    std::string endpoint_id;
    std::string reason;
};

struct leak_event {
    std::uint64_t connection_id = 0;
    std::string endpoint_id;
    std::string tenant_id;
    std::string pin_token;
    std::vector<std::string> tags;
    std::chrono::milliseconds held_for{0};
};

struct event_hooks {
    std::function<void(const borrow_event&)> on_borrow_queued;
    std::function<void(const borrow_event&)> on_borrow_acquired;
    std::function<void(const connection_event&)> on_connection_returned;
    std::function<void(const connection_event&)> on_connection_invalidated;
    std::function<void(const health_event&)> on_health_failed;
    std::function<void(const leak_event&)> on_leak_detected;
    std::function<void(const std::string&)> on_sampled_log;
};

struct pool_options {
    std::size_t min_size = 0;
    std::size_t max_size = 32;
    std::size_t initial_size = 0;
    std::size_t max_pending_waiters = 1024;
    std::size_t max_active_per_tenant = 0;

    std::chrono::milliseconds borrow_timeout{500};
    std::chrono::milliseconds shadow_borrow_timeout{1};
    wait_policy wait = wait_policy::fifo;
    overload_policy overload = overload_policy::timeout;

    std::chrono::milliseconds idle_timeout{std::chrono::minutes(5)};
    std::chrono::milliseconds max_lifetime{std::chrono::minutes(30)};
    std::size_t max_reuse_count = 10000;
    bool reset_on_return = true;
    bool validate_on_borrow = false;
    bool validate_on_return = false;

    std::chrono::milliseconds health_check_interval{std::chrono::seconds(30)};
    std::chrono::milliseconds reaper_interval{std::chrono::seconds(10)};
    std::chrono::milliseconds leak_detection_threshold{std::chrono::seconds(30)};

    std::size_t create_rate_limit_per_second = 100;
    std::size_t max_orphaned_creates = 64;
    std::chrono::milliseconds retry_initial_delay{50};
    std::chrono::milliseconds retry_max_delay{std::chrono::seconds(5)};
    bool retry_jitter = true;
    std::size_t circuit_breaker_failure_threshold = 20;
    std::chrono::milliseconds circuit_breaker_open_interval{std::chrono::seconds(10)};

    bool enable_stats = true;
    bool enable_histograms = true;
    bool enable_leak_detection = true;
    std::size_t sampled_log_every_n = 0;
    stats_mode statistics = stats_mode::full;
    std::vector<std::chrono::milliseconds> histogram_buckets{
        std::chrono::milliseconds(1),
        std::chrono::milliseconds(5),
        std::chrono::milliseconds(10),
        std::chrono::milliseconds(50),
        std::chrono::milliseconds(100),
        std::chrono::milliseconds(250),
        std::chrono::milliseconds(500),
        std::chrono::milliseconds(1000)};
    std::string metrics_label = "default";
    std::string policy_generation;
    std::vector<feature_gate> feature_gates;

    std::vector<endpoint_config> endpoints;
    topology_options topology;
    protocol_contract protocol;
    std::shared_ptr<ucp::endpoint_provider> endpoint_provider_source;
    latency_routing_options latency_routing;
    stream_pool_options streams;
    resource_pool_options resources;
    performance_options performance;
    resilience_policy resilience;
    locality_options locality;
    std::vector<tenant_quota> tenant_quotas;
    std::shared_ptr<tenant_policy_provider> tenant_policy_source;
    std::shared_ptr<policy_provider> policy_provider_source;
    std::shared_ptr<credential_provider> credential_provider_source;
    credential_rotation_options credentials;
    routing_policy routing = routing_policy::single;
    purge_policy purge = purge_policy::lazy;
    shutdown_policy shutdown = shutdown_policy::graceful;
    event_hooks hooks;
    std::function<overload_decision(const overload_context&)> custom_overload;
    std::function<void(std::function<void()>)> async_executor;
};

struct option_overlay {
    std::string name;
    std::string reason;
    std::optional<std::size_t> min_size;
    std::optional<std::size_t> max_size;
    std::optional<std::size_t> initial_size;
    std::optional<std::size_t> max_pending_waiters;
    std::optional<std::size_t> max_active_per_tenant;
    std::optional<std::size_t> create_rate_limit_per_second;
    std::optional<std::chrono::milliseconds> borrow_timeout;
    std::optional<std::chrono::milliseconds> idle_timeout;
    std::optional<std::chrono::milliseconds> max_lifetime;
    std::optional<wait_policy> wait;
    std::optional<overload_policy> overload;
    std::optional<routing_policy> routing;
    std::optional<latency_routing_options> latency_routing;
    std::optional<performance_options> performance;
    std::optional<resilience_policy> resilience;
    std::optional<locality_options> locality;
    std::optional<stream_pool_options> streams;
    std::optional<protocol_contract> protocol;
    std::optional<std::string> metrics_label;
    std::optional<std::string> policy_generation;
    bool replace_endpoints = false;
    std::vector<endpoint_config> endpoints;
    bool replace_tenant_quotas = false;
    std::vector<tenant_quota> tenant_quotas;
    bool replace_feature_gates = false;
    std::vector<feature_gate> feature_gates;
};

struct option_explanation {
    std::string field;
    std::string value;
    std::string source;
    std::string note;
};

struct option_explain_report {
    std::string template_name;
    std::string template_version;
    std::string template_kind;
    std::string overlay_name;
    std::vector<option_explanation> entries;
    std::vector<std::string> warnings;

    [[nodiscard]] std::string to_json() const;
};

struct policy_template {
    std::string name;
    std::string version = "1.0";
    std::string min_compatible_version = "0.9";
    policy_template_kind kind = policy_template_kind::custom;
    std::string description;
    pool_options defaults;
    std::vector<std::string> notes;

    [[nodiscard]] pool_options instantiate(const option_overlay& overlay = {}) const;
    [[nodiscard]] option_explain_report explain(const option_overlay& overlay = {}) const;
};

class template_registry {
public:
    void register_template(policy_template tmpl);
    [[nodiscard]] std::optional<policy_template> find(std::string_view name,
                                                       std::string_view version = {}) const;
    [[nodiscard]] pool_options instantiate(std::string_view name,
                                           const option_overlay& overlay = {},
                                           std::string_view version = {}) const;
    [[nodiscard]] option_explain_report explain(std::string_view name,
                                                const option_overlay& overlay = {},
                                                std::string_view version = {}) const;
    [[nodiscard]] const std::vector<policy_template>& templates() const noexcept;

private:
    std::vector<policy_template> templates_;
};

[[nodiscard]] policy_template make_policy_template(policy_template_kind kind);
[[nodiscard]] template_registry make_default_template_registry();
[[nodiscard]] pool_options apply_overlay(pool_options base, const option_overlay& overlay);
void validate_options(const pool_options& options, bool allow_empty_endpoints = true);
[[nodiscard]] option_explain_report explain_options(const policy_template& tmpl,
                                                    const option_overlay& overlay = {});

struct pool_resize_options {
    std::size_t min_size = 0;
    std::size_t max_size = 32;
};

} // namespace ucp
