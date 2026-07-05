#pragma once

#include <cstdint>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

namespace ucp {

struct endpoint_stats {
    std::string id;
    std::string group;
    std::string region;
    std::string role;
    std::string resource_class;
    std::vector<std::string> capability_tags;
    std::vector<std::string> fallback_chain;
    bool primary_compatible = true;
    bool shadow_compatible = true;
    std::string device_id;
    int numa_node = -1;
    bool device_online = true;
    bool exclusive = false;
    std::uint64_t total_connections = 0;
    std::uint64_t active_connections = 0;
    std::uint64_t active_streams = 0;
    std::uint64_t idle_connections = 0;
    std::uint64_t creating_connections = 0;
    std::uint64_t checking_connections = 0;
    std::uint64_t create_failure_total = 0;
    std::uint64_t health_failure_total = 0;
    bool circuit_open = false;
    bool available = true;
    bool draining = false;
    double ewma_latency_ms = 0.0;
    double error_rate = 0.0;
    double latency_score = 0.0;
    std::uint64_t circuit_open_remaining_ms = 0;
    std::uint64_t recovery_probe_inflight = 0;
    bool recovery_probe_pending = false;
    std::uint64_t warm_connections = 0;
    double warm_score = 0.0;
};

struct tenant_stats {
    std::string tenant_id;
    std::uint64_t active_connections = 0;
    std::uint64_t max_active = 0;
    std::uint64_t burst_active = 0;
    std::uint64_t rejected_total = 0;
    std::uint64_t success_total = 0;
    std::uint64_t failure_total = 0;
    bool circuit_open = false;
    std::uint64_t circuit_open_remaining_ms = 0;
};

struct feature_gate_stats {
    std::string name;
    bool enabled = true;
};

struct histogram_bucket {
    std::uint64_t upper_bound_ns = 0;
    std::uint64_t count = 0;
};

struct duration_histogram {
    std::uint64_t count = 0;
    std::uint64_t sum_ns = 0;
    std::vector<histogram_bucket> buckets;
};

struct pool_stats {
    std::uint64_t total_connections = 0;
    std::uint64_t idle_connections = 0;
    std::uint64_t active_connections = 0;
    std::uint64_t active_streams = 0;
    std::uint64_t creating_connections = 0;
    std::uint64_t checking_connections = 0;
    std::uint64_t waiting_requests = 0;
    std::uint64_t borrowed_total = 0;
    std::uint64_t borrowed_stream_total = 0;
    std::uint64_t returned_total = 0;
    std::uint64_t returned_stream_total = 0;
    std::uint64_t invalidated_total = 0;
    std::uint64_t protocol_reset_total = 0;
    std::uint64_t protocol_close_total = 0;
    std::uint64_t protocol_quarantine_total = 0;
    std::uint64_t credential_rotation_total = 0;
    std::uint64_t credential_drained_total = 0;
    std::uint64_t credential_force_invalidated_total = 0;
    std::uint64_t borrow_timeout_total = 0;
    std::uint64_t borrow_cancelled_total = 0;
    std::uint64_t tenant_quota_reject_total = 0;
    std::uint64_t create_failure_total = 0;
    std::uint64_t reset_failure_total = 0;
    std::uint64_t health_failure_total = 0;
    std::uint64_t reconnect_total = 0;
    std::uint64_t retry_budget_exhausted_total = 0;
    std::uint64_t brownout_rejected_total = 0;
    std::uint64_t failover_activated_total = 0;
    std::uint64_t recovery_probe_total = 0;
    std::uint64_t recovery_probe_success_total = 0;
    std::uint64_t recovery_probe_failure_total = 0;
    std::uint64_t resource_fallback_total = 0;
    std::uint64_t shadow_borrow_total = 0;
    std::uint64_t shadow_borrow_miss_total = 0;
    std::uint64_t idle_enqueue_failure_total = 0;
    std::uint64_t warm_reuse_total = 0;
    std::uint64_t affinity_migration_total = 0;
    std::uint64_t locality_rejected_total = 0;
    std::uint64_t leak_detected_total = 0;
    std::uint64_t retired_total = 0;
    std::uint64_t close_timeout_total = 0;
    std::uint64_t wait_time_total_ns = 0;
    std::uint64_t wait_time_max_ns = 0;
    std::uint64_t wait_time_sample_total = 0;
    duration_histogram wait_time_histogram;
    std::string metrics_label = "default";
    std::string topology_version;
    std::string current_credential_generation;
    std::string policy_generation;
    std::vector<endpoint_stats> endpoints;
    std::vector<tenant_stats> tenants;
    std::vector<feature_gate_stats> feature_gates;

    [[nodiscard]] std::uint64_t average_wait_time_ns() const noexcept {
        auto sample_count = wait_time_sample_total;
        if (sample_count == 0) {
            constexpr auto max_u64 = std::numeric_limits<std::uint64_t>::max();
            sample_count = borrowed_total > max_u64 - borrowed_stream_total
                ? max_u64
                : borrowed_total + borrowed_stream_total;
        }
        return sample_count == 0 ? 0 : wait_time_total_ns / sample_count;
    }
};

std::string dump_json(const pool_stats& stats);
std::string to_json(const pool_stats& stats);
std::string to_prometheus(const pool_stats& stats, std::string_view pool_name);

} // namespace ucp
