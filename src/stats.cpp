#include "universal_connection_pool/stats.hpp"

#include "universal_connection_pool/detail/format.hpp"

#include <iomanip>
#include <sstream>

namespace ucp {
namespace {

std::string json_escape(std::string_view value) {
    return detail::escape_json_string(value);
}

std::string prometheus_label_escape(std::string_view value) {
    std::string out;
    out.reserve(value.size());
    for (const char ch : value) {
        switch (ch) {
            case '\\':
                out += "\\\\";
                break;
            case '"':
                out += "\\\"";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            default:
                out.push_back(ch);
                break;
        }
    }
    return out;
}

void write_json_string_array(std::ostringstream& out,
                             const std::vector<std::string>& values) {
    out << "[";
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i != 0) {
            out << ",";
        }
        out << "\"" << json_escape(values[i]) << "\"";
    }
    out << "]";
}

} // namespace

std::string dump_json(const pool_stats& stats) {
    return to_json(stats);
}

std::string to_json(const pool_stats& stats) {
    std::ostringstream out;
    out << "{";
    out << "\"metrics_label\":\"" << json_escape(stats.metrics_label) << "\",";
    out << "\"total_connections\":" << stats.total_connections << ",";
    out << "\"idle_connections\":" << stats.idle_connections << ",";
    out << "\"active_connections\":" << stats.active_connections << ",";
    out << "\"active_streams\":" << stats.active_streams << ",";
    out << "\"creating_connections\":" << stats.creating_connections << ",";
    out << "\"checking_connections\":" << stats.checking_connections << ",";
    out << "\"waiting_requests\":" << stats.waiting_requests << ",";
    out << "\"borrowed_total\":" << stats.borrowed_total << ",";
    out << "\"borrowed_stream_total\":" << stats.borrowed_stream_total << ",";
    out << "\"returned_total\":" << stats.returned_total << ",";
    out << "\"returned_stream_total\":" << stats.returned_stream_total << ",";
    out << "\"invalidated_total\":" << stats.invalidated_total << ",";
    out << "\"protocol_reset_total\":" << stats.protocol_reset_total << ",";
    out << "\"protocol_close_total\":" << stats.protocol_close_total << ",";
    out << "\"protocol_quarantine_total\":" << stats.protocol_quarantine_total << ",";
    out << "\"credential_rotation_total\":" << stats.credential_rotation_total << ",";
    out << "\"credential_drained_total\":" << stats.credential_drained_total << ",";
    out << "\"credential_force_invalidated_total\":" <<
        stats.credential_force_invalidated_total << ",";
    out << "\"borrow_timeout_total\":" << stats.borrow_timeout_total << ",";
    out << "\"borrow_cancelled_total\":" << stats.borrow_cancelled_total << ",";
    out << "\"tenant_quota_reject_total\":" << stats.tenant_quota_reject_total << ",";
    out << "\"create_failure_total\":" << stats.create_failure_total << ",";
    out << "\"reset_failure_total\":" << stats.reset_failure_total << ",";
    out << "\"health_failure_total\":" << stats.health_failure_total << ",";
    out << "\"reconnect_total\":" << stats.reconnect_total << ",";
    out << "\"retry_budget_exhausted_total\":" <<
        stats.retry_budget_exhausted_total << ",";
    out << "\"brownout_rejected_total\":" << stats.brownout_rejected_total << ",";
    out << "\"failover_activated_total\":" << stats.failover_activated_total << ",";
    out << "\"recovery_probe_total\":" << stats.recovery_probe_total << ",";
    out << "\"recovery_probe_success_total\":" <<
        stats.recovery_probe_success_total << ",";
    out << "\"recovery_probe_failure_total\":" <<
        stats.recovery_probe_failure_total << ",";
    out << "\"resource_fallback_total\":" << stats.resource_fallback_total << ",";
    out << "\"shadow_borrow_total\":" << stats.shadow_borrow_total << ",";
    out << "\"shadow_borrow_miss_total\":" << stats.shadow_borrow_miss_total << ",";
    out << "\"idle_enqueue_failure_total\":" << stats.idle_enqueue_failure_total << ",";
    out << "\"warm_reuse_total\":" << stats.warm_reuse_total << ",";
    out << "\"affinity_migration_total\":" << stats.affinity_migration_total << ",";
    out << "\"locality_rejected_total\":" << stats.locality_rejected_total << ",";
    out << "\"leak_detected_total\":" << stats.leak_detected_total << ",";
    out << "\"retired_total\":" << stats.retired_total << ",";
    out << "\"close_timeout_total\":" << stats.close_timeout_total << ",";
    out << "\"average_wait_time_ns\":" << stats.average_wait_time_ns() << ",";
    out << "\"wait_time_max_ns\":" << stats.wait_time_max_ns << ",";
    out << "\"wait_time_sample_total\":" << stats.wait_time_sample_total << ",";
    out << "\"topology_version\":\"" << json_escape(stats.topology_version) << "\",";
    out << "\"current_credential_generation\":\"" <<
        json_escape(stats.current_credential_generation) << "\",";
    out << "\"policy_generation\":\"" << json_escape(stats.policy_generation) << "\",";
    out << "\"wait_time_histogram\":{";
    out << "\"count\":" << stats.wait_time_histogram.count << ",";
    out << "\"sum_ns\":" << stats.wait_time_histogram.sum_ns << ",";
    out << "\"buckets\":[";
    for (std::size_t i = 0; i < stats.wait_time_histogram.buckets.size(); ++i) {
        const auto& bucket = stats.wait_time_histogram.buckets[i];
        if (i != 0) {
            out << ",";
        }
        out << "{";
        out << "\"le_ns\":" << bucket.upper_bound_ns << ",";
        out << "\"count\":" << bucket.count;
        out << "}";
    }
    out << "]},";
    out << "\"endpoints\":[";
    for (std::size_t i = 0; i < stats.endpoints.size(); ++i) {
        const auto& endpoint = stats.endpoints[i];
        if (i != 0) {
            out << ",";
        }
        out << "{";
        out << "\"id\":\"" << json_escape(endpoint.id) << "\",";
        out << "\"group\":\"" << json_escape(endpoint.group) << "\",";
        out << "\"region\":\"" << json_escape(endpoint.region) << "\",";
        out << "\"role\":\"" << json_escape(endpoint.role) << "\",";
        out << "\"resource_class\":\"" << json_escape(endpoint.resource_class) << "\",";
        out << "\"capability_tags\":";
        write_json_string_array(out, endpoint.capability_tags);
        out << ",";
        out << "\"fallback_chain\":";
        write_json_string_array(out, endpoint.fallback_chain);
        out << ",";
        out << "\"primary_compatible\":" <<
            (endpoint.primary_compatible ? "true" : "false") << ",";
        out << "\"shadow_compatible\":" <<
            (endpoint.shadow_compatible ? "true" : "false") << ",";
        out << "\"device_id\":\"" << json_escape(endpoint.device_id) << "\",";
        out << "\"numa_node\":" << endpoint.numa_node << ",";
        out << "\"device_online\":" << (endpoint.device_online ? "true" : "false") << ",";
        out << "\"exclusive\":" << (endpoint.exclusive ? "true" : "false") << ",";
        out << "\"total_connections\":" << endpoint.total_connections << ",";
        out << "\"idle_connections\":" << endpoint.idle_connections << ",";
        out << "\"active_connections\":" << endpoint.active_connections << ",";
        out << "\"active_streams\":" << endpoint.active_streams << ",";
        out << "\"creating_connections\":" << endpoint.creating_connections << ",";
        out << "\"checking_connections\":" << endpoint.checking_connections << ",";
        out << "\"create_failure_total\":" << endpoint.create_failure_total << ",";
        out << "\"health_failure_total\":" << endpoint.health_failure_total << ",";
        out << "\"circuit_open\":" << (endpoint.circuit_open ? "true" : "false") << ",";
        out << "\"available\":" << (endpoint.available ? "true" : "false") << ",";
        out << "\"draining\":" << (endpoint.draining ? "true" : "false") << ",";
        out << "\"ewma_latency_ms\":" << std::fixed << std::setprecision(3)
            << endpoint.ewma_latency_ms << ",";
        out << "\"error_rate\":" << std::fixed << std::setprecision(6)
            << endpoint.error_rate << ",";
        out << "\"latency_score\":" << std::fixed << std::setprecision(3)
            << endpoint.latency_score << ",";
        out << "\"circuit_open_remaining_ms\":" << endpoint.circuit_open_remaining_ms << ",";
        out << "\"recovery_probe_inflight\":" << endpoint.recovery_probe_inflight << ",";
        out << "\"recovery_probe_pending\":" <<
            (endpoint.recovery_probe_pending ? "true" : "false") << ",";
        out << "\"warm_connections\":" << endpoint.warm_connections << ",";
        out << "\"warm_score\":" << std::fixed << std::setprecision(3)
            << endpoint.warm_score;
        out << "}";
    }
    out << "],";
    out << "\"feature_gates\":[";
    for (std::size_t i = 0; i < stats.feature_gates.size(); ++i) {
        const auto& gate = stats.feature_gates[i];
        if (i != 0) {
            out << ",";
        }
        out << "{";
        out << "\"name\":\"" << json_escape(gate.name) << "\",";
        out << "\"enabled\":" << (gate.enabled ? "true" : "false");
        out << "}";
    }
    out << "],";
    out << "\"tenants\":[";
    for (std::size_t i = 0; i < stats.tenants.size(); ++i) {
        const auto& tenant = stats.tenants[i];
        if (i != 0) {
            out << ",";
        }
        out << "{";
        out << "\"tenant_id\":\"" << json_escape(tenant.tenant_id) << "\",";
        out << "\"active_connections\":" << tenant.active_connections << ",";
        out << "\"max_active\":" << tenant.max_active << ",";
        out << "\"burst_active\":" << tenant.burst_active << ",";
        out << "\"rejected_total\":" << tenant.rejected_total << ",";
        out << "\"success_total\":" << tenant.success_total << ",";
        out << "\"failure_total\":" << tenant.failure_total << ",";
        out << "\"circuit_open\":" << (tenant.circuit_open ? "true" : "false") << ",";
        out << "\"circuit_open_remaining_ms\":" << tenant.circuit_open_remaining_ms;
        out << "}";
    }
    out << "]";
    out << "}";
    return out.str();
}

std::string to_prometheus(const pool_stats& stats, std::string_view pool_name) {
    std::ostringstream out;
    const auto label_escape = [](std::string_view value) {
        return prometheus_label_escape(value);
    };
    const auto label = std::string(pool_name);
    out << "ucp_connections{pool=\"" << label_escape(label) << "\",state=\"idle\"} "
        << stats.idle_connections << "\n";
    out << "ucp_connections{pool=\"" << label_escape(label) << "\",state=\"active\"} "
        << stats.active_connections << "\n";
    out << "ucp_active_streams{pool=\"" << label_escape(label) << "\"} "
        << stats.active_streams << "\n";
    out << "ucp_connections{pool=\"" << label_escape(label) << "\",state=\"creating\"} "
        << stats.creating_connections << "\n";
    out << "ucp_waiting_requests{pool=\"" << label_escape(label) << "\"} "
        << stats.waiting_requests << "\n";
    out << "ucp_borrowed_total{pool=\"" << label_escape(label) << "\"} "
        << stats.borrowed_total << "\n";
    out << "ucp_borrowed_stream_total{pool=\"" << label_escape(label) << "\"} "
        << stats.borrowed_stream_total << "\n";
    out << "ucp_returned_total{pool=\"" << label_escape(label) << "\"} "
        << stats.returned_total << "\n";
    out << "ucp_returned_stream_total{pool=\"" << label_escape(label) << "\"} "
        << stats.returned_stream_total << "\n";
    out << "ucp_invalidated_total{pool=\"" << label_escape(label) << "\"} "
        << stats.invalidated_total << "\n";
    out << "ucp_protocol_reset_total{pool=\"" << label_escape(label) << "\"} "
        << stats.protocol_reset_total << "\n";
    out << "ucp_protocol_close_total{pool=\"" << label_escape(label) << "\"} "
        << stats.protocol_close_total << "\n";
    out << "ucp_protocol_quarantine_total{pool=\"" << label_escape(label) << "\"} "
        << stats.protocol_quarantine_total << "\n";
    out << "ucp_credential_rotation_total{pool=\"" << label_escape(label) << "\"} "
        << stats.credential_rotation_total << "\n";
    out << "ucp_credential_drained_total{pool=\"" << label_escape(label) << "\"} "
        << stats.credential_drained_total << "\n";
    out << "ucp_credential_force_invalidated_total{pool=\"" << label_escape(label) << "\"} "
        << stats.credential_force_invalidated_total << "\n";
    out << "ucp_credential_current_generation{pool=\"" << label_escape(label)
        << "\",generation=\"" << label_escape(stats.current_credential_generation) << "\"} 1\n";
    out << "ucp_policy_generation{pool=\"" << label_escape(label)
        << "\",generation=\"" << label_escape(stats.policy_generation) << "\"} 1\n";
    for (const auto& gate : stats.feature_gates) {
        out << "ucp_feature_gate_enabled{pool=\"" << label_escape(label)
            << "\",feature=\"" << label_escape(gate.name) << "\"} "
            << (gate.enabled ? 1 : 0) << "\n";
    }
    out << "ucp_borrow_timeout_total{pool=\"" << label_escape(label) << "\"} "
        << stats.borrow_timeout_total << "\n";
    out << "ucp_borrow_cancelled_total{pool=\"" << label_escape(label) << "\"} "
        << stats.borrow_cancelled_total << "\n";
    out << "ucp_tenant_quota_reject_total{pool=\"" << label_escape(label) << "\"} "
        << stats.tenant_quota_reject_total << "\n";
    out << "ucp_create_failure_total{pool=\"" << label_escape(label) << "\"} "
        << stats.create_failure_total << "\n";
    out << "ucp_reset_failure_total{pool=\"" << label_escape(label) << "\"} "
        << stats.reset_failure_total << "\n";
    out << "ucp_health_failure_total{pool=\"" << label_escape(label) << "\"} "
        << stats.health_failure_total << "\n";
    out << "ucp_resilience_rejected_total{pool=\"" << label_escape(label)
        << "\",reason=\"retry_budget_exhausted\"} "
        << stats.retry_budget_exhausted_total << "\n";
    out << "ucp_resilience_rejected_total{pool=\"" << label_escape(label)
        << "\",reason=\"brownout\"} "
        << stats.brownout_rejected_total << "\n";
    out << "ucp_failover_activated_total{pool=\"" << label_escape(label) << "\"} "
        << stats.failover_activated_total << "\n";
    out << "ucp_recovery_probe_total{pool=\"" << label_escape(label)
        << "\",result=\"started\"} "
        << stats.recovery_probe_total << "\n";
    out << "ucp_recovery_probe_total{pool=\"" << label_escape(label)
        << "\",result=\"success\"} "
        << stats.recovery_probe_success_total << "\n";
    out << "ucp_recovery_probe_total{pool=\"" << label_escape(label)
        << "\",result=\"failure\"} "
        << stats.recovery_probe_failure_total << "\n";
    out << "ucp_resource_fallback_total{pool=\"" << label_escape(label) << "\"} "
        << stats.resource_fallback_total << "\n";
    out << "ucp_shadow_borrow_total{pool=\"" << label_escape(label)
        << "\",result=\"success\"} " << stats.shadow_borrow_total << "\n";
    out << "ucp_shadow_borrow_total{pool=\"" << label_escape(label)
        << "\",result=\"miss\"} " << stats.shadow_borrow_miss_total << "\n";
    out << "ucp_idle_enqueue_failure_total{pool=\"" << label_escape(label) << "\"} "
        << stats.idle_enqueue_failure_total << "\n";
    out << "ucp_heterogeneous_resource_fallback_total{pool=\"" << label_escape(label) << "\"} "
        << stats.resource_fallback_total << "\n";
    out << "ucp_heterogeneous_shadow_borrow_total{pool=\"" << label_escape(label)
        << "\",result=\"success\"} " << stats.shadow_borrow_total << "\n";
    out << "ucp_heterogeneous_shadow_borrow_total{pool=\"" << label_escape(label)
        << "\",result=\"miss\"} " << stats.shadow_borrow_miss_total << "\n";
    out << "ucp_locality_warm_reuse_total{pool=\"" << label_escape(label) << "\"} "
        << stats.warm_reuse_total << "\n";
    out << "ucp_locality_affinity_migration_total{pool=\"" << label_escape(label) << "\"} "
        << stats.affinity_migration_total << "\n";
    out << "ucp_locality_rejected_total{pool=\"" << label_escape(label) << "\"} "
        << stats.locality_rejected_total << "\n";
    out << "ucp_leak_detected_total{pool=\"" << label_escape(label) << "\"} "
        << stats.leak_detected_total << "\n";
    out << "ucp_retired_total{pool=\"" << label_escape(label) << "\"} "
        << stats.retired_total << "\n";
    out << "ucp_close_timeout_total{pool=\"" << label_escape(label) << "\"} "
        << stats.close_timeout_total << "\n";
    out << "ucp_average_wait_time_ns{pool=\"" << label_escape(label) << "\"} "
        << stats.average_wait_time_ns() << "\n";
    out << "ucp_wait_time_sample_total{pool=\"" << label_escape(label) << "\"} "
        << stats.wait_time_sample_total << "\n";
    if (!stats.wait_time_histogram.buckets.empty()) {
        for (const auto& bucket : stats.wait_time_histogram.buckets) {
            out << "ucp_wait_time_seconds_bucket{pool=\"" << label_escape(label)
                << "\",le=\""
                << std::fixed << std::setprecision(9)
                << static_cast<double>(bucket.upper_bound_ns) / 1000000000.0
                << "\"} " << bucket.count << "\n";
        }
        out << "ucp_wait_time_seconds_bucket{pool=\"" << label_escape(label)
            << "\",le=\"+Inf\"} " << stats.wait_time_histogram.count << "\n";
        out << "ucp_wait_time_seconds_sum{pool=\"" << label_escape(label) << "\"} "
            << std::fixed << std::setprecision(9)
            << static_cast<double>(stats.wait_time_histogram.sum_ns) / 1000000000.0 << "\n";
        out << "ucp_wait_time_seconds_count{pool=\"" << label_escape(label) << "\"} "
            << stats.wait_time_histogram.count << "\n";
    }
    for (const auto& endpoint : stats.endpoints) {
        const auto endpoint_id = label_escape(endpoint.id);
        out << "ucp_endpoint_connections{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\",state=\"idle\"} "
            << endpoint.idle_connections << "\n";
        out << "ucp_endpoint_connections{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\",state=\"active\"} "
            << endpoint.active_connections << "\n";
        out << "ucp_endpoint_active_streams{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << endpoint.active_streams << "\n";
        out << "ucp_endpoint_connections{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\",state=\"creating\"} "
            << endpoint.creating_connections << "\n";
        out << "ucp_endpoint_connections{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\",state=\"checking\"} "
            << endpoint.checking_connections << "\n";
        out << "ucp_endpoint_create_failure_total{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << endpoint.create_failure_total << "\n";
        out << "ucp_endpoint_health_failure_total{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << endpoint.health_failure_total << "\n";
        out << "ucp_endpoint_circuit_open{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id
            << "\",group=\"" << label_escape(endpoint.group)
            << "\",region=\"" << label_escape(endpoint.region)
            << "\",role=\"" << label_escape(endpoint.role)
            << "\"} " << (endpoint.circuit_open ? 1 : 0) << "\n";
        out << "ucp_endpoint_resource_compatible{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id
            << "\",resource_class=\"" << label_escape(endpoint.resource_class)
            << "\",mode=\"primary\"} " << (endpoint.primary_compatible ? 1 : 0) << "\n";
        out << "ucp_endpoint_resource_compatible{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id
            << "\",resource_class=\"" << label_escape(endpoint.resource_class)
            << "\",mode=\"shadow\"} " << (endpoint.shadow_compatible ? 1 : 0) << "\n";
        out << "ucp_endpoint_circuit_open_remaining_ms{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << endpoint.circuit_open_remaining_ms << "\n";
        out << "ucp_endpoint_available{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << (endpoint.available ? 1 : 0) << "\n";
        out << "ucp_endpoint_draining{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << (endpoint.draining ? 1 : 0) << "\n";
        out << "ucp_endpoint_device_online{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id
            << "\",device=\"" << label_escape(endpoint.device_id) << "\"} "
            << (endpoint.device_online ? 1 : 0) << "\n";
        out << "ucp_endpoint_exclusive{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << (endpoint.exclusive ? 1 : 0) << "\n";
        out << "ucp_endpoint_numa_node{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << endpoint.numa_node << "\n";
        out << "ucp_endpoint_ewma_latency_ms{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << std::fixed << std::setprecision(3) << endpoint.ewma_latency_ms << "\n";
        out << "ucp_endpoint_error_rate{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << std::fixed << std::setprecision(6) << endpoint.error_rate << "\n";
        out << "ucp_endpoint_latency_score{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << std::fixed << std::setprecision(3) << endpoint.latency_score << "\n";
        out << "ucp_endpoint_recovery_probe_inflight{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << endpoint.recovery_probe_inflight << "\n";
        out << "ucp_endpoint_recovery_probe_pending{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << (endpoint.recovery_probe_pending ? 1 : 0) << "\n";
        out << "ucp_endpoint_warm_connections{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << endpoint.warm_connections << "\n";
        out << "ucp_endpoint_warm_score{pool=\"" << label_escape(label)
            << "\",endpoint=\"" << endpoint_id << "\"} "
            << std::fixed << std::setprecision(3) << endpoint.warm_score << "\n";
    }
    for (const auto& tenant : stats.tenants) {
        const auto tenant_id = label_escape(tenant.tenant_id);
        out << "ucp_tenant_active_connections{pool=\"" << label_escape(label)
            << "\",tenant=\"" << tenant_id << "\"} "
            << tenant.active_connections << "\n";
        out << "ucp_tenant_max_active{pool=\"" << label_escape(label)
            << "\",tenant=\"" << tenant_id << "\"} "
            << tenant.max_active << "\n";
        out << "ucp_tenant_burst_active{pool=\"" << label_escape(label)
            << "\",tenant=\"" << tenant_id << "\"} "
            << tenant.burst_active << "\n";
        out << "ucp_tenant_rejected_total{pool=\"" << label_escape(label)
            << "\",tenant=\"" << tenant_id << "\"} "
            << tenant.rejected_total << "\n";
        out << "ucp_tenant_success_total{pool=\"" << label_escape(label)
            << "\",tenant=\"" << tenant_id << "\"} "
            << tenant.success_total << "\n";
        out << "ucp_tenant_failure_total{pool=\"" << label_escape(label)
            << "\",tenant=\"" << tenant_id << "\"} "
            << tenant.failure_total << "\n";
        out << "ucp_tenant_circuit_open{pool=\"" << label_escape(label)
            << "\",tenant=\"" << tenant_id << "\"} "
            << (tenant.circuit_open ? 1 : 0) << "\n";
        out << "ucp_tenant_circuit_open_remaining_ms{pool=\"" << label_escape(label)
            << "\",tenant=\"" << tenant_id << "\"} "
            << tenant.circuit_open_remaining_ms << "\n";
    }
    return out.str();
}

} // namespace ucp
