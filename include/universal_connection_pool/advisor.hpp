#pragma once

#include "universal_connection_pool/options.hpp"
#include "universal_connection_pool/stats.hpp"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace ucp {

enum class capacity_recommendation_action {
    keep,
    increase_min_size,
    increase_max_size,
    decrease_max_size,
    rebalance_endpoints,
    tune_statistics
};

struct cost_model {
    std::size_t external_connection_limit = 0;
    double connection_hourly_cost = 0.0;
    double idle_connection_hourly_cost = 0.0;
    double wait_ms_penalty_cost = 0.0;
    double create_failure_penalty_cost = 0.0;
    double full_stats_cpu_overhead_ratio = 0.03;
    double low_latency_profile_gain_ratio = 0.02;
};

struct capacity_advisor_options {
    std::chrono::milliseconds target_wait_time{50};
    double saturation_utilization_threshold = 0.85;
    double wait_pressure_threshold = 0.05;
    double timeout_rate_threshold = 0.01;
    double create_failure_rate_threshold = 0.02;
    double create_failure_rate_ewma_alpha = 0.35;
    double endpoint_skew_ratio_threshold = 2.0;
    double scale_up_ratio = 0.25;
    double scale_down_utilization_threshold = 0.30;
    std::size_t min_scale_step = 1;
    bool include_statistics_overhead_hint = true;
};

struct saturation_snapshot {
    std::size_t configured_min_size = 0;
    std::size_t configured_max_size = 0;
    std::uint64_t observed_total_connections = 0;
    std::uint64_t observed_active_connections = 0;
    std::uint64_t observed_idle_connections = 0;
    std::uint64_t waiting_requests = 0;
    std::uint64_t borrowed_total = 0;
    std::uint64_t borrow_timeout_total = 0;
    std::uint64_t create_failure_total = 0;
    double active_utilization = 0.0;
    double idle_ratio = 0.0;
    double wait_pressure = 0.0;
    double borrow_success_rate = 1.0;
    double timeout_rate = 0.0;
    double create_failure_rate = 0.0;
    double lifetime_create_failure_rate = 0.0;
    double recent_create_failure_rate = 0.0;
    std::uint64_t recent_create_attempts = 0;
    double average_wait_ms = 0.0;
    double max_wait_ms = 0.0;
    double endpoint_skew_ratio = 1.0;
    std::string busiest_endpoint_id;
    bool saturated = false;
    bool cold_start_risk = false;
    bool external_limit_exceeded = false;
    bool endpoint_skewed = false;
    bool statistics_overhead_visible = false;

    [[nodiscard]] std::string to_json() const;
};

struct capacity_recommendation {
    capacity_recommendation_action action = capacity_recommendation_action::keep;
    std::size_t recommended_min_size = 0;
    std::size_t recommended_max_size = 0;
    double confidence = 0.0;
    double estimated_hourly_cost_delta = 0.0;
    std::string reason;
    std::string risk;
};

struct what_if_report {
    saturation_snapshot snapshot;
    std::size_t current_min_size = 0;
    std::size_t current_max_size = 0;
    std::size_t target_min_size = 0;
    std::size_t target_max_size = 0;
    double current_hourly_cost = 0.0;
    double projected_hourly_cost = 0.0;
    double hourly_cost_delta = 0.0;
    double projected_active_utilization = 0.0;
    double projected_average_wait_ms = 0.0;
    double estimated_statistics_savings_ratio = 0.0;
    std::string summary;
    std::vector<std::string> reasons;
    std::vector<std::string> risks;
    std::vector<capacity_recommendation> recommendations;

    [[nodiscard]] std::string to_json() const;
};

class capacity_advisor {
public:
    explicit capacity_advisor(capacity_advisor_options options = {},
                              cost_model costs = {});
    capacity_advisor(const capacity_advisor& other);
    capacity_advisor& operator=(const capacity_advisor& other);
    capacity_advisor(capacity_advisor&& other) noexcept;
    capacity_advisor& operator=(capacity_advisor&& other) noexcept;

    [[nodiscard]] saturation_snapshot snapshot(const pool_stats& stats,
                                                const pool_options& options) const;

    [[nodiscard]] what_if_report recommend_pool_size(const pool_stats& stats,
                                                     const pool_options& options) const;

    [[nodiscard]] what_if_report what_if(const pool_stats& stats,
                                         const pool_options& options,
                                         std::size_t target_min_size,
                                         std::size_t target_max_size) const;

    [[nodiscard]] const capacity_advisor_options& options() const noexcept;
    [[nodiscard]] const cost_model& costs() const noexcept;
    void reset_history() const noexcept;

private:
    struct create_failure_observation {
        double rate = 0.0;
        double recent_rate = 0.0;
        std::uint64_t recent_attempts = 0;
    };

    create_failure_observation observe_create_failure_rate(
        std::uint64_t successes,
        std::uint64_t failures,
        double lifetime_rate) const noexcept;

    capacity_advisor_options options_;
    cost_model costs_;
    mutable std::mutex history_mutex_;
    mutable bool has_create_failure_history_ = false;
    mutable std::uint64_t last_create_success_total_ = 0;
    mutable std::uint64_t last_create_failure_total_ = 0;
    mutable std::uint64_t last_recent_create_attempts_ = 0;
    mutable double last_recent_create_failure_rate_ = 0.0;
    mutable double create_failure_rate_ewma_ = 0.0;
};

[[nodiscard]] saturation_snapshot make_saturation_snapshot(
    const pool_stats& stats,
    const pool_options& options,
    const cost_model& costs = {},
    const capacity_advisor_options& advisor_options = {});

[[nodiscard]] what_if_report recommend_pool_size(
    const pool_stats& stats,
    const pool_options& options,
    const cost_model& costs = {},
    const capacity_advisor_options& advisor_options = {});

[[nodiscard]] what_if_report make_what_if_report(
    const pool_stats& stats,
    const pool_options& options,
    std::size_t target_min_size,
    std::size_t target_max_size,
    const cost_model& costs = {},
    const capacity_advisor_options& advisor_options = {});

[[nodiscard]] std::string capacity_recommendation_action_name(
    capacity_recommendation_action action);

} // namespace ucp
