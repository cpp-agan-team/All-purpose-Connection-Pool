#include "universal_connection_pool/advisor.hpp"

#include "universal_connection_pool/detail/format.hpp"
#include "universal_connection_pool/errors.hpp"

#include <algorithm>
#include <cmath>
#include <iomanip>
#include <limits>
#include <sstream>
#include <type_traits>
#include <utility>

namespace ucp {
namespace {

std::string json_escape(std::string_view value) {
    return detail::escape_json_string(value);
}

std::string bool_json(bool value) {
    return value ? "true" : "false";
}

std::string fixed_double(double value, int precision = 3) {
    if (!std::isfinite(value)) {
        return "null";
    }
    std::ostringstream out;
    out << std::fixed << std::setprecision(precision) << value;
    return out.str();
}

double safe_ratio(double numerator, double denominator, double fallback = 0.0) {
    return denominator <= 0.0 ? fallback : numerator / denominator;
}

void require_finite(std::string_view name, double value) {
    if (!std::isfinite(value)) {
        throw invalid_pool_options(std::string(name) + " must be finite");
    }
}

void require_nonnegative(std::string_view name, double value) {
    require_finite(name, value);
    if (value < 0.0) {
        throw invalid_pool_options(std::string(name) + " must not be negative");
    }
}

void require_probability(std::string_view name, double value) {
    require_finite(name, value);
    if (value < 0.0 || value > 1.0) {
        throw invalid_pool_options(std::string(name) + " must be between 0 and 1");
    }
}

std::size_t ceil_saturated_to_size(long double value) noexcept {
    if (!(value > 0.0L)) {
        return 0;
    }
    if (!std::isfinite(value) ||
        value >= static_cast<long double>(std::numeric_limits<std::size_t>::max())) {
        return std::numeric_limits<std::size_t>::max();
    }
    return static_cast<std::size_t>(std::ceil(value));
}

capacity_advisor_options validate_advisor_options(capacity_advisor_options options) {
    if (options.target_wait_time.count() < 0) {
        throw invalid_pool_options("capacity_advisor.target_wait_time must not be negative");
    }
    require_probability("capacity_advisor.saturation_utilization_threshold",
                        options.saturation_utilization_threshold);
    require_probability("capacity_advisor.wait_pressure_threshold",
                        options.wait_pressure_threshold);
    require_probability("capacity_advisor.timeout_rate_threshold",
                        options.timeout_rate_threshold);
    require_probability("capacity_advisor.create_failure_rate_threshold",
                        options.create_failure_rate_threshold);
    require_probability("capacity_advisor.create_failure_rate_ewma_alpha",
                        options.create_failure_rate_ewma_alpha);
    require_finite("capacity_advisor.endpoint_skew_ratio_threshold",
                   options.endpoint_skew_ratio_threshold);
    if (options.endpoint_skew_ratio_threshold < 1.0) {
        throw invalid_pool_options(
            "capacity_advisor.endpoint_skew_ratio_threshold must be at least 1");
    }
    require_nonnegative("capacity_advisor.scale_up_ratio", options.scale_up_ratio);
    require_probability("capacity_advisor.scale_down_utilization_threshold",
                        options.scale_down_utilization_threshold);
    if (options.min_scale_step == 0) {
        throw invalid_pool_options("capacity_advisor.min_scale_step must be greater than 0");
    }
    return options;
}

cost_model validate_cost_model(cost_model costs) {
    require_nonnegative("cost_model.connection_hourly_cost", costs.connection_hourly_cost);
    require_nonnegative("cost_model.idle_connection_hourly_cost",
                        costs.idle_connection_hourly_cost);
    require_nonnegative("cost_model.wait_ms_penalty_cost", costs.wait_ms_penalty_cost);
    require_nonnegative("cost_model.create_failure_penalty_cost",
                        costs.create_failure_penalty_cost);
    require_probability("cost_model.full_stats_cpu_overhead_ratio",
                        costs.full_stats_cpu_overhead_ratio);
    require_probability("cost_model.low_latency_profile_gain_ratio",
                        costs.low_latency_profile_gain_ratio);
    return costs;
}

template <class Unsigned>
Unsigned saturating_add(Unsigned lhs, Unsigned rhs) noexcept {
    static_assert(std::is_unsigned_v<Unsigned>);
    if (lhs > std::numeric_limits<Unsigned>::max() - rhs) {
        return std::numeric_limits<Unsigned>::max();
    }
    return lhs + rhs;
}

std::uint64_t successful_borrow_count(const pool_stats& stats) noexcept {
    return saturating_add(stats.borrowed_total, stats.borrowed_stream_total);
}

std::size_t clamp_to_size(std::uint64_t value) noexcept {
    if constexpr (sizeof(std::size_t) < sizeof(std::uint64_t)) {
        if (value > static_cast<std::uint64_t>(std::numeric_limits<std::size_t>::max())) {
            return std::numeric_limits<std::size_t>::max();
        }
    }
    return static_cast<std::size_t>(value);
}

std::size_t configured_capacity(const pool_options& options) {
    return std::max<std::size_t>(options.max_size, 1);
}

double hourly_cost(std::size_t min_size, std::size_t max_size, const cost_model& costs) {
    const auto idle_floor = std::min(min_size, max_size);
    return static_cast<double>(max_size) * costs.connection_hourly_cost +
           static_cast<double>(idle_floor) * costs.idle_connection_hourly_cost;
}

double operational_penalty(double average_wait_ms,
                           std::uint64_t create_failure_total,
                           const cost_model& costs) {
    return std::max(0.0, average_wait_ms) * costs.wait_ms_penalty_cost +
           static_cast<double>(create_failure_total) * costs.create_failure_penalty_cost;
}

double estimated_total_cost(std::size_t min_size,
                            std::size_t max_size,
                            double average_wait_ms,
                            std::uint64_t create_failure_total,
                            const cost_model& costs) {
    return hourly_cost(min_size, max_size, costs) +
           operational_penalty(average_wait_ms, create_failure_total, costs);
}

double projected_wait_ms(double current_wait_ms,
                         std::size_t current_max,
                         std::size_t target_max,
                         const saturation_snapshot& snapshot,
                         const capacity_advisor_options& options) {
    if (target_max == 0) {
        return current_wait_ms;
    }
    double baseline = current_wait_ms;
    if (baseline <= 0.0 && (snapshot.waiting_requests > 0 || snapshot.saturated)) {
        baseline = static_cast<double>(options.target_wait_time.count());
    }
    if (current_max == 0 || target_max == current_max) {
        return baseline;
    }
    if (target_max > current_max) {
        const auto growth = safe_ratio(static_cast<double>(target_max - current_max),
                                       static_cast<double>(current_max));
        const auto improvement = std::min(0.75, growth);
        return baseline * (1.0 - improvement);
    }
    const auto shrink = safe_ratio(static_cast<double>(current_max),
                                   static_cast<double>(target_max),
                                   1.0);
    return baseline * shrink;
}

std::uint64_t projected_create_failures(std::size_t current_max,
                                        std::size_t target_max,
                                        std::uint64_t current_failures) noexcept {
    return target_max > current_max ? 0 : current_failures;
}

double estimated_cost_delta(const saturation_snapshot& snapshot,
                            const pool_stats& stats,
                            const pool_options& options,
                            std::size_t target_min,
                            std::size_t target_max,
                            const cost_model& costs,
                            const capacity_advisor_options& advisor_options) {
    const auto projected_wait =
        projected_wait_ms(snapshot.average_wait_ms,
                          options.max_size,
                          target_max,
                          snapshot,
                          advisor_options);
    const auto projected_failures =
        projected_create_failures(options.max_size, target_max, stats.create_failure_total);
    return estimated_total_cost(target_min, target_max, projected_wait, projected_failures, costs) -
           estimated_total_cost(options.min_size,
                                options.max_size,
                                snapshot.average_wait_ms,
                                stats.create_failure_total,
                                costs);
}

void write_string_array(std::ostringstream& out, const std::vector<std::string>& values) {
    out << "[";
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i != 0) {
            out << ",";
        }
        out << "\"" << json_escape(values[i]) << "\"";
    }
    out << "]";
}

void write_recommendation(std::ostringstream& out,
                          const capacity_recommendation& recommendation) {
    out << "{";
    out << "\"action\":\"" <<
        json_escape(capacity_recommendation_action_name(recommendation.action)) << "\",";
    out << "\"recommended_min_size\":" << recommendation.recommended_min_size << ",";
    out << "\"recommended_max_size\":" << recommendation.recommended_max_size << ",";
    out << "\"confidence\":" << fixed_double(recommendation.confidence) << ",";
    out << "\"estimated_hourly_cost_delta\":" <<
        fixed_double(recommendation.estimated_hourly_cost_delta) << ",";
    out << "\"reason\":\"" << json_escape(recommendation.reason) << "\",";
    out << "\"risk\":\"" << json_escape(recommendation.risk) << "\"";
    out << "}";
}

capacity_recommendation make_recommendation(capacity_recommendation_action action,
                                            std::size_t min_size,
                                            std::size_t max_size,
                                            double confidence,
                                            double cost_delta,
                                            std::string reason,
                                            std::string risk) {
    capacity_recommendation recommendation;
    recommendation.action = action;
    recommendation.recommended_min_size = min_size;
    recommendation.recommended_max_size = max_size;
    recommendation.confidence = confidence;
    recommendation.estimated_hourly_cost_delta = cost_delta;
    recommendation.reason = std::move(reason);
    recommendation.risk = std::move(risk);
    return recommendation;
}

std::size_t cap_to_external_limit(std::size_t value, const cost_model& costs) {
    if (costs.external_connection_limit == 0) {
        return value;
    }
    return std::min(value, costs.external_connection_limit);
}

} // namespace

std::string capacity_recommendation_action_name(capacity_recommendation_action action) {
    switch (action) {
        case capacity_recommendation_action::increase_min_size:
            return "increase_min_size";
        case capacity_recommendation_action::increase_max_size:
            return "increase_max_size";
        case capacity_recommendation_action::decrease_max_size:
            return "decrease_max_size";
        case capacity_recommendation_action::rebalance_endpoints:
            return "rebalance_endpoints";
        case capacity_recommendation_action::tune_statistics:
            return "tune_statistics";
        case capacity_recommendation_action::keep:
        default:
            return "keep";
    }
}

std::string saturation_snapshot::to_json() const {
    std::ostringstream out;
    out << "{";
    out << "\"configured_min_size\":" << configured_min_size << ",";
    out << "\"configured_max_size\":" << configured_max_size << ",";
    out << "\"observed_total_connections\":" << observed_total_connections << ",";
    out << "\"observed_active_connections\":" << observed_active_connections << ",";
    out << "\"observed_idle_connections\":" << observed_idle_connections << ",";
    out << "\"waiting_requests\":" << waiting_requests << ",";
    out << "\"borrowed_total\":" << borrowed_total << ",";
    out << "\"borrow_timeout_total\":" << borrow_timeout_total << ",";
    out << "\"create_failure_total\":" << create_failure_total << ",";
    out << "\"active_utilization\":" << fixed_double(active_utilization) << ",";
    out << "\"idle_ratio\":" << fixed_double(idle_ratio) << ",";
    out << "\"wait_pressure\":" << fixed_double(wait_pressure) << ",";
    out << "\"borrow_success_rate\":" << fixed_double(borrow_success_rate) << ",";
    out << "\"timeout_rate\":" << fixed_double(timeout_rate) << ",";
    out << "\"create_failure_rate\":" << fixed_double(create_failure_rate) << ",";
    out << "\"lifetime_create_failure_rate\":" <<
        fixed_double(lifetime_create_failure_rate) << ",";
    out << "\"recent_create_failure_rate\":" <<
        fixed_double(recent_create_failure_rate) << ",";
    out << "\"recent_create_attempts\":" << recent_create_attempts << ",";
    out << "\"average_wait_ms\":" << fixed_double(average_wait_ms) << ",";
    out << "\"max_wait_ms\":" << fixed_double(max_wait_ms) << ",";
    out << "\"endpoint_skew_ratio\":" << fixed_double(endpoint_skew_ratio) << ",";
    out << "\"busiest_endpoint_id\":\"" << json_escape(busiest_endpoint_id) << "\",";
    out << "\"saturated\":" << bool_json(saturated) << ",";
    out << "\"cold_start_risk\":" << bool_json(cold_start_risk) << ",";
    out << "\"external_limit_exceeded\":" << bool_json(external_limit_exceeded) << ",";
    out << "\"endpoint_skewed\":" << bool_json(endpoint_skewed) << ",";
    out << "\"statistics_overhead_visible\":" << bool_json(statistics_overhead_visible);
    out << "}";
    return out.str();
}

std::string what_if_report::to_json() const {
    std::ostringstream out;
    out << "{";
    out << "\"summary\":\"" << json_escape(summary) << "\",";
    out << "\"current_min_size\":" << current_min_size << ",";
    out << "\"current_max_size\":" << current_max_size << ",";
    out << "\"target_min_size\":" << target_min_size << ",";
    out << "\"target_max_size\":" << target_max_size << ",";
    out << "\"current_hourly_cost\":" << fixed_double(current_hourly_cost) << ",";
    out << "\"projected_hourly_cost\":" << fixed_double(projected_hourly_cost) << ",";
    out << "\"hourly_cost_delta\":" << fixed_double(hourly_cost_delta) << ",";
    out << "\"projected_active_utilization\":" <<
        fixed_double(projected_active_utilization) << ",";
    out << "\"projected_average_wait_ms\":" <<
        fixed_double(projected_average_wait_ms) << ",";
    out << "\"estimated_statistics_savings_ratio\":" <<
        fixed_double(estimated_statistics_savings_ratio) << ",";
    out << "\"snapshot\":" << snapshot.to_json() << ",";
    out << "\"reasons\":";
    write_string_array(out, reasons);
    out << ",\"risks\":";
    write_string_array(out, risks);
    out << ",\"recommendations\":[";
    for (std::size_t i = 0; i < recommendations.size(); ++i) {
        if (i != 0) {
            out << ",";
        }
        write_recommendation(out, recommendations[i]);
    }
    out << "]";
    out << "}";
    return out.str();
}

capacity_advisor::capacity_advisor(capacity_advisor_options options, cost_model costs)
    : options_(validate_advisor_options(std::move(options))),
      costs_(validate_cost_model(std::move(costs))) {}

capacity_advisor::capacity_advisor(const capacity_advisor& other) {
    std::lock_guard<std::mutex> lock(other.history_mutex_);
    options_ = other.options_;
    costs_ = other.costs_;
    has_create_failure_history_ = other.has_create_failure_history_;
    last_create_success_total_ = other.last_create_success_total_;
    last_create_failure_total_ = other.last_create_failure_total_;
    last_recent_create_attempts_ = other.last_recent_create_attempts_;
    last_recent_create_failure_rate_ = other.last_recent_create_failure_rate_;
    create_failure_rate_ewma_ = other.create_failure_rate_ewma_;
}

capacity_advisor& capacity_advisor::operator=(const capacity_advisor& other) {
    if (this == &other) {
        return *this;
    }
    std::scoped_lock lock(history_mutex_, other.history_mutex_);
    options_ = other.options_;
    costs_ = other.costs_;
    has_create_failure_history_ = other.has_create_failure_history_;
    last_create_success_total_ = other.last_create_success_total_;
    last_create_failure_total_ = other.last_create_failure_total_;
    last_recent_create_attempts_ = other.last_recent_create_attempts_;
    last_recent_create_failure_rate_ = other.last_recent_create_failure_rate_;
    create_failure_rate_ewma_ = other.create_failure_rate_ewma_;
    return *this;
}

capacity_advisor::capacity_advisor(capacity_advisor&& other) noexcept {
    std::lock_guard<std::mutex> lock(other.history_mutex_);
    options_ = std::move(other.options_);
    costs_ = std::move(other.costs_);
    has_create_failure_history_ = other.has_create_failure_history_;
    last_create_success_total_ = other.last_create_success_total_;
    last_create_failure_total_ = other.last_create_failure_total_;
    last_recent_create_attempts_ = other.last_recent_create_attempts_;
    last_recent_create_failure_rate_ = other.last_recent_create_failure_rate_;
    create_failure_rate_ewma_ = other.create_failure_rate_ewma_;
}

capacity_advisor& capacity_advisor::operator=(capacity_advisor&& other) noexcept {
    if (this == &other) {
        return *this;
    }
    std::scoped_lock lock(history_mutex_, other.history_mutex_);
    options_ = std::move(other.options_);
    costs_ = std::move(other.costs_);
    has_create_failure_history_ = other.has_create_failure_history_;
    last_create_success_total_ = other.last_create_success_total_;
    last_create_failure_total_ = other.last_create_failure_total_;
    last_recent_create_attempts_ = other.last_recent_create_attempts_;
    last_recent_create_failure_rate_ = other.last_recent_create_failure_rate_;
    create_failure_rate_ewma_ = other.create_failure_rate_ewma_;
    return *this;
}

capacity_advisor::create_failure_observation
capacity_advisor::observe_create_failure_rate(std::uint64_t successes,
                                              std::uint64_t failures,
                                              double lifetime_rate) const noexcept {
    const auto alpha = options_.create_failure_rate_ewma_alpha;
    if (alpha <= 0.0) {
        return create_failure_observation{
            lifetime_rate,
            lifetime_rate,
            saturating_add(successes, failures)};
    }
    std::lock_guard<std::mutex> lock(history_mutex_);
    if (!has_create_failure_history_) {
        has_create_failure_history_ = true;
        last_create_success_total_ = successes;
        last_create_failure_total_ = failures;
        last_recent_create_attempts_ = saturating_add(successes, failures);
        last_recent_create_failure_rate_ = lifetime_rate;
        create_failure_rate_ewma_ = lifetime_rate;
        return create_failure_observation{
            create_failure_rate_ewma_,
            last_recent_create_failure_rate_,
            last_recent_create_attempts_};
    }

    const auto success_delta = successes >= last_create_success_total_
        ? successes - last_create_success_total_
        : successes;
    const auto failure_delta = failures >= last_create_failure_total_
        ? failures - last_create_failure_total_
        : failures;
    last_create_success_total_ = successes;
    last_create_failure_total_ = failures;

    const auto attempts_delta = saturating_add(success_delta, failure_delta);
    if (attempts_delta == 0) {
        last_recent_create_attempts_ = 0;
        last_recent_create_failure_rate_ = create_failure_rate_ewma_;
        return create_failure_observation{
            create_failure_rate_ewma_,
            last_recent_create_failure_rate_,
            last_recent_create_attempts_};
    }

    const auto recent_rate = safe_ratio(static_cast<double>(failure_delta),
                                        static_cast<double>(attempts_delta));
    last_recent_create_attempts_ = attempts_delta;
    last_recent_create_failure_rate_ = recent_rate;
    create_failure_rate_ewma_ =
        alpha * recent_rate + (1.0 - alpha) * create_failure_rate_ewma_;
    return create_failure_observation{
        create_failure_rate_ewma_,
        last_recent_create_failure_rate_,
        last_recent_create_attempts_};
}

saturation_snapshot capacity_advisor::snapshot(const pool_stats& stats,
                                                const pool_options& options) const {
    saturation_snapshot snapshot;
    snapshot.configured_min_size = options.min_size;
    snapshot.configured_max_size = options.max_size;
    snapshot.observed_total_connections = stats.total_connections;
    snapshot.observed_active_connections = stats.active_connections;
    snapshot.observed_idle_connections = stats.idle_connections;
    snapshot.waiting_requests = stats.waiting_requests;
    const auto successes = successful_borrow_count(stats);
    snapshot.borrowed_total = successes;
    snapshot.borrow_timeout_total = stats.borrow_timeout_total;
    snapshot.create_failure_total = stats.create_failure_total;

    const auto capacity = configured_capacity(options);
    snapshot.active_utilization = safe_ratio(static_cast<double>(stats.active_connections),
                                             static_cast<double>(capacity));
    snapshot.idle_ratio = safe_ratio(static_cast<double>(stats.idle_connections),
                                     static_cast<double>(std::max<std::uint64_t>(
                                         stats.total_connections, 1)));
    snapshot.wait_pressure = options.max_pending_waiters == 0
        ? (stats.waiting_requests == 0 ? 0.0 : 1.0)
        : safe_ratio(static_cast<double>(stats.waiting_requests),
                     static_cast<double>(options.max_pending_waiters));
    const auto attempts = saturating_add(
        saturating_add(successes, stats.borrow_timeout_total),
        stats.borrow_cancelled_total);
    snapshot.borrow_success_rate = attempts == 0
        ? 1.0
        : safe_ratio(static_cast<double>(successes),
                     static_cast<double>(attempts));
    snapshot.timeout_rate = attempts == 0
        ? 0.0
        : safe_ratio(static_cast<double>(stats.borrow_timeout_total),
                     static_cast<double>(attempts));
    const auto create_attempts =
        saturating_add(successes, stats.create_failure_total);
    snapshot.lifetime_create_failure_rate = create_attempts == 0
        ? 0.0
        : safe_ratio(static_cast<double>(stats.create_failure_total),
                     static_cast<double>(create_attempts));
    const auto create_failure = observe_create_failure_rate(
        successes, stats.create_failure_total, snapshot.lifetime_create_failure_rate);
    snapshot.create_failure_rate = create_failure.rate;
    snapshot.recent_create_failure_rate = create_failure.recent_rate;
    snapshot.recent_create_attempts = create_failure.recent_attempts;
    snapshot.average_wait_ms =
        static_cast<double>(stats.average_wait_time_ns()) / 1000000.0;
    snapshot.max_wait_ms = static_cast<double>(stats.wait_time_max_ns) / 1000000.0;

    std::uint64_t max_endpoint_active = 0;
    std::uint64_t min_endpoint_active = 0;
    bool has_endpoint_sample = false;
    std::uint64_t total_endpoint_active = 0;
    for (const auto& endpoint : stats.endpoints) {
        total_endpoint_active = saturating_add(total_endpoint_active, endpoint.active_connections);
        if (!has_endpoint_sample ||
            endpoint.active_connections < min_endpoint_active) {
            min_endpoint_active = endpoint.active_connections;
            has_endpoint_sample = true;
        }
        if (endpoint.active_connections > max_endpoint_active) {
            max_endpoint_active = endpoint.active_connections;
            snapshot.busiest_endpoint_id = endpoint.id;
        }
    }
    if (stats.endpoints.size() > 1 && total_endpoint_active > 0) {
        const auto cold_endpoint_active = std::max<double>(
            1.0, static_cast<double>(min_endpoint_active));
        snapshot.endpoint_skew_ratio =
            safe_ratio(static_cast<double>(max_endpoint_active), cold_endpoint_active, 1.0);
    }

    snapshot.external_limit_exceeded =
        costs_.external_connection_limit > 0 &&
        options.max_size > costs_.external_connection_limit;
    snapshot.endpoint_skewed =
        snapshot.endpoint_skew_ratio >= options_.endpoint_skew_ratio_threshold &&
        stats.endpoints.size() > 1;
    snapshot.statistics_overhead_visible =
        options_.include_statistics_overhead_hint &&
        options.enable_stats &&
        options.enable_histograms &&
        options.statistics == stats_mode::full;
    snapshot.saturated =
        snapshot.active_utilization >= options_.saturation_utilization_threshold ||
        snapshot.wait_pressure >= options_.wait_pressure_threshold ||
        snapshot.timeout_rate >= options_.timeout_rate_threshold ||
        snapshot.create_failure_rate >= options_.create_failure_rate_threshold ||
        snapshot.average_wait_ms > static_cast<double>(options_.target_wait_time.count());
    snapshot.cold_start_risk =
        options.min_size < stats.active_connections &&
        (options.min_size == 0 || stats.creating_connections > 0 ||
         snapshot.average_wait_ms >
             static_cast<double>(options_.target_wait_time.count()) / 2.0);
    return snapshot;
}

what_if_report capacity_advisor::what_if(const pool_stats& stats,
                                         const pool_options& options,
                                         std::size_t target_min_size,
                                         std::size_t target_max_size) const {
    auto snap = snapshot(stats, options);
    what_if_report report;
    report.snapshot = snap;
    report.current_min_size = options.min_size;
    report.current_max_size = options.max_size;
    report.target_min_size = target_min_size;
    report.target_max_size = target_max_size;
    report.projected_active_utilization =
        safe_ratio(static_cast<double>(stats.active_connections),
                   static_cast<double>(target_max_size),
                   1.0);
    report.projected_average_wait_ms =
        projected_wait_ms(snap.average_wait_ms, options.max_size, target_max_size, snap, options_);
    const auto projected_failures =
        projected_create_failures(options.max_size, target_max_size, stats.create_failure_total);
    report.current_hourly_cost = estimated_total_cost(options.min_size,
                                                      options.max_size,
                                                      snap.average_wait_ms,
                                                      stats.create_failure_total,
                                                      costs_);
    report.projected_hourly_cost = estimated_total_cost(target_min_size,
                                                        target_max_size,
                                                        report.projected_average_wait_ms,
                                                        projected_failures,
                                                        costs_);
    report.hourly_cost_delta = report.projected_hourly_cost - report.current_hourly_cost;
    report.estimated_statistics_savings_ratio =
        snap.statistics_overhead_visible ? costs_.low_latency_profile_gain_ratio : 0.0;
    report.summary = "capacity what-if report";

    if (target_max_size == 0) {
        report.risks.push_back("target_max_size is zero and cannot serve traffic");
    }
    if (target_min_size > target_max_size) {
        report.risks.push_back("target_min_size exceeds target_max_size");
    }
    if (target_max_size < stats.active_connections) {
        report.risks.push_back("target_max_size is below current active connections");
    }
    if (costs_.external_connection_limit > 0 &&
        target_max_size > costs_.external_connection_limit) {
        report.risks.push_back("target_max_size exceeds external connection limit");
    }
    if (target_max_size > options.max_size) {
        report.reasons.push_back("target capacity adds headroom for saturation or bursts");
    } else if (target_max_size < options.max_size) {
        report.reasons.push_back("target capacity reduces cost or respects external limits");
    } else {
        report.reasons.push_back("target capacity keeps current max_size");
    }
    if (target_min_size > options.min_size) {
        report.reasons.push_back("target min_size can reduce cold-start connection creation");
    }
    if (report.hourly_cost_delta > 0.0) {
        report.risks.push_back("higher target capacity increases estimated hourly cost");
    }
    return report;
}

what_if_report capacity_advisor::recommend_pool_size(const pool_stats& stats,
                                                     const pool_options& options) const {
    const auto snap = snapshot(stats, options);
    auto target_min = options.min_size;
    auto target_max = options.max_size;
    std::vector<capacity_recommendation> recommendations;

    if (snap.external_limit_exceeded) {
        target_max = std::min(target_max, costs_.external_connection_limit);
        target_min = std::min(target_min, target_max);
        recommendations.push_back(make_recommendation(
            capacity_recommendation_action::decrease_max_size,
            target_min,
            target_max,
            0.95,
            estimated_cost_delta(snap, stats, options, target_min, target_max, costs_, options_),
            "configured max_size exceeds the external dependency limit",
            "lowering max_size can increase waiting if traffic already depends on the excess capacity"));
    }

    if (!snap.saturated &&
        !snap.external_limit_exceeded &&
        snap.active_utilization <= options_.scale_down_utilization_threshold &&
        stats.waiting_requests == 0 &&
        stats.borrow_timeout_total == 0 &&
        stats.create_failure_total == 0) {
        const auto active_floor =
            saturating_add(clamp_to_size(stats.active_connections), options_.min_scale_step);
        const auto desired_max = std::max(
            {std::size_t{1}, options.min_size, options.initial_size, active_floor});
        if (desired_max < target_max) {
            target_max = desired_max;
            target_min = std::min(target_min, target_max);
            recommendations.push_back(make_recommendation(
                capacity_recommendation_action::decrease_max_size,
                target_min,
                target_max,
                0.68,
                estimated_cost_delta(
                    snap, stats, options, target_min, target_max, costs_, options_),
                "active utilization is below the scale-down threshold without wait, timeout, or create-failure pressure",
                "single low-traffic snapshots can underrepresent future bursts; keep min_size aligned with warm-start needs"));
        }
    }

    if (snap.saturated && !snap.external_limit_exceeded) {
        const auto ratio_step = ceil_saturated_to_size(
            static_cast<long double>(std::max<std::size_t>(options.max_size, 1)) *
            static_cast<long double>(options_.scale_up_ratio));
        const auto demand_step = static_cast<std::size_t>(
            std::max<std::uint64_t>(stats.waiting_requests, options_.min_scale_step));
        const auto scale_step = std::max({options_.min_scale_step, ratio_step, demand_step});
        const auto raw_target = std::max(
            saturating_add(options.max_size, scale_step),
            saturating_add(clamp_to_size(stats.active_connections), scale_step));
        const auto limited_target = cap_to_external_limit(raw_target, costs_);
        if (limited_target > target_max) {
            target_max = limited_target;
            recommendations.push_back(make_recommendation(
                capacity_recommendation_action::increase_max_size,
                target_min,
                target_max,
                0.82,
                estimated_cost_delta(
                    snap, stats, options, target_min, target_max, costs_, options_),
                "active utilization, waiting, timeout, or create failure signals indicate saturation",
                "historical saturation may not represent future bursts; increasing capacity can raise downstream pressure"));
        }
    }

    if (snap.cold_start_risk) {
        const auto desired_min = std::min(
            target_max,
            std::max({saturating_add(target_min, options_.min_scale_step),
                      clamp_to_size(stats.active_connections / 2),
                      options.initial_size}));
        if (desired_min > target_min) {
            target_min = desired_min;
            recommendations.push_back(make_recommendation(
                capacity_recommendation_action::increase_min_size,
                target_min,
                target_max,
                0.70,
                estimated_cost_delta(
                    snap, stats, options, target_min, target_max, costs_, options_),
                "min_size is below observed active demand while wait or create pressure is visible",
                "prewarming more connections can increase idle cost and external dependency load"));
        }
    }

    if (snap.endpoint_skewed) {
        recommendations.push_back(make_recommendation(
            capacity_recommendation_action::rebalance_endpoints,
            target_min,
            target_max,
            0.65,
            0.0,
            "endpoint active connections are concentrated on " + snap.busiest_endpoint_id,
            "capacity changes alone may not fix route weight, role, region, or health imbalance"));
    }

    if (snap.statistics_overhead_visible) {
        recommendations.push_back(make_recommendation(
            capacity_recommendation_action::tune_statistics,
            target_min,
            target_max,
            0.55,
            0.0,
            "full statistics and histograms are enabled on the observed pool",
            "switching to low_latency or sampled histograms trades diagnostic detail for throughput"));
    }

    if (recommendations.empty()) {
        recommendations.push_back(make_recommendation(
            capacity_recommendation_action::keep,
            target_min,
            target_max,
            0.75,
            0.0,
            "current snapshot does not show saturation, external-limit, or endpoint-skew pressure",
            "single snapshots can miss unpredictable bursts and changing dependency limits"));
    }

    auto report = what_if(stats, options, target_min, target_max);
    report.summary = "capacity advisor recommendation";
    report.recommendations = std::move(recommendations);
    if (snap.saturated) {
        report.reasons.push_back("snapshot is saturated by utilization, wait, timeout, or create failure signals");
    }
    if (snap.external_limit_exceeded) {
        report.risks.push_back("configured max_size exceeds the external connection limit");
    }
    if (snap.endpoint_skewed) {
        report.risks.push_back("endpoint capacity is skewed toward " + snap.busiest_endpoint_id);
    }
    if (snap.statistics_overhead_visible) {
        report.reasons.push_back("full stats overhead can be estimated for low-latency deployments");
    }
    return report;
}

const capacity_advisor_options& capacity_advisor::options() const noexcept {
    return options_;
}

const cost_model& capacity_advisor::costs() const noexcept {
    return costs_;
}

void capacity_advisor::reset_history() const noexcept {
    std::lock_guard<std::mutex> lock(history_mutex_);
    has_create_failure_history_ = false;
    last_create_success_total_ = 0;
    last_create_failure_total_ = 0;
    last_recent_create_attempts_ = 0;
    last_recent_create_failure_rate_ = 0.0;
    create_failure_rate_ewma_ = 0.0;
}

saturation_snapshot make_saturation_snapshot(const pool_stats& stats,
                                             const pool_options& options,
                                             const cost_model& costs,
                                             const capacity_advisor_options& advisor_options) {
    return capacity_advisor(advisor_options, costs).snapshot(stats, options);
}

what_if_report recommend_pool_size(const pool_stats& stats,
                                   const pool_options& options,
                                   const cost_model& costs,
                                   const capacity_advisor_options& advisor_options) {
    return capacity_advisor(advisor_options, costs).recommend_pool_size(stats, options);
}

what_if_report make_what_if_report(const pool_stats& stats,
                                   const pool_options& options,
                                   std::size_t target_min_size,
                                   std::size_t target_max_size,
                                   const cost_model& costs,
                                   const capacity_advisor_options& advisor_options) {
    return capacity_advisor(advisor_options, costs).what_if(
        stats, options, target_min_size, target_max_size);
}

} // namespace ucp
