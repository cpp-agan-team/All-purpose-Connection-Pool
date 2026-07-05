#include "test_utils.hpp"

#include "universal_connection_pool/advisor.hpp"
#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <chrono>
#include <limits>
#include <string>
#include <thread>
#include <vector>

namespace {

struct advisor_connection {
    int id = 0;
};

bool has_action(const ucp::what_if_report& report,
                ucp::capacity_recommendation_action action) {
    for (const auto& recommendation : report.recommendations) {
        if (recommendation.action == action) {
            return true;
        }
    }
    return false;
}

bool advisor_options_rejected(ucp::capacity_advisor_options options) {
    try {
        ucp::capacity_advisor advisor(options);
        (void)advisor;
    } catch (const ucp::invalid_pool_options&) {
        return true;
    }
    return false;
}

bool advisor_costs_rejected(ucp::cost_model costs) {
    try {
        ucp::capacity_advisor advisor({}, costs);
        (void)advisor;
    } catch (const ucp::invalid_pool_options&) {
        return true;
    }
    return false;
}

ucp::pool_stats saturated_stats() {
    ucp::pool_stats stats;
    stats.total_connections = 4;
    stats.active_connections = 4;
    stats.idle_connections = 0;
    stats.waiting_requests = 3;
    stats.borrowed_total = 100;
    stats.borrow_timeout_total = 5;
    stats.create_failure_total = 4;
    stats.wait_time_total_ns = 100ull * 80ull * 1000ull * 1000ull;
    stats.wait_time_max_ns = 250ull * 1000ull * 1000ull;
    return stats;
}

} // namespace

UCP_TEST(CapacityAdvisor_SaturatedSnapshotRecommendsScaleUpWithReasonsAndRisks) {
    ucp::pool_options options;
    options.min_size = 0;
    options.max_size = 4;
    options.max_pending_waiters = 16;

    ucp::cost_model costs;
    costs.external_connection_limit = 12;
    costs.connection_hourly_cost = 0.50;
    costs.idle_connection_hourly_cost = 0.10;

    ucp::capacity_advisor advisor({}, costs);
    const auto report = advisor.recommend_pool_size(saturated_stats(), options);

    UCP_EXPECT_TRUE(report.snapshot.saturated);
    UCP_EXPECT_TRUE(report.target_max_size > options.max_size);
    UCP_EXPECT_TRUE(has_action(report, ucp::capacity_recommendation_action::increase_max_size));
    UCP_EXPECT_FALSE(report.reasons.empty());
    UCP_EXPECT_FALSE(report.risks.empty());
    UCP_EXPECT_TRUE(report.hourly_cost_delta > 0.0);

    const auto json = report.to_json();
    UCP_EXPECT_TRUE(json.find("\"summary\":\"capacity advisor recommendation\"") != std::string::npos);
    UCP_EXPECT_TRUE(json.find("\"action\":\"increase_max_size\"") != std::string::npos);
    UCP_EXPECT_EQ(options.max_size, 4u);
}

UCP_TEST(CapacityAdvisor_ExternalLimitRecommendsReducingMaxSize) {
    ucp::pool_options options;
    options.min_size = 2;
    options.max_size = 20;

    auto stats = saturated_stats();
    stats.active_connections = 4;
    stats.waiting_requests = 0;
    stats.borrow_timeout_total = 0;
    stats.create_failure_total = 0;

    ucp::cost_model costs;
    costs.external_connection_limit = 10;
    costs.connection_hourly_cost = 1.0;

    const auto report = ucp::recommend_pool_size(stats, options, costs);

    UCP_EXPECT_TRUE(report.snapshot.external_limit_exceeded);
    UCP_EXPECT_EQ(report.target_max_size, 10u);
    UCP_EXPECT_TRUE(has_action(report, ucp::capacity_recommendation_action::decrease_max_size));
    UCP_EXPECT_TRUE(report.hourly_cost_delta < 0.0);
    UCP_EXPECT_TRUE(report.to_json().find("external connection limit") != std::string::npos);
}

UCP_TEST(CapacityAdvisor_LowUtilizationRecommendsReducingMaxSize) {
    ucp::pool_options options;
    options.min_size = 1;
    options.initial_size = 1;
    options.max_size = 10;

    ucp::pool_stats stats;
    stats.total_connections = 10;
    stats.active_connections = 1;
    stats.idle_connections = 9;
    stats.borrowed_total = 100;

    ucp::cost_model costs;
    costs.connection_hourly_cost = 1.0;
    costs.idle_connection_hourly_cost = 0.25;

    ucp::capacity_advisor_options advisor_options;
    advisor_options.scale_down_utilization_threshold = 0.20;

    const auto report = ucp::recommend_pool_size(stats, options, costs, advisor_options);

    UCP_EXPECT_FALSE(report.snapshot.saturated);
    UCP_EXPECT_TRUE(report.target_max_size < options.max_size);
    UCP_EXPECT_TRUE(has_action(report, ucp::capacity_recommendation_action::decrease_max_size));
    UCP_EXPECT_TRUE(report.hourly_cost_delta < 0.0);
}

UCP_TEST(CapacityAdvisor_StreamBorrowsContributeToSuccessAndFailureRates) {
    ucp::pool_options options;
    options.max_size = 4;

    ucp::pool_stats stats;
    stats.total_connections = 4;
    stats.active_connections = 1;
    stats.borrowed_stream_total = 100;
    stats.create_failure_total = 1;

    const auto snapshot = ucp::make_saturation_snapshot(stats, options);

    UCP_EXPECT_EQ(snapshot.borrowed_total, 100u);
    UCP_EXPECT_TRUE(snapshot.borrow_success_rate > 0.99);
    UCP_EXPECT_TRUE(snapshot.create_failure_rate < 0.02);
    UCP_EXPECT_FALSE(snapshot.saturated);
}

UCP_TEST(CapacityAdvisor_EwmaCreateFailureRateDetectsRecentFailureSpike) {
    ucp::pool_options options;
    options.max_size = 4;

    ucp::pool_stats baseline;
    baseline.total_connections = 4;
    baseline.active_connections = 1;
    baseline.borrowed_total = 1000000;

    ucp::capacity_advisor advisor;
    const auto first = advisor.snapshot(baseline, options);
    UCP_EXPECT_FALSE(first.saturated);

    auto spike = baseline;
    spike.create_failure_total = 100;
    const auto second = advisor.snapshot(spike, options);

    UCP_EXPECT_TRUE(second.lifetime_create_failure_rate < 0.001);
    UCP_EXPECT_EQ(second.recent_create_attempts, 100u);
    UCP_EXPECT_TRUE(second.recent_create_failure_rate > 0.99);
    UCP_EXPECT_TRUE(second.create_failure_rate >= 0.02);
    UCP_EXPECT_TRUE(second.saturated);
    UCP_EXPECT_TRUE(second.to_json().find("\"recent_create_attempts\":100") !=
                    std::string::npos);
}

UCP_TEST(CapacityAdvisor_ConcurrentSnapshotsSerializeEwmaHistory) {
    ucp::pool_options options;
    options.max_size = 8;

    ucp::pool_stats baseline;
    baseline.total_connections = 8;
    baseline.active_connections = 4;
    baseline.borrowed_total = 1000;

    ucp::capacity_advisor advisor;
    std::atomic<int> ready{0};
    std::atomic<bool> start{false};
    std::atomic<bool> failed{false};

    constexpr int kThreads = 6;
    constexpr int kIterations = 200;
    std::vector<std::thread> threads;
    threads.reserve(kThreads + 1);
    for (int i = 0; i < kThreads; ++i) {
        threads.emplace_back([&, i] {
            ready.fetch_add(1, std::memory_order_release);
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int j = 0; j < kIterations; ++j) {
                auto stats = baseline;
                stats.borrowed_total += static_cast<std::uint64_t>(i * kIterations + j);
                stats.create_failure_total = static_cast<std::uint64_t>((i + j) % 11);
                const auto snapshot = advisor.snapshot(stats, options);
                if (snapshot.create_failure_rate < 0.0 ||
                    snapshot.create_failure_rate > 1.0 ||
                    snapshot.recent_create_failure_rate < 0.0 ||
                    snapshot.recent_create_failure_rate > 1.0) {
                    failed.store(true, std::memory_order_release);
                }
            }
        });
    }
    threads.emplace_back([&] {
        ready.fetch_add(1, std::memory_order_release);
        while (!start.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        for (int j = 0; j < kIterations; ++j) {
            advisor.reset_history();
        }
    });

    while (ready.load(std::memory_order_acquire) < kThreads + 1) {
        std::this_thread::yield();
    }
    start.store(true, std::memory_order_release);
    for (auto& thread : threads) {
        thread.join();
    }

    UCP_EXPECT_FALSE(failed.load(std::memory_order_acquire));

    auto copied = advisor;
    const auto copied_snapshot = copied.snapshot(baseline, options);
    UCP_EXPECT_TRUE(copied_snapshot.create_failure_rate >= 0.0);
}

UCP_TEST(CapacityAdvisor_JsonUsesNullForNonFiniteNumbers) {
    ucp::what_if_report report;
    report.current_hourly_cost = std::numeric_limits<double>::infinity();
    report.projected_hourly_cost = std::numeric_limits<double>::quiet_NaN();
    report.hourly_cost_delta = -std::numeric_limits<double>::infinity();

    const auto json = report.to_json();

    UCP_EXPECT_TRUE(json.find("\"current_hourly_cost\":null") != std::string::npos);
    UCP_EXPECT_TRUE(json.find("\"projected_hourly_cost\":null") != std::string::npos);
    UCP_EXPECT_TRUE(json.find("\"hourly_cost_delta\":null") != std::string::npos);
}

UCP_TEST(CapacityAdvisor_RejectsInvalidAdvisorOptionsAndCosts) {
    ucp::capacity_advisor_options options;
    options.scale_up_ratio = std::numeric_limits<double>::quiet_NaN();
    UCP_EXPECT_TRUE(advisor_options_rejected(options));

    options = {};
    options.endpoint_skew_ratio_threshold = 0.5;
    UCP_EXPECT_TRUE(advisor_options_rejected(options));

    options = {};
    options.min_scale_step = 0;
    UCP_EXPECT_TRUE(advisor_options_rejected(options));

    ucp::cost_model costs;
    costs.connection_hourly_cost = std::numeric_limits<double>::infinity();
    UCP_EXPECT_TRUE(advisor_costs_rejected(costs));

    costs = {};
    costs.low_latency_profile_gain_ratio = -0.01;
    UCP_EXPECT_TRUE(advisor_costs_rejected(costs));
}

UCP_TEST(CapacityAdvisor_EndpointSkewAndFullStatsProduceReadableHints) {
    ucp::pool_options options;
    options.min_size = 2;
    options.max_size = 10;
    options.enable_stats = true;
    options.enable_histograms = true;
    options.statistics = ucp::stats_mode::full;

    ucp::pool_stats stats;
    stats.total_connections = 10;
    stats.active_connections = 10;
    stats.borrowed_total = 50;
    stats.endpoints = {
        ucp::endpoint_stats{.id = "cold", .active_connections = 1},
        ucp::endpoint_stats{.id = "hot", .active_connections = 9},
    };

    const auto report = ucp::recommend_pool_size(stats, options);

    UCP_EXPECT_TRUE(report.snapshot.endpoint_skewed);
    UCP_EXPECT_TRUE(report.snapshot.statistics_overhead_visible);
    UCP_EXPECT_EQ(report.snapshot.busiest_endpoint_id, std::string("hot"));
    UCP_EXPECT_TRUE(has_action(report, ucp::capacity_recommendation_action::rebalance_endpoints));
    UCP_EXPECT_TRUE(has_action(report, ucp::capacity_recommendation_action::tune_statistics));
    UCP_EXPECT_TRUE(report.to_json().find("\"estimated_statistics_savings_ratio\"") !=
                    std::string::npos);
}

UCP_TEST(CapacityAdvisor_WhatIfReportCalculatesCostAndProjectedUtilization) {
    ucp::pool_options options;
    options.min_size = 2;
    options.max_size = 8;

    ucp::pool_stats stats;
    stats.total_connections = 8;
    stats.active_connections = 6;
    stats.borrowed_total = 20;
    stats.wait_time_total_ns = 20ull * 10ull * 1000ull * 1000ull;

    ucp::cost_model costs;
    costs.connection_hourly_cost = 1.0;
    costs.idle_connection_hourly_cost = 0.25;

    const auto report = ucp::make_what_if_report(stats, options, 4, 12, costs);

    UCP_EXPECT_EQ(report.current_max_size, 8u);
    UCP_EXPECT_EQ(report.target_max_size, 12u);
    UCP_EXPECT_TRUE(report.hourly_cost_delta > 0.0);
    UCP_EXPECT_TRUE(report.projected_active_utilization < report.snapshot.active_utilization);
    UCP_EXPECT_TRUE(report.projected_average_wait_ms <= report.snapshot.average_wait_ms);
    UCP_EXPECT_EQ(options.max_size, 8u);
}

UCP_TEST(CapacityAdvisor_CostPenaltiesInfluenceWhatIfDelta) {
    ucp::pool_options options;
    options.min_size = 1;
    options.max_size = 4;

    ucp::pool_stats stats;
    stats.total_connections = 4;
    stats.active_connections = 4;
    stats.borrowed_total = 10;
    stats.create_failure_total = 2;
    stats.wait_time_sample_total = 10;
    stats.wait_time_total_ns = 10ull * 100ull * 1000ull * 1000ull;

    ucp::cost_model costs;
    costs.wait_ms_penalty_cost = 1.0;
    costs.create_failure_penalty_cost = 10.0;

    const auto report = ucp::make_what_if_report(stats, options, 1, 8, costs);

    UCP_EXPECT_TRUE(report.current_hourly_cost > report.projected_hourly_cost);
    UCP_EXPECT_TRUE(report.hourly_cost_delta < 0.0);
    UCP_EXPECT_TRUE(report.projected_average_wait_ms < report.snapshot.average_wait_ms);
}

UCP_TEST(CapacityAdvisor_LivePoolStatsCanFeedAdvisorWithoutMutatingOptions) {
    std::atomic<int> next_id{0};
    ucp::connection_factory<advisor_connection> factory;
    factory.create = [&] { return advisor_connection{++next_id}; };

    ucp::pool_options options;
    options.min_size = 0;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);

    ucp::connection_pool<advisor_connection> pool(factory, options);
    auto first = pool.borrow();
    auto second = pool.borrow();

    const auto report = ucp::recommend_pool_size(pool.stats(), options);

    UCP_EXPECT_TRUE(report.snapshot.observed_active_connections >= 2u);
    UCP_EXPECT_TRUE(report.target_max_size >= options.max_size);
    UCP_EXPECT_TRUE(report.to_json().find("\"snapshot\"") != std::string::npos);
    UCP_EXPECT_EQ(options.max_size, 2u);
}
