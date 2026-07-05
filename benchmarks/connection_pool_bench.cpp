#include "universal_connection_pool/advisor.hpp"
#include "universal_connection_pool/connection_pool.hpp"

#include <chrono>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

struct bench_connection {
    int id = 0;
};

ucp::pool_stats run_scenario(const std::string& name,
                             int operations,
                             ucp::pool_options options) {
    int next_id = 1;
    ucp::connection_factory<bench_connection> factory;
    factory.create = [&] { return bench_connection{next_id++}; };

    ucp::connection_pool<bench_connection> pool(factory, options);
    const auto started = std::chrono::steady_clock::now();
    for (int i = 0; i < operations; ++i) {
        auto connection = pool.borrow();
        (void)connection->id;
    }
    const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now() - started);

    std::cout << name << "," << operations << ","
              << elapsed.count() << ","
              << (elapsed.count() == 0 ? 0 : operations * 1000000LL / elapsed.count()) << "\n";
    return pool.stats();
}

int main(int argc, char** argv) {
    const int operations = argc > 1 ? std::stoi(argv[1]) : 100000;

    ucp::pool_options options;
    options.max_size = static_cast<std::size_t>(std::thread::hardware_concurrency());
    if (options.max_size == 0) {
        options.max_size = 4;
    }
    options.initial_size = options.max_size;

    std::cout << "scenario,operations,microseconds,ops_per_second\n";
    const auto baseline_stats = run_scenario("balanced_full_stats", operations, options);

    auto low_latency = options;
    low_latency.performance.profile = ucp::performance_profile::low_latency;
    run_scenario("low_latency_profile", operations, low_latency);

    auto stats_disabled = options;
    stats_disabled.enable_stats = false;
    run_scenario("stats_disabled", operations, stats_disabled);

    auto sampled_histogram = options;
    sampled_histogram.performance.metrics_sampling.wait_time_histogram_sample_rate = 16;
    run_scenario("sampled_histogram_16", operations, sampled_histogram);

    ucp::cost_model costs;
    costs.external_connection_limit = options.max_size + 8;
    costs.connection_hourly_cost = 0.01;
    const auto report = ucp::recommend_pool_size(baseline_stats, options, costs);
    std::cout << "# capacity_advisor=" << report.to_json() << "\n";
}
