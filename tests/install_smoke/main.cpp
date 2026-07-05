#include "universal_connection_pool/advisor.hpp"
#include "universal_connection_pool/connection_pool.hpp"

struct smoke_connection {
    int value = 7;
};

int main() {
    auto registry = ucp::make_default_template_registry();
    auto templated_options = registry.instantiate("batch_worker");
    ucp::validate_options(templated_options, false);

    ucp::pool_stats advisor_stats;
    advisor_stats.total_connections = 1;
    advisor_stats.active_connections = 1;
    advisor_stats.borrowed_total = 1;
    auto report = ucp::recommend_pool_size(advisor_stats, templated_options);
    if (report.summary.empty()) {
        return 1;
    }

    ucp::connection_factory<smoke_connection> factory;
    factory.create = [] { return smoke_connection{}; };

    ucp::pool_options options;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<smoke_connection> pool(factory, options);
    auto connection = pool.borrow();
    return connection->value == 7 ? 0 : 1;
}
