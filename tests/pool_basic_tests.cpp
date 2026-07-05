#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <chrono>
#include <string>

namespace {

struct fake_connection {
    int id = 0;
    bool open = true;
    int reset_count = 0;

    void reset() { ++reset_count; }
    void close() { open = false; }
};

ucp::connection_factory<fake_connection> make_factory(std::atomic<int>& created,
                                                       std::atomic<int>& closed) {
    ucp::connection_factory<fake_connection> factory;
    factory.create = [&] {
        return fake_connection{++created, true, 0};
    };
    factory.reset = [](fake_connection& connection) {
        connection.reset();
    };
    factory.close = [&](fake_connection& connection) {
        connection.close();
        ++closed;
    };
    return factory;
}

} // namespace

UCP_TEST(Borrow_ReturnsConnectionAndRaIIRecyclesIt) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<fake_connection> pool(make_factory(created, closed), options);

    {
        auto connection = pool.borrow();
        UCP_EXPECT_TRUE(connection.valid());
        UCP_EXPECT_EQ(pool.stats().active_connections, 1u);
    }

    auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.active_connections, 0u);
    UCP_EXPECT_EQ(stats.idle_connections, 1u);
    UCP_EXPECT_EQ(stats.returned_total, 1u);
}

UCP_TEST(TryBorrow_WhenPoolAtCapacity_ReturnsEmpty) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<fake_connection> pool(make_factory(created, closed), options);

    auto first = pool.borrow();
    auto second = pool.try_borrow();

    UCP_EXPECT_FALSE(second.has_value());
    UCP_EXPECT_EQ(pool.stats().active_connections, 1u);
}

UCP_TEST(BorrowForZeroTimeout_ReusesIdleConnectionImmediately) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<fake_connection> pool(make_factory(created, closed), options);

    int first_id = 0;
    {
        auto first = pool.borrow();
        first_id = first->id;
    }

    auto immediate = pool.borrow_for(std::chrono::milliseconds(0));

    UCP_EXPECT_TRUE(immediate.has_value());
    UCP_EXPECT_EQ((*immediate)->id, first_id);
    UCP_EXPECT_EQ(created.load(), 1);
}

UCP_TEST(Invalidate_DropsConnectionInsteadOfReturningItIdle) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<fake_connection> pool(make_factory(created, closed), options);

    {
        auto connection = pool.borrow();
        connection.invalidate();
    }

    auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.invalidated_total, 1u);
    UCP_EXPECT_EQ(stats.idle_connections, 0u);
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(Warmup_CreatesInitialIdleConnections) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::pool_options options;
    options.min_size = 2;
    options.max_size = 4;
    options.initial_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<fake_connection> pool(make_factory(created, closed), options);

    UCP_EXPECT_EQ(created.load(), 2);
    UCP_EXPECT_EQ(pool.stats().idle_connections, 2u);
}

UCP_TEST(Stats_WhenHistogramsEnabled_RecordsWaitTimeBuckets) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.histogram_buckets = {std::chrono::hours(1)};
    ucp::connection_pool<fake_connection> pool(make_factory(created, closed), options);

    {
        auto connection = pool.borrow();
        UCP_EXPECT_TRUE(connection.valid());
    }

    const auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.borrowed_total, 1u);
    UCP_EXPECT_EQ(stats.wait_time_histogram.count, 1u);
    UCP_EXPECT_EQ(stats.wait_time_histogram.buckets.size(), 1u);
    UCP_EXPECT_EQ(stats.wait_time_histogram.buckets[0].count, 1u);
    const auto prometheus = pool.to_prometheus();
    UCP_EXPECT_TRUE(prometheus.find("ucp_wait_time_seconds_bucket") != std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("ucp_reset_failure_total") != std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("ucp_retired_total") != std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("ucp_idle_enqueue_failure_total") != std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("ucp_tenant_quota_reject_total") != std::string::npos);
}

UCP_TEST(StatsJson_EscapesAllControlCharacters) {
    ucp::pool_stats stats;
    stats.metrics_label = std::string("pool") + static_cast<char>(0x01) + "\b\f\n\"\\";
    stats.topology_version = std::string("topology") + static_cast<char>(0x02);

    const auto json = ucp::to_json(stats);

    UCP_EXPECT_TRUE(json.find("pool\\u0001\\b\\f\\n\\\"\\\\") != std::string::npos);
    UCP_EXPECT_TRUE(json.find("topology\\u0002") != std::string::npos);
    UCP_EXPECT_TRUE(json.find("\"idle_enqueue_failure_total\":0") != std::string::npos);
    UCP_EXPECT_TRUE(json.find("\"tenant_quota_reject_total\":0") != std::string::npos);
}

UCP_TEST(PrometheusLabelEscape_DistinguishesCarriageReturnAndNewline) {
    ucp::pool_stats stats;

    const auto prometheus = ucp::to_prometheus(stats, "pool\r\nname");

    UCP_EXPECT_TRUE(prometheus.find("pool=\"pool\\r\\nname\"") != std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("pool=\"pool\\n\\nname\"") == std::string::npos);
}

UCP_TEST(Stats_WhenDisabled_KeepsCapacityButSkipsCounters) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.enable_stats = false;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<fake_connection> pool(make_factory(created, closed), options);

    {
        auto connection = pool.borrow();
        UCP_EXPECT_TRUE(connection.valid());
    }

    const auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.idle_connections, 1u);
    UCP_EXPECT_EQ(stats.borrowed_total, 0u);
    UCP_EXPECT_EQ(stats.returned_total, 0u);
    UCP_EXPECT_EQ(stats.wait_time_histogram.count, 0u);
    UCP_EXPECT_TRUE(pool.to_prometheus().find("ucp_wait_time_seconds_bucket") == std::string::npos);
}

UCP_TEST(DiagnosticsDump_IncludesActiveBorrowEndpointTenantAndPin) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "diag-endpoint", .group = "primary", .region = "us"},
    };
    ucp::connection_pool<fake_connection> pool(make_factory(created, closed), options);

    ucp::borrow_options borrow_options;
    borrow_options.tenant_id = "tenant-diag";
    borrow_options.pin_token = "pin-diag";
    borrow_options.attach_tags = {"session"};
    auto connection = pool.borrow(borrow_options);

    const auto dump = pool.dump_diagnostics_json();

    UCP_EXPECT_TRUE(dump.find("\"active_borrows\"") != std::string::npos);
    UCP_EXPECT_TRUE(dump.find("\"endpoint_id\":\"diag-endpoint\"") != std::string::npos);
    UCP_EXPECT_TRUE(dump.find("\"tenant_id\":\"tenant-diag\"") != std::string::npos);
    UCP_EXPECT_TRUE(dump.find("\"pin_token\":\"pin-diag\"") != std::string::npos);
    UCP_EXPECT_TRUE(dump.find("\"tags\":[\"session\"]") != std::string::npos);
    UCP_EXPECT_TRUE(dump.find("\"endpoints\"") != std::string::npos);
}

UCP_TEST(SampledLogHook_ReceivesSampledPoolEvents) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    std::atomic<int> sampled_logs{0};
    std::string last_log;

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.sampled_log_every_n = 1;
    options.hooks.on_sampled_log = [&](const std::string& message) {
        ++sampled_logs;
        last_log = message;
    };
    ucp::connection_pool<fake_connection> pool(make_factory(created, closed), options);

    {
        auto connection = pool.borrow();
        UCP_EXPECT_TRUE(connection.valid());
    }

    UCP_EXPECT_TRUE(sampled_logs.load() >= 2);
    UCP_EXPECT_TRUE(last_log.find("event=") != std::string::npos);
}
