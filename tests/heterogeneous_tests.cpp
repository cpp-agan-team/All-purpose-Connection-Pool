#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <array>
#include <atomic>
#include <chrono>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {

struct heterogeneous_connection {
    int id = 0;
    std::string endpoint_id;
};

ucp::endpoint_config resource_endpoint(std::string id,
                                       std::string resource_class,
                                       std::vector<std::string> capabilities) {
    ucp::endpoint_config endpoint;
    endpoint.id = std::move(id);
    endpoint.weight = 1;
    endpoint.resource_class = std::move(resource_class);
    endpoint.capability_tags = std::move(capabilities);
    return endpoint;
}

ucp::connection_factory<heterogeneous_connection> make_heterogeneous_factory(
    std::atomic<int>& created) {
    ucp::connection_factory<heterogeneous_connection> factory;
    factory.create_for_endpoint = [&](const ucp::endpoint_config& endpoint) {
        return heterogeneous_connection{++created, endpoint.id};
    };
    return factory;
}

ucp::borrow_options resource_request(std::string resource_class,
                                     std::vector<std::string> capabilities) {
    ucp::borrow_options options;
    options.resource_class = std::move(resource_class);
    options.required_capabilities = std::move(capabilities);
    return options;
}

} // namespace

UCP_TEST(HeterogeneousRouting_RequiredCapabilitiesSelectCompatibleEndpoint) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        resource_endpoint("search-basic", "search", {"read"}),
        resource_endpoint("search-vector", "search", {"read", "vector"}),
        resource_endpoint("object-store", "object-storage", {"put"}),
    };
    ucp::connection_pool<heterogeneous_connection> pool(
        make_heterogeneous_factory(created),
        options);

    auto connection = pool.borrow(resource_request("search", {"vector"}));

    UCP_EXPECT_EQ(connection->endpoint_id, std::string("search-vector"));
    UCP_EXPECT_EQ(created.load(), 1);
}

UCP_TEST(HeterogeneousRouting_BorrowOptionsViewRoutesWithoutCallerStringCopies) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        resource_endpoint("search-basic", "search", {"read"}),
        resource_endpoint("search-vector", "search", {"read", "vector"}),
    };
    ucp::connection_pool<heterogeneous_connection> pool(
        make_heterogeneous_factory(created),
        options);

    const std::array<std::string_view, 1> capabilities = {"vector"};
    ucp::borrow_options_view view;
    view.resource_class = "search";
    view.required_capabilities = std::span<const std::string_view>(capabilities);

    auto connection = pool.borrow_fast(view);

    UCP_EXPECT_EQ(connection->endpoint_id, std::string("search-vector"));
    UCP_EXPECT_EQ(created.load(), 1);
}

UCP_TEST(HeterogeneousRouting_IncompatibleCapabilityDoesNotBorrow) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        resource_endpoint("search-basic", "search", {"read"}),
        resource_endpoint("object-store", "object-storage", {"put"}),
    };
    ucp::connection_pool<heterogeneous_connection> pool(
        make_heterogeneous_factory(created),
        options);

    auto unavailable = pool.try_borrow(resource_request("search", {"vector"}));

    UCP_EXPECT_FALSE(unavailable.has_value());
    UCP_EXPECT_EQ(created.load(), 0);
}

UCP_TEST(HeterogeneousFallbackChain_RoutesToFallbackWhenPrimaryCircuitIsOpen) {
    std::atomic<int> created{0};
    auto primary = resource_endpoint("s3-primary", "object-storage", {"put", "get"});
    primary.fallback_chain = {"s3-backup"};
    auto backup = resource_endpoint("s3-backup", "object-storage", {"put", "get"});

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.circuit_breaker_failure_threshold = 1;
    options.circuit_breaker_open_interval = std::chrono::seconds(1);
    options.endpoints = {primary, backup};
    ucp::connection_pool<heterogeneous_connection> pool(
        make_heterogeneous_factory(created),
        options);

    pool.record_endpoint_latency("s3-primary", std::chrono::milliseconds(1), false);

    auto request = resource_request("object-storage", {"put"});
    request.endpoint_hint = "s3-primary";
    auto connection = pool.borrow_for(std::chrono::milliseconds(50), request);

    UCP_EXPECT_TRUE(connection.has_value());
    UCP_EXPECT_EQ((*connection)->endpoint_id, std::string("s3-backup"));
    UCP_EXPECT_EQ(pool.stats().resource_fallback_total, 1u);
    UCP_EXPECT_TRUE(pool.dump_json().find("\"resource_fallback_total\":1") !=
                    std::string::npos);
}

UCP_TEST(HeterogeneousShadowBorrow_ShadowLeaseDoesNotAffectPrimaryReturn) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto factory = make_heterogeneous_factory(created);
    factory.close = [&](heterogeneous_connection&) {
        ++closed;
    };

    auto primary = resource_endpoint("search-primary", "search", {"read", "vector"});
    primary.compatibility.allow_shadow = false;
    auto shadow = resource_endpoint("search-shadow", "search", {"read", "vector"});
    shadow.compatibility.allow_primary = false;
    shadow.compatibility.allow_shadow = true;

    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {primary, shadow};
    ucp::connection_pool<heterogeneous_connection> pool(factory, options);

    auto request = resource_request("search", {"vector"});
    auto shadowed = pool.shadow_borrow(request);

    UCP_EXPECT_EQ(shadowed.primary()->endpoint_id, std::string("search-primary"));
    UCP_EXPECT_TRUE(shadowed.has_shadow());
    UCP_EXPECT_EQ((*shadowed.shadow())->endpoint_id, std::string("search-shadow"));

    shadowed.shadow()->invalidate();
    shadowed.shadow().reset();

    UCP_EXPECT_TRUE(shadowed.primary().valid());
    UCP_EXPECT_EQ(pool.stats().invalidated_total, 1u);
    UCP_EXPECT_EQ(pool.stats().shadow_borrow_total, 1u);

    shadowed.reset();
    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_EQ(pool.stats().idle_connections, 1u);

    auto primary_again = pool.borrow(request);
    UCP_EXPECT_EQ(primary_again->endpoint_id, std::string("search-primary"));

    const auto diagnostics = pool.dump_diagnostics_json();
    UCP_EXPECT_TRUE(diagnostics.find("\"resource_class\":\"search\"") != std::string::npos);
    UCP_EXPECT_TRUE(diagnostics.find("\"shadow_compatible\":true") != std::string::npos);

    const auto prometheus = pool.to_prometheus("heterogeneous");
    UCP_EXPECT_TRUE(prometheus.find("ucp_shadow_borrow_total") !=
                    std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("ucp_heterogeneous_shadow_borrow_total") !=
                    std::string::npos);
}

UCP_TEST(HeterogeneousShadowBorrow_UsesConfiguredTimeout) {
    std::atomic<int> created{0};
    auto primary = resource_endpoint("search-primary", "search", {"read", "vector"});
    primary.compatibility.allow_shadow = false;
    auto shadow = resource_endpoint("search-shadow", "search", {"read", "vector"});
    shadow.compatibility.allow_primary = false;
    shadow.compatibility.allow_shadow = true;

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.shadow_borrow_timeout = std::chrono::milliseconds(25);
    options.endpoints = {primary, shadow};
    ucp::connection_pool<heterogeneous_connection> pool(
        make_heterogeneous_factory(created),
        options);

    const auto started = std::chrono::steady_clock::now();
    auto shadowed = pool.shadow_borrow(resource_request("search", {"vector"}));
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - started);

    UCP_EXPECT_TRUE(shadowed.primary().valid());
    UCP_EXPECT_FALSE(shadowed.has_shadow());
    UCP_EXPECT_TRUE(elapsed >= std::chrono::milliseconds(10));
    UCP_EXPECT_EQ(pool.stats().shadow_borrow_miss_total, 1u);
    UCP_EXPECT_TRUE(
        pool.dump_diagnostics_json().find("\"shadow_borrow_timeout_ms\":25") !=
        std::string::npos);
}
