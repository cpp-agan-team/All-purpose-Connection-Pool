#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <chrono>
#include <string>
#include <vector>

namespace {

struct template_connection {
    int id = 0;
    std::string endpoint_id;
};

ucp::connection_factory<template_connection> make_template_factory(std::atomic<int>& created) {
    ucp::connection_factory<template_connection> factory;
    factory.create_for_endpoint = [&](const ucp::endpoint_config& endpoint) {
        return template_connection{++created, endpoint.id};
    };
    return factory;
}

bool report_has_source(const ucp::option_explain_report& report,
                       const std::string& field,
                       const std::string& source) {
    for (const auto& entry : report.entries) {
        if (entry.field == field && entry.source == source) {
            return true;
        }
    }
    return false;
}

} // namespace

UCP_TEST(PolicyTemplate_BuiltinsGenerateValidPoolOptions) {
    const auto registry = ucp::make_default_template_registry();
    UCP_EXPECT_EQ(registry.templates().size(), 5u);

    const std::vector<std::string> names = {
        "database_read_write_split",
        "latency_sensitive_gateway",
        "batch_worker",
        "grpc_multiplexed",
        "device_exclusive",
    };

    for (const auto& name : names) {
        auto options = registry.instantiate(name);
        ucp::validate_options(options, false);
        UCP_EXPECT_FALSE(options.metrics_label.empty());
        UCP_EXPECT_FALSE(options.policy_generation.empty());
        UCP_EXPECT_FALSE(options.endpoints.empty());

        std::atomic<int> created{0};
        ucp::connection_pool<template_connection> pool(make_template_factory(created), options);
        auto borrowed = pool.borrow();
        UCP_EXPECT_TRUE(borrowed.operator bool());
    }
}

UCP_TEST(PolicyTemplate_OverlayOverridesFieldsAndExplainReportsSources) {
    const auto registry = ucp::make_default_template_registry();

    ucp::option_overlay overlay;
    overlay.name = "payments-gateway-prod";
    overlay.reason = "production product line defaults";
    overlay.max_size = 32u;
    overlay.borrow_timeout = std::chrono::milliseconds(15);
    overlay.metrics_label = "payments-gateway";
    overlay.replace_endpoints = true;
    overlay.endpoints = {
        ucp::endpoint_config{.id = "edge-a", .group = "edge", .region = "us-east"},
        ucp::endpoint_config{.id = "edge-b", .group = "edge", .region = "us-west"},
    };
    overlay.replace_feature_gates = true;
    overlay.feature_gates = {
        ucp::feature_gate{.name = "brownout", .enabled = true},
        ucp::feature_gate{.name = "audit", .enabled = true},
    };

    auto options = registry.instantiate("latency_sensitive_gateway", overlay);
    UCP_EXPECT_EQ(options.max_size, 32u);
    UCP_EXPECT_EQ(options.borrow_timeout, std::chrono::milliseconds(15));
    UCP_EXPECT_EQ(options.metrics_label, std::string("payments-gateway"));
    UCP_EXPECT_EQ(options.endpoints.size(), 2u);
    UCP_EXPECT_EQ(options.feature_gates.size(), 2u);
    UCP_EXPECT_TRUE(options.statistics == ucp::stats_mode::counters_only);
    UCP_EXPECT_FALSE(options.enable_histograms);

    auto report = registry.explain("latency_sensitive_gateway", overlay);
    UCP_EXPECT_EQ(report.template_name, std::string("latency_sensitive_gateway"));
    UCP_EXPECT_EQ(report.overlay_name, std::string("payments-gateway-prod"));
    UCP_EXPECT_TRUE(report_has_source(report, "max_size", "overlay"));
    UCP_EXPECT_TRUE(report_has_source(report, "endpoints", "overlay"));
    UCP_EXPECT_TRUE(report_has_source(report, "performance.profile", "template"));

    const auto json = report.to_json();
    UCP_EXPECT_TRUE(json.find("\"template_name\":\"latency_sensitive_gateway\"") != std::string::npos);
    UCP_EXPECT_TRUE(json.find("\"source\":\"overlay\"") != std::string::npos);
    UCP_EXPECT_TRUE(json.find("production product line defaults") != std::string::npos);
}

UCP_TEST(PolicyTemplate_InvalidOverlayIsRejected) {
    const auto registry = ucp::make_default_template_registry();

    bool rejected_capacity = false;
    try {
        ucp::option_overlay invalid;
        invalid.max_size = 0u;
        auto unused = registry.instantiate("batch_worker", invalid);
        (void)unused;
    } catch (const ucp::invalid_pool_options&) {
        rejected_capacity = true;
    }
    UCP_EXPECT_TRUE(rejected_capacity);

    bool rejected_endpoints = false;
    try {
        ucp::option_overlay invalid;
        invalid.replace_endpoints = true;
        invalid.endpoints = {
            ucp::endpoint_config{.id = "dup"},
            ucp::endpoint_config{.id = "dup"},
        };
        auto unused = registry.instantiate("database_read_write_split", invalid);
        (void)unused;
    } catch (const ucp::invalid_pool_options&) {
        rejected_endpoints = true;
    }
    UCP_EXPECT_TRUE(rejected_endpoints);
}

UCP_TEST(PolicyTemplate_RegistryCanLoadLegacyTemplateVersion) {
    ucp::template_registry registry;
    auto legacy = ucp::make_policy_template(ucp::policy_template_kind::batch_worker);
    legacy.version = "0.9";
    legacy.defaults.policy_generation = "batch_worker/0.9";
    registry.register_template(legacy);
    registry.register_template(ucp::make_policy_template(ucp::policy_template_kind::batch_worker));

    auto current = registry.find("batch_worker");
    UCP_EXPECT_TRUE(current.has_value());
    UCP_EXPECT_EQ(current->version, std::string("1.0"));

    auto found_legacy = registry.find("batch_worker", "0.9");
    UCP_EXPECT_TRUE(found_legacy.has_value());
    UCP_EXPECT_EQ(found_legacy->version, std::string("0.9"));

    auto options = registry.instantiate("batch_worker", {}, "0.9");
    UCP_EXPECT_EQ(options.policy_generation, std::string("batch_worker/0.9"));
    ucp::validate_options(options, false);

    const auto report = registry.explain("batch_worker", {}, "0.9");
    UCP_EXPECT_EQ(report.template_version, std::string("0.9"));
}
