#pragma once

#include "universal_connection_pool/adapters.hpp"

#include <string>
#include <utility>

namespace ucp::adapters::fake {

struct client {
    std::string kind;
    std::string endpoint;
    bool healthy = true;
    bool transaction_open = false;
    bool pipeline_dirty = false;
    int reset_count = 0;

    void reset() {
        ++reset_count;
        transaction_open = false;
        pipeline_dirty = false;
    }

    void close() {
        healthy = false;
    }
};

inline client make_client(std::string kind, const endpoint_config& endpoint) {
    return client{std::move(kind), endpoint.id.empty() ? "default" : endpoint.id};
}

struct database_traits {
    static const char* name() noexcept {
        return "fake_database";
    }

    static adapter_metadata metadata() {
        adapter_metadata metadata;
        metadata.name = name();
        metadata.kind = adapter_kind::database;
        metadata.maturity = adapter_maturity::experimental;
        metadata.capabilities = {
            adapter_capability::health_check,
            adapter_capability::reset,
            adapter_capability::protocol_contract,
            adapter_capability::transactions,
            adapter_capability::endpoint_routing};
        metadata.contract = ucp::protocol_contract{};
        metadata.summary = "Fake database adapter for exercising transaction and reset contracts.";
        metadata.supported_scenarios = {"unit tests", "adapter examples", "transaction reset demos"};
        metadata.not_recommended_for = {"production database traffic", "benchmarking real drivers"};
        return metadata;
    }

    static ucp::protocol_contract contract() {
        ucp::protocol_contract contract;
        contract.reusable = true;
        contract.resettable = true;
        return contract;
    }

    static client create(const endpoint_config& endpoint) {
        return make_client("database", endpoint);
    }

    static void reset(client& item) {
        item.reset();
    }

    static reset_result protocol_reset(client& item) {
        item.reset();
        return reset_result::success;
    }

    static return_decision inspect_return(client& item) {
        if (item.transaction_open) {
            return return_decision{
                resource_cleanliness::dirty_resettable,
                return_policy::reset_then_reuse,
                false};
        }
        return return_decision{};
    }

    static void close(client& item) {
        item.close();
    }

    static health_result check(client& item) {
        return item.healthy
            ? health_result::healthy()
            : health_result::broken("fake database adapter unhealthy");
    }

    static std::string describe(const client& item) {
        return item.kind + "@" + item.endpoint;
    }
};

struct http_keepalive_traits {
    static const char* name() noexcept {
        return "fake_http_keepalive";
    }

    static adapter_metadata metadata() {
        adapter_metadata metadata;
        metadata.name = name();
        metadata.kind = adapter_kind::http;
        metadata.maturity = adapter_maturity::stable;
        metadata.capabilities = {
            adapter_capability::health_check,
            adapter_capability::reset,
            adapter_capability::protocol_contract,
            adapter_capability::endpoint_routing};
        metadata.contract = contract();
        metadata.summary = "Fake HTTP keep-alive adapter for endpoint-routing examples.";
        metadata.supported_scenarios = {"unit tests", "adapter examples", "keep-alive reset demos"};
        metadata.not_recommended_for = {"real TLS validation", "production HTTP traffic"};
        return metadata;
    }

    static ucp::protocol_contract contract() {
        ucp::protocol_contract contract;
        contract.reusable = true;
        contract.resettable = true;
        return contract;
    }

    static client create(const endpoint_config& endpoint) {
        return make_client("http-keepalive", endpoint);
    }

    static void reset(client& item) {
        item.reset();
    }

    static reset_result protocol_reset(client& item) {
        item.reset();
        return reset_result::success;
    }

    static return_decision inspect_return(client& item) {
        if (item.pipeline_dirty) {
            return return_decision{
                resource_cleanliness::quarantined,
                return_policy::quarantine,
                false};
        }
        return return_decision{};
    }

    static void close(client& item) {
        item.close();
    }

    static health_result check(client& item) {
        return item.healthy
            ? health_result::healthy()
            : health_result::broken("fake HTTP adapter unhealthy");
    }

    static std::string describe(const client& item) {
        return item.kind + "@" + item.endpoint;
    }
};

struct device_traits {
    static const char* name() noexcept {
        return "fake_device";
    }

    static adapter_metadata metadata() {
        adapter_metadata metadata;
        metadata.name = name();
        metadata.kind = adapter_kind::device;
        metadata.maturity = adapter_maturity::beta;
        metadata.capabilities = {
            adapter_capability::health_check,
            adapter_capability::protocol_contract,
            adapter_capability::thread_affinity,
            adapter_capability::exclusive_resource};
        metadata.contract = contract();
        metadata.summary = "Fake device handle adapter for exclusive-resource examples.";
        metadata.supported_scenarios = {"device-handle demos", "thread-affinity experiments"};
        metadata.not_recommended_for = {"real driver lifecycle validation"};
        return metadata;
    }

    static ucp::protocol_contract contract() {
        ucp::protocol_contract contract;
        contract.reusable = false;
        contract.resettable = false;
        contract.thread_affine = true;
        return contract;
    }

    static client create(const endpoint_config& endpoint) {
        return make_client("device-handle", endpoint);
    }

    static void reset(client&) {}

    static void close(client& item) {
        item.close();
    }

    static health_result check(client& item) {
        return item.healthy
            ? health_result::healthy()
            : health_result::broken("fake device adapter unhealthy");
    }

    static std::string describe(const client& item) {
        return item.kind + "@" + item.endpoint;
    }
};

inline adapter_registry registry() {
    adapter_registry registry;
    registry.add(adapter_metadata_for<database_traits>());
    registry.add(adapter_metadata_for<http_keepalive_traits>());
    registry.add(adapter_metadata_for<device_traits>());
    return registry;
}

} // namespace ucp::adapters::fake
