#include "test_utils.hpp"

#include "universal_connection_pool/c_api.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <cstdlib>
#include <string>

namespace {

void* create_c_connection(void* user_data) {
    int* next_id = static_cast<int*>(user_data);
    int* value = static_cast<int*>(std::malloc(sizeof(int)));
    if (value) {
        *value = (*next_id)++;
    }
    return value;
}

void close_c_connection(void* connection, void*) {
    std::free(connection);
}

void* create_null_connection(void*) {
    return nullptr;
}

struct counted_c_state {
    int next_id = 1;
    int closed = 0;
};

void* create_counted_c_connection(void* user_data) {
    auto* state = static_cast<counted_c_state*>(user_data);
    int* value = static_cast<int*>(std::malloc(sizeof(int)));
    if (value && state) {
        *value = state->next_id++;
    }
    return value;
}

void close_counted_c_connection(void* connection, void* user_data) {
    auto* state = static_cast<counted_c_state*>(user_data);
    if (state) {
        ++state->closed;
    }
    std::free(connection);
}

} // namespace

UCP_TEST(CApi_BorrowReturnAndStats_WorkThroughOpaqueHandles) {
    UCP_EXPECT_EQ(ucp_get_abi_version(), static_cast<uint32_t>(UCP_ABI_VERSION));
    UCP_EXPECT_TRUE(std::strcmp(ucp_error_message(UCP_CANCELLED), "cancelled") == 0);
    UCP_EXPECT_TRUE((ucp_get_feature_flags() & UCP_FEATURE_POOLLESS_CONNECTION_RELEASE) != 0);

    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 2;
    options.reaper_interval_ms = 0;

    ucp_pool* pool = ucp_pool_create(&options);
    UCP_EXPECT_TRUE(pool != nullptr);

    ucp_connection* connection = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(pool, &connection, 100), UCP_OK);
    UCP_EXPECT_TRUE(connection != nullptr);
    int* value = static_cast<int*>(ucp_connection_get(connection));
    UCP_EXPECT_TRUE(value != nullptr);
    UCP_EXPECT_EQ(*value, 1);
    UCP_EXPECT_EQ(ucp_return(pool, connection), UCP_OK);

    ucp_pool_stats stats;
    ucp_pool_stats_init(&stats);
    UCP_EXPECT_EQ(ucp_pool_get_stats(pool, &stats), UCP_OK);
    UCP_EXPECT_EQ(stats.borrowed_total, 1u);
    UCP_EXPECT_EQ(stats.returned_total, 1u);
    UCP_EXPECT_EQ(stats.idle_enqueue_failure_total, 0u);
    UCP_EXPECT_EQ(stats.tenant_quota_reject_total, 0u);
    UCP_EXPECT_TRUE(ucp_pool_dump_json(pool) != nullptr);

    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_BorrowWithOptions_DefaultTimeoutReturnsTimeoutStatus) {
    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 1;
    options.borrow_timeout_ms = 1;
    options.reaper_interval_ms = 0;

    ucp_pool* pool = ucp_pool_create(&options);
    UCP_EXPECT_TRUE(pool != nullptr);

    ucp_connection* held = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(pool, &held, 100), UCP_OK);
    UCP_EXPECT_TRUE(held != nullptr);

    ucp_borrow_options borrow_options;
    ucp_borrow_options_init(&borrow_options);
    ucp_connection* blocked = nullptr;
    UCP_EXPECT_EQ(ucp_borrow_with_options(pool, &borrow_options, &blocked), UCP_TIMEOUT);
    UCP_EXPECT_TRUE(blocked == nullptr);

    UCP_EXPECT_EQ(ucp_return(pool, held), UCP_OK);
    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_BorrowDefaultDurationUsesPoolConfiguredTimeout) {
    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 1;
    options.borrow_timeout_ms = 1;
    options.reaper_interval_ms = 0;

    ucp_pool* pool = ucp_pool_create(&options);
    UCP_EXPECT_TRUE(pool != nullptr);

    ucp_connection* held = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(pool, &held, 100), UCP_OK);
    UCP_EXPECT_TRUE(held != nullptr);

    ucp_connection* blocked = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(pool, &blocked, UCP_DURATION_DEFAULT), UCP_TIMEOUT);
    UCP_EXPECT_TRUE(blocked == nullptr);

    UCP_EXPECT_EQ(ucp_return(pool, held), UCP_OK);
    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_EndpointRoutingAndEndpointStats_WorkThroughOpaqueHandles) {
    int next_id = 1;
    ucp_endpoint_config endpoints[2];
    ucp_endpoint_config_init(&endpoints[0]);
    endpoints[0].id = "primary";
    endpoints[0].group = "primary";
    endpoints[0].role = UCP_ENDPOINT_WRITE;
    endpoints[0].max_size = 1;
    ucp_endpoint_config_init(&endpoints[1]);
    endpoints[1].id = "replica";
    endpoints[1].group = "replica";
    endpoints[1].region = "us";
    endpoints[1].role = UCP_ENDPOINT_READ;
    endpoints[1].max_size = 1;
    endpoints[1].tags_csv = "fast,readonly";
    endpoints[1].tenant_ids_csv = "tenant-a";

    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 2;
    options.reaper_interval_ms = 0;
    options.endpoint_configs = endpoints;
    options.endpoint_count = 2;
    options.routing = UCP_ROUTING_READ_WRITE_SPLIT;

    ucp_pool* pool = ucp_pool_create(&options);
    UCP_EXPECT_TRUE(pool != nullptr);

    ucp_borrow_options borrow_options;
    ucp_borrow_options_init(&borrow_options);
    borrow_options.timeout_ms = 100;
    borrow_options.intent = UCP_BORROW_READ;
    borrow_options.group_hint = "replica";
    borrow_options.region_hint = "us";
    borrow_options.tenant_id = "tenant-a";
    borrow_options.required_tags_csv = "readonly";

    ucp_connection* connection = nullptr;
    UCP_EXPECT_EQ(ucp_borrow_with_options(pool, &borrow_options, &connection), UCP_OK);
    UCP_EXPECT_TRUE(connection != nullptr);

    size_t endpoint_count = 0;
    UCP_EXPECT_EQ(ucp_pool_get_endpoint_stats(pool, nullptr, 0, &endpoint_count), UCP_OK);
    UCP_EXPECT_EQ(endpoint_count, 2u);

    ucp_endpoint_stats stats[2];
    ucp_endpoint_stats_init(&stats[0]);
    ucp_endpoint_stats_init(&stats[1]);
    UCP_EXPECT_EQ(ucp_pool_get_endpoint_stats(pool, stats, 2, &endpoint_count), UCP_OK);
    for (const auto& stat : stats) {
        UCP_EXPECT_TRUE(stat.id == nullptr);
        UCP_EXPECT_TRUE(stat.group == nullptr);
        UCP_EXPECT_TRUE(stat.role == nullptr);
    }

    ucp_endpoint_stats* allocated_stats = nullptr;
    size_t allocated_count = 0;
    UCP_EXPECT_EQ(ucp_pool_get_endpoint_stats_alloc(pool, &allocated_stats, &allocated_count), UCP_OK);
    UCP_EXPECT_TRUE(allocated_stats != nullptr);
    UCP_EXPECT_EQ(allocated_count, 2u);
    bool saw_active_replica = false;
    for (size_t i = 0; i < allocated_count; ++i) {
        const auto& stat = allocated_stats[i];
        if (stat.id && std::strcmp(stat.id, "replica") == 0) {
            saw_active_replica = stat.active_connections == 1 &&
                stat.group && std::strcmp(stat.group, "replica") == 0 &&
                stat.region && std::strcmp(stat.region, "us") == 0 &&
                stat.role && std::strcmp(stat.role, "read") == 0;
        }
    }
    UCP_EXPECT_TRUE(saw_active_replica);
    ucp_endpoint_stats_free(allocated_stats, allocated_count);
    UCP_EXPECT_TRUE(std::strstr(ucp_pool_dump_diagnostics_json(pool), "\"endpoints\"") != nullptr);

    UCP_EXPECT_EQ(ucp_return(pool, connection), UCP_OK);
    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_FeatureFlagsAndAllocatedStringsUseExplicitFree) {
    const auto flags = ucp_get_feature_flags();
    UCP_EXPECT_TRUE((flags & UCP_FEATURE_STRUCT_SIZE_COMPAT) != 0);
    UCP_EXPECT_TRUE((flags & UCP_FEATURE_ALLOCATED_STRINGS) != 0);
    UCP_EXPECT_TRUE((flags & UCP_FEATURE_DEVICE_ENDPOINT_STATS) == 0);
    UCP_EXPECT_TRUE((flags & UCP_FEATURE_ALLOCATED_ENDPOINT_STATS) != 0);
    UCP_EXPECT_TRUE((flags & UCP_FEATURE_CREATE_EX) != 0);
    UCP_EXPECT_TRUE((flags & UCP_FEATURE_EXTENDED_POOL_OPTIONS) != 0);
    UCP_EXPECT_TRUE((flags & UCP_FEATURE_SIZE_AWARE_INIT) != 0);

    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 1;
    options.reaper_interval_ms = 0;

    ucp_pool* pool = ucp_pool_create(&options);
    UCP_EXPECT_TRUE(pool != nullptr);

    char* json = nullptr;
    UCP_EXPECT_EQ(ucp_pool_dump_json_alloc(pool, &json), UCP_OK);
    UCP_EXPECT_TRUE(json != nullptr);
    UCP_EXPECT_TRUE(std::strstr(json, "\"total_connections\"") != nullptr);
    ucp_string_free(json);

    char* diagnostics = nullptr;
    UCP_EXPECT_EQ(ucp_pool_dump_diagnostics_json_alloc(pool, &diagnostics), UCP_OK);
    UCP_EXPECT_TRUE(diagnostics != nullptr);
    UCP_EXPECT_TRUE(std::strstr(diagnostics, "\"performance\"") != nullptr);
    ucp_string_free(diagnostics);

    UCP_EXPECT_EQ(ucp_pool_resize(pool, 2, 1), UCP_INVALID_ARGUMENT);
    char* last_error = nullptr;
    UCP_EXPECT_EQ(ucp_pool_last_error_alloc(pool, &last_error), UCP_OK);
    UCP_EXPECT_TRUE(last_error != nullptr);
    UCP_EXPECT_TRUE(std::strlen(last_error) > 0);
    ucp_string_free(last_error);

    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_ReturnAndInvalidateRequirePoolHandle) {
    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 2;
    options.reaper_interval_ms = 0;

    ucp_pool* pool = ucp_pool_create(&options);
    UCP_EXPECT_TRUE(pool != nullptr);

    ucp_connection* returned = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(pool, &returned, 100), UCP_OK);
    UCP_EXPECT_EQ(ucp_return(nullptr, returned), UCP_INVALID_ARGUMENT);
    UCP_EXPECT_EQ(ucp_return(pool, returned), UCP_OK);

    ucp_connection* invalidated = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(pool, &invalidated, 100), UCP_OK);
    UCP_EXPECT_EQ(ucp_invalidate(nullptr, invalidated), UCP_INVALID_ARGUMENT);
    UCP_EXPECT_EQ(ucp_invalidate(pool, invalidated), UCP_OK);

    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_ReturnAndInvalidateRejectWrongPoolHandle) {
    int next_a = 1;
    ucp_pool_options options_a;
    ucp_pool_options_init(&options_a);
    options_a.user_data = &next_a;
    options_a.create = create_c_connection;
    options_a.close = close_c_connection;
    options_a.max_size = 1;
    options_a.reaper_interval_ms = 0;

    int next_b = 100;
    ucp_pool_options options_b = options_a;
    options_b.user_data = &next_b;

    ucp_pool* pool_a = ucp_pool_create(&options_a);
    ucp_pool* pool_b = ucp_pool_create(&options_b);
    UCP_EXPECT_TRUE(pool_a != nullptr);
    UCP_EXPECT_TRUE(pool_b != nullptr);

    ucp_connection* returned = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(pool_a, &returned, 100), UCP_OK);
    UCP_EXPECT_EQ(ucp_return(pool_b, returned), UCP_INVALID_ARGUMENT);
    UCP_EXPECT_EQ(ucp_return(pool_a, returned), UCP_OK);

    ucp_connection* invalidated = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(pool_a, &invalidated, 100), UCP_OK);
    UCP_EXPECT_EQ(ucp_invalidate(pool_b, invalidated), UCP_INVALID_ARGUMENT);
    UCP_EXPECT_EQ(ucp_invalidate(pool_a, invalidated), UCP_OK);

    UCP_EXPECT_EQ(ucp_pool_destroy(pool_b), UCP_OK);
    UCP_EXPECT_EQ(ucp_pool_destroy(pool_a), UCP_OK);
}

UCP_TEST(CApi_ConnectionReleaseAndInvalidateWorkAfterPoolDestroy) {
    counted_c_state release_state;
    ucp_pool_options release_options;
    ucp_pool_options_init(&release_options);
    release_options.user_data = &release_state;
    release_options.create = create_counted_c_connection;
    release_options.close = close_counted_c_connection;
    release_options.max_size = 1;
    release_options.reaper_interval_ms = 0;

    ucp_pool* release_pool = ucp_pool_create(&release_options);
    UCP_EXPECT_TRUE(release_pool != nullptr);

    ucp_connection* released = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(release_pool, &released, 100), UCP_OK);
    UCP_EXPECT_TRUE(released != nullptr);
    UCP_EXPECT_EQ(ucp_pool_destroy(release_pool), UCP_OK);
    UCP_EXPECT_EQ(release_state.closed, 0);
    UCP_EXPECT_EQ(ucp_connection_release(released), UCP_OK);
    UCP_EXPECT_EQ(release_state.closed, 1);

    counted_c_state invalidate_state;
    ucp_pool_options invalidate_options = release_options;
    invalidate_options.user_data = &invalidate_state;

    ucp_pool* invalidate_pool = ucp_pool_create(&invalidate_options);
    UCP_EXPECT_TRUE(invalidate_pool != nullptr);

    ucp_connection* invalidated = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(invalidate_pool, &invalidated, 100), UCP_OK);
    UCP_EXPECT_TRUE(invalidated != nullptr);
    UCP_EXPECT_EQ(ucp_pool_destroy(invalidate_pool), UCP_OK);
    UCP_EXPECT_EQ(invalidate_state.closed, 0);
    UCP_EXPECT_EQ(ucp_connection_invalidate(invalidated), UCP_OK);
    UCP_EXPECT_EQ(invalidate_state.closed, 1);

    UCP_EXPECT_EQ(ucp_connection_release(nullptr), UCP_INVALID_ARGUMENT);
    UCP_EXPECT_EQ(ucp_connection_invalidate(nullptr), UCP_INVALID_ARGUMENT);
}

UCP_TEST(CApi_RejectsOverflowDurationValues) {
    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 1;
    options.reaper_interval_ms = 0;
    options.borrow_timeout_ms = UCP_DURATION_DEFAULT - 1;
    UCP_EXPECT_TRUE(ucp_pool_create(&options) == nullptr);

    options.borrow_timeout_ms = UCP_DURATION_DEFAULT;
    ucp_pool* pool = ucp_pool_create(&options);
    UCP_EXPECT_TRUE(pool != nullptr);

    ucp_connection* connection = nullptr;
    UCP_EXPECT_EQ(ucp_borrow_for(pool, &connection, UCP_DURATION_DEFAULT - 1),
                  UCP_INVALID_ARGUMENT);
    UCP_EXPECT_TRUE(connection == nullptr);

    ucp_borrow_options borrow_options;
    ucp_borrow_options_init(&borrow_options);
    borrow_options.timeout_ms = UCP_DURATION_DEFAULT - 1;
    UCP_EXPECT_EQ(ucp_borrow_with_options(pool, &borrow_options, &connection),
                  UCP_INVALID_ARGUMENT);
    UCP_EXPECT_TRUE(connection == nullptr);

    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_CreateExReportsCreationValidationErrorsWithoutPoolHandle) {
    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.borrow_timeout_ms = UCP_DURATION_DEFAULT - 1;

    ucp_pool* pool = nullptr;
    ucp_error_info error;
    ucp_error_info_init(&error);
    UCP_EXPECT_EQ(ucp_pool_create_ex(&options, &pool, &error), UCP_INVALID_ARGUMENT);
    UCP_EXPECT_TRUE(pool == nullptr);
    UCP_EXPECT_EQ(error.status, static_cast<int>(UCP_INVALID_ARGUMENT));
    UCP_EXPECT_TRUE(std::strstr(error.message, "overflow") != nullptr);
    UCP_EXPECT_TRUE(std::strstr(ucp_last_create_error(), "overflow") != nullptr);

    char* allocated_error = nullptr;
    UCP_EXPECT_EQ(ucp_last_create_error_alloc(&allocated_error), UCP_OK);
    UCP_EXPECT_TRUE(allocated_error != nullptr);
    UCP_EXPECT_TRUE(std::strstr(allocated_error, "overflow") != nullptr);
    ucp_string_free(allocated_error);

    options.borrow_timeout_ms = 100;
    UCP_EXPECT_EQ(ucp_pool_create_ex(&options, &pool, &error), UCP_OK);
    UCP_EXPECT_TRUE(pool != nullptr);
    UCP_EXPECT_EQ(std::strcmp(ucp_last_create_error(), ""), 0);
    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_CreateExReportsCreateCallbackFailureAsCreateFailed) {
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.create = create_null_connection;
    options.initial_size = 1;
    options.max_size = 1;
    options.reaper_interval_ms = 0;

    ucp_pool* pool = nullptr;
    ucp_error_info error;
    ucp_error_info_init(&error);
    UCP_EXPECT_EQ(ucp_pool_create_ex(&options, &pool, &error), UCP_CREATE_FAILED);
    UCP_EXPECT_TRUE(pool == nullptr);
    UCP_EXPECT_EQ(error.status, static_cast<int>(UCP_CREATE_FAILED));
    UCP_EXPECT_TRUE(std::strstr(error.message, "connection creation failed") != nullptr);
}

UCP_TEST(CApi_CreateExRejectsInvalidEnumValues) {
    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 1;
    options.reaper_interval_ms = 0;
    options.wait_policy = 999;

    ucp_pool* pool = nullptr;
    ucp_error_info error;
    ucp_error_info_init(&error);
    UCP_EXPECT_EQ(ucp_pool_create_ex(&options, &pool, &error), UCP_INVALID_ARGUMENT);
    UCP_EXPECT_TRUE(pool == nullptr);
    UCP_EXPECT_EQ(error.status, static_cast<int>(UCP_INVALID_ARGUMENT));
    UCP_EXPECT_TRUE(std::strstr(error.message, "invalid wait policy") != nullptr);
}

UCP_TEST(CApi_BorrowWithOptionsRejectsInvalidIntentEnum) {
    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 1;
    options.reaper_interval_ms = 0;

    ucp_pool* pool = ucp_pool_create(&options);
    UCP_EXPECT_TRUE(pool != nullptr);

    ucp_borrow_options borrow_options;
    ucp_borrow_options_init(&borrow_options);
    borrow_options.intent = 999;
    ucp_connection* connection = nullptr;
    UCP_EXPECT_EQ(
        ucp_borrow_with_options(pool, &borrow_options, &connection), UCP_INVALID_ARGUMENT);
    UCP_EXPECT_TRUE(connection == nullptr);

    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_ExtendedPoolOptionsCanDisableStats) {
    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 1;
    options.reaper_interval_ms = 0;
    options.stats_mode = UCP_STATS_DISABLED;
    options.enable_stats = 0;
    options.enable_histograms = 0;

    ucp_pool* pool = nullptr;
    ucp_error_info error;
    ucp_error_info_init(&error);
    UCP_EXPECT_EQ(ucp_pool_create_ex(&options, &pool, &error), UCP_OK);
    UCP_EXPECT_TRUE(pool != nullptr);
    UCP_EXPECT_EQ(error.status, static_cast<int>(UCP_OK));

    ucp_connection* connection = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(pool, &connection, 100), UCP_OK);
    UCP_EXPECT_EQ(ucp_return(pool, connection), UCP_OK);

    ucp_pool_stats stats;
    ucp_pool_stats_init(&stats);
    UCP_EXPECT_EQ(ucp_pool_get_stats(pool, &stats), UCP_OK);
    UCP_EXPECT_EQ(stats.borrowed_total, 0u);
    UCP_EXPECT_EQ(stats.returned_total, 0u);

    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_ExtendedEndpointAndBorrowOptionsRouteHeterogeneousResources) {
    int next_id = 1;
    ucp_endpoint_config endpoints[2];
    ucp_endpoint_config_init(&endpoints[0]);
    endpoints[0].id = "cpu";
    endpoints[0].resource_class = "cpu";
    endpoints[0].capability_tags_csv = "generic";
    endpoints[0].max_size = 1;
    ucp_endpoint_config_init(&endpoints[1]);
    endpoints[1].id = "gpu";
    endpoints[1].resource_class = "gpu";
    endpoints[1].capability_tags_csv = "cuda,fast";
    endpoints[1].device_id = "gpu-0";
    endpoints[1].numa_node = 1;
    endpoints[1].exclusive = 1;
    endpoints[1].max_size = 1;

    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 2;
    options.reaper_interval_ms = 0;
    options.endpoint_configs = endpoints;
    options.endpoint_count = 2;

    ucp_pool* pool = ucp_pool_create(&options);
    UCP_EXPECT_TRUE(pool != nullptr);

    ucp_borrow_options borrow_options;
    ucp_borrow_options_init(&borrow_options);
    borrow_options.timeout_ms = 100;
    borrow_options.resource_class = "gpu";
    borrow_options.required_capabilities_csv = "cuda";
    borrow_options.device_id = "gpu-0";
    borrow_options.numa_node = 1;
    borrow_options.require_exclusive = 1;

    ucp_connection* connection = nullptr;
    UCP_EXPECT_EQ(ucp_borrow_with_options(pool, &borrow_options, &connection), UCP_OK);
    UCP_EXPECT_TRUE(connection != nullptr);

    ucp_endpoint_stats* stats = nullptr;
    size_t count = 0;
    UCP_EXPECT_EQ(ucp_pool_get_endpoint_stats_alloc(pool, &stats, &count), UCP_OK);
    bool saw_gpu_active = false;
    for (size_t i = 0; i < count; ++i) {
        if (stats[i].id && std::strcmp(stats[i].id, "gpu") == 0) {
            saw_gpu_active = stats[i].active_connections == 1 &&
                stats[i].device_id && std::strcmp(stats[i].device_id, "gpu-0") == 0 &&
                stats[i].numa_node == 1 &&
                stats[i].exclusive == 1;
        }
    }
    UCP_EXPECT_TRUE(saw_gpu_active);
    ucp_endpoint_stats_free(stats, count);

    UCP_EXPECT_EQ(ucp_return(pool, connection), UCP_OK);
    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_AllocatedEndpointStatsRemainValidUntilExplicitFree) {
    int next_id = 1;
    ucp_endpoint_config endpoint;
    ucp_endpoint_config_init(&endpoint);
    endpoint.id = "replica";
    endpoint.group = "readers";
    endpoint.region = "us";
    endpoint.role = UCP_ENDPOINT_READ;

    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 1;
    options.reaper_interval_ms = 0;
    options.endpoint_configs = &endpoint;
    options.endpoint_count = 1;

    ucp_pool* pool = ucp_pool_create(&options);
    UCP_EXPECT_TRUE(pool != nullptr);

    ucp_endpoint_stats* stats = nullptr;
    size_t count = 0;
    UCP_EXPECT_EQ(ucp_pool_get_endpoint_stats_alloc(pool, &stats, &count), UCP_OK);
    UCP_EXPECT_TRUE(stats != nullptr);
    UCP_EXPECT_EQ(count, 1u);
    UCP_EXPECT_TRUE(stats[0].id != nullptr);
    UCP_EXPECT_TRUE(stats[0].group != nullptr);
    const std::string id = stats[0].id;
    const std::string group = stats[0].group;

    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
    UCP_EXPECT_EQ(id, std::string("replica"));
    UCP_EXPECT_EQ(group, std::string("readers"));
    ucp_endpoint_stats_free(stats, count);
}

UCP_TEST(CApi_OldStructSizesRemainCompatibleWhenNewFieldsAreAppended) {
    int next_id = 1;
    ucp_pool_options options;
    ucp_pool_options_init(&options);
    options.struct_size = offsetof(ucp_pool_options, endpoint_configs);
    options.user_data = &next_id;
    options.create = create_c_connection;
    options.close = close_c_connection;
    options.max_size = 1;
    options.reaper_interval_ms = 0;

    ucp_pool* pool = ucp_pool_create(&options);
    UCP_EXPECT_TRUE(pool != nullptr);

    ucp_connection* connection = nullptr;
    UCP_EXPECT_EQ(ucp_borrow(pool, &connection, 100), UCP_OK);
    UCP_EXPECT_EQ(ucp_return(pool, connection), UCP_OK);

    size_t endpoint_count = 0;
    UCP_EXPECT_EQ(ucp_pool_get_endpoint_stats(pool, nullptr, 0, &endpoint_count), UCP_OK);
    UCP_EXPECT_EQ(endpoint_count, 1u);

    ucp_endpoint_stats stats;
    ucp_endpoint_stats_init(&stats);
    stats.struct_size = offsetof(ucp_endpoint_stats, device_id);
    UCP_EXPECT_EQ(ucp_pool_get_endpoint_stats(pool, &stats, 1, &endpoint_count), UCP_OK);
    UCP_EXPECT_TRUE(stats.id == nullptr);

    ucp_endpoint_stats extended_stats;
    ucp_endpoint_stats_init(&extended_stats);
    UCP_EXPECT_EQ(ucp_pool_get_endpoint_stats(pool, &extended_stats, 1, &endpoint_count), UCP_OK);
    UCP_EXPECT_TRUE(extended_stats.device_online == 1);
    UCP_EXPECT_TRUE(extended_stats.device_id == nullptr);

    UCP_EXPECT_EQ(ucp_pool_destroy(pool), UCP_OK);
}

UCP_TEST(CApi_InitMacrosUseCallerStructSizeWhileLegacySymbolsPreserveCanary) {
    constexpr std::uint64_t canary = UINT64_C(0x9a7b6c5d4e3f2011);
    constexpr std::size_t pool_prefix = offsetof(ucp_pool_options, wait_policy);
    constexpr std::size_t endpoint_prefix = offsetof(ucp_endpoint_config, stream_capacity);
    constexpr std::size_t borrow_prefix = offsetof(ucp_borrow_options, affinity_key);

    ucp_pool_options full_options;
    ucp_pool_options_init(&full_options);
    UCP_EXPECT_EQ(full_options.struct_size, sizeof(ucp_pool_options));
    UCP_EXPECT_EQ(full_options.close_timeout_policy, UCP_CLOSE_WAIT_FOR_BACKGROUND);
    UCP_EXPECT_EQ(full_options.shadow_borrow_timeout_ms, 1u);
    UCP_EXPECT_TRUE(
        (ucp_get_feature_flags() & UCP_FEATURE_SHADOW_BORROW_TIMEOUT) != 0);
    UCP_EXPECT_TRUE(
        (ucp_get_feature_flags() & UCP_FEATURE_IDLE_ENQUEUE_FAILURE_STATS) != 0);

    alignas(ucp_pool_options) std::array<unsigned char, pool_prefix + sizeof(canary)> pool_bytes{};
    std::memset(pool_bytes.data(), 0xA5, pool_bytes.size());
    std::memcpy(pool_bytes.data() + pool_prefix, &canary, sizeof(canary));
    (ucp_pool_options_init)(reinterpret_cast<ucp_pool_options*>(pool_bytes.data()));
    std::uint64_t observed_canary = 0;
    std::memcpy(&observed_canary, pool_bytes.data() + pool_prefix, sizeof(observed_canary));
    UCP_EXPECT_EQ(observed_canary, canary);
    UCP_EXPECT_EQ(
        reinterpret_cast<ucp_pool_options*>(pool_bytes.data())->struct_size, pool_prefix);

    alignas(ucp_endpoint_config) std::array<unsigned char, endpoint_prefix + sizeof(canary)>
        endpoint_bytes{};
    std::memset(endpoint_bytes.data(), 0xA5, endpoint_bytes.size());
    std::memcpy(endpoint_bytes.data() + endpoint_prefix, &canary, sizeof(canary));
    (ucp_endpoint_config_init)(
        reinterpret_cast<ucp_endpoint_config*>(endpoint_bytes.data()));
    std::memcpy(&observed_canary, endpoint_bytes.data() + endpoint_prefix, sizeof(observed_canary));
    UCP_EXPECT_EQ(observed_canary, canary);
    UCP_EXPECT_EQ(
        reinterpret_cast<ucp_endpoint_config*>(endpoint_bytes.data())->struct_size,
        endpoint_prefix);

    alignas(ucp_borrow_options) std::array<unsigned char, borrow_prefix + sizeof(canary)>
        borrow_bytes{};
    std::memset(borrow_bytes.data(), 0xA5, borrow_bytes.size());
    std::memcpy(borrow_bytes.data() + borrow_prefix, &canary, sizeof(canary));
    (ucp_borrow_options_init)(reinterpret_cast<ucp_borrow_options*>(borrow_bytes.data()));
    std::memcpy(&observed_canary, borrow_bytes.data() + borrow_prefix, sizeof(observed_canary));
    UCP_EXPECT_EQ(observed_canary, canary);
    UCP_EXPECT_EQ(
        reinterpret_cast<ucp_borrow_options*>(borrow_bytes.data())->struct_size,
        borrow_prefix);
}
