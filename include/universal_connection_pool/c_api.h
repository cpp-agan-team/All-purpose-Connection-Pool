#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define UCP_DURATION_DEFAULT UINT64_MAX
#define UCP_ABI_VERSION 1
#define UCP_FEATURE_STRUCT_SIZE_COMPAT UINT64_C(1)
#define UCP_FEATURE_ENDPOINT_ROUTING UINT64_C(2)
#define UCP_FEATURE_BORROW_OPTIONS UINT64_C(4)
#define UCP_FEATURE_ENDPOINT_STATS UINT64_C(8)
#define UCP_FEATURE_ERROR_MESSAGE UINT64_C(16)
#define UCP_FEATURE_ALLOCATED_STRINGS UINT64_C(32)
#define UCP_FEATURE_DEVICE_ENDPOINT_STATS UINT64_C(64)
#define UCP_FEATURE_ALLOCATED_ENDPOINT_STATS UINT64_C(128)
#define UCP_FEATURE_CREATE_EX UINT64_C(256)
#define UCP_FEATURE_EXTENDED_POOL_OPTIONS UINT64_C(512)
#define UCP_FEATURE_SIZE_AWARE_INIT UINT64_C(1024)
#define UCP_FEATURE_POOLLESS_CONNECTION_RELEASE UINT64_C(2048)
#define UCP_FEATURE_SHADOW_BORROW_TIMEOUT UINT64_C(4096)
#define UCP_FEATURE_IDLE_ENQUEUE_FAILURE_STATS UINT64_C(8192)

typedef enum ucp_status {
    UCP_OK = 0,
    UCP_INVALID_ARGUMENT = 1,
    UCP_TIMEOUT = 2,
    UCP_CLOSED = 3,
    UCP_CREATE_FAILED = 4,
    UCP_INTERNAL_ERROR = 5,
    UCP_CANCELLED = 6
} ucp_status;

typedef enum ucp_endpoint_role {
    UCP_ENDPOINT_ANY = 0,
    UCP_ENDPOINT_READ = 1,
    UCP_ENDPOINT_WRITE = 2
} ucp_endpoint_role;

typedef enum ucp_borrow_intent {
    UCP_BORROW_ANY = 0,
    UCP_BORROW_READ = 1,
    UCP_BORROW_WRITE = 2
} ucp_borrow_intent;

typedef enum ucp_routing_policy {
    UCP_ROUTING_SINGLE = 0,
    UCP_ROUTING_ROUND_ROBIN = 1,
    UCP_ROUTING_WEIGHTED = 2,
    UCP_ROUTING_READ_WRITE_SPLIT = 3,
    UCP_ROUTING_CONSISTENT_HASH = 4,
    UCP_ROUTING_LATENCY_AWARE = 5
} ucp_routing_policy;

typedef enum ucp_wait_policy {
    UCP_WAIT_FIFO = 0,
    UCP_WAIT_PRIORITY = 1,
    UCP_WAIT_FAIR = 2
} ucp_wait_policy;

typedef enum ucp_overload_policy {
    UCP_OVERLOAD_TIMEOUT = 0,
    UCP_OVERLOAD_FAIL_FAST = 1,
    UCP_OVERLOAD_BLOCK = 2
} ucp_overload_policy;

typedef enum ucp_stats_mode {
    UCP_STATS_DISABLED = 0,
    UCP_STATS_COUNTERS_ONLY = 1,
    UCP_STATS_FULL = 2
} ucp_stats_mode;

typedef enum ucp_shutdown_policy {
    UCP_SHUTDOWN_GRACEFUL = 0,
    UCP_SHUTDOWN_FORCE = 1
} ucp_shutdown_policy;

typedef enum ucp_close_timeout_policy {
    UCP_CLOSE_WAIT_FOR_BACKGROUND = 0,
    UCP_CLOSE_DETACH_AFTER_TIMEOUT = 1,
    UCP_CLOSE_FALLBACK_SYNC_AFTER_TIMEOUT = 2
} ucp_close_timeout_policy;

typedef enum ucp_latency_fallback_mode {
    UCP_LATENCY_FALLBACK_FAIL_FAST = 0,
    UCP_LATENCY_FALLBACK_SAME_GROUP = 1,
    UCP_LATENCY_FALLBACK_SAME_REGION = 2,
    UCP_LATENCY_FALLBACK_ANY_HEALTHY = 3
} ucp_latency_fallback_mode;

typedef enum ucp_locality_policy {
    UCP_LOCALITY_DISABLED = 0,
    UCP_LOCALITY_PREFER_WARM = 1,
    UCP_LOCALITY_STRICT_AFFINITY = 2
} ucp_locality_policy;

typedef enum ucp_brownout_mode {
    UCP_BROWNOUT_DISABLED = 0,
    UCP_BROWNOUT_REJECT_NEW = 1,
    UCP_BROWNOUT_SHED_LOW_PRIORITY = 2
} ucp_brownout_mode;

typedef void* (*ucp_create_fn)(void* user_data);
typedef int (*ucp_reset_fn)(void* connection, void* user_data);
typedef void (*ucp_close_fn)(void* connection, void* user_data);
typedef int (*ucp_check_fn)(void* connection, void* user_data);

typedef struct ucp_endpoint_config {
    size_t struct_size;
    const char* id;
    const char* group;
    const char* region;
    int role;
    size_t weight;
    size_t max_size;
    const char* tags_csv;
    const char* tenant_ids_csv;
    size_t stream_capacity;
    const char* resource_class;
    const char* capability_tags_csv;
    const char* fallback_chain_csv;
    const char* device_id;
    int numa_node;
    int exclusive;
} ucp_endpoint_config;

typedef struct ucp_pool_options {
    size_t struct_size;
    size_t min_size;
    size_t max_size;
    size_t initial_size;
    size_t max_pending_waiters;
    uint64_t borrow_timeout_ms;
    uint64_t idle_timeout_ms;
    uint64_t max_lifetime_ms;
    uint64_t reaper_interval_ms;
    int reset_on_return;
    int validate_on_borrow;
    int validate_on_return;
    void* user_data;
    ucp_create_fn create;
    ucp_reset_fn reset;
    ucp_close_fn close;
    ucp_check_fn check;
    const ucp_endpoint_config* endpoint_configs;
    size_t endpoint_count;
    int routing;
    size_t max_active_per_tenant;
    int wait_policy;
    int overload_policy;
    int stats_mode;
    int enable_stats;
    int enable_histograms;
    int enable_leak_detection;
    int shutdown_policy;
    uint64_t close_timeout_ms;
    int close_timeout_policy;
    size_t create_rate_limit_per_second;
    size_t max_orphaned_creates;
    uint64_t health_check_interval_ms;
    uint64_t leak_detection_threshold_ms;
    double latency_ewma_alpha;
    double latency_error_penalty;
    double latency_inflight_penalty;
    uint64_t latency_cold_start_ms;
    int latency_fallback;
    int locality_policy;
    uint64_t locality_warm_score_ttl_ms;
    int brownout_mode;
    int brownout_shed_below_priority;
    int retry_enabled;
    size_t retry_max_retries_per_window;
    uint64_t retry_window_ms;
    int recovery_enabled;
    size_t recovery_max_concurrent_probes;
    uint64_t shadow_borrow_timeout_ms;
} ucp_pool_options;

typedef struct ucp_error_info {
    size_t struct_size;
    int status;
    char message[256];
} ucp_error_info;

typedef struct ucp_borrow_options {
    size_t struct_size;
    uint64_t timeout_ms;
    int intent;
    const char* endpoint_hint;
    const char* route_hint;
    const char* group_hint;
    const char* region_hint;
    const char* tenant_id;
    const char* shard_key;
    const char* tag;
    const char* required_tags_csv;
    const char* attach_tags_csv;
    const char* pin_token;
    size_t hash_key;
    int priority;
    const char* affinity_key;
    const char* resource_class;
    const char* required_capabilities_csv;
    const char* excluded_endpoint_ids_csv;
    const char* device_id;
    int numa_node;
    const char* workload_tag;
    int require_exclusive;
} ucp_borrow_options;

typedef struct ucp_pool_stats {
    size_t struct_size;
    uint64_t total_connections;
    uint64_t idle_connections;
    uint64_t active_connections;
    uint64_t creating_connections;
    uint64_t waiting_requests;
    uint64_t borrowed_total;
    uint64_t returned_total;
    uint64_t invalidated_total;
    uint64_t borrow_timeout_total;
    uint64_t borrow_cancelled_total;
    uint64_t create_failure_total;
    uint64_t reset_failure_total;
    uint64_t health_failure_total;
    uint64_t retired_total;
    uint64_t close_timeout_total;
    uint64_t idle_enqueue_failure_total;
    uint64_t tenant_quota_reject_total;
} ucp_pool_stats;

typedef struct ucp_endpoint_stats {
    size_t struct_size;
    const char* id;
    const char* group;
    const char* region;
    const char* role;
    uint64_t total_connections;
    uint64_t idle_connections;
    uint64_t active_connections;
    uint64_t creating_connections;
    uint64_t checking_connections;
    uint64_t create_failure_total;
    uint64_t health_failure_total;
    int circuit_open;
    uint64_t circuit_open_remaining_ms;
    const char* device_id;
    int numa_node;
    int device_online;
    int exclusive;
} ucp_endpoint_stats;

typedef struct ucp_pool ucp_pool;
typedef struct ucp_connection ucp_connection;

void ucp_pool_options_init(ucp_pool_options* options);
void ucp_pool_options_init_s(ucp_pool_options* options, size_t struct_size);
void ucp_endpoint_config_init(ucp_endpoint_config* endpoint);
void ucp_endpoint_config_init_s(ucp_endpoint_config* endpoint, size_t struct_size);
void ucp_borrow_options_init(ucp_borrow_options* options);
void ucp_borrow_options_init_s(ucp_borrow_options* options, size_t struct_size);
void ucp_pool_stats_init(ucp_pool_stats* stats);
void ucp_pool_stats_init_s(ucp_pool_stats* stats, size_t struct_size);
void ucp_endpoint_stats_init(ucp_endpoint_stats* stats);
void ucp_endpoint_stats_init_s(ucp_endpoint_stats* stats, size_t struct_size);
void ucp_error_info_init(ucp_error_info* error);
void ucp_error_info_init_s(ucp_error_info* error, size_t struct_size);
uint32_t ucp_get_abi_version(void);
uint64_t ucp_get_feature_flags(void);

#ifndef UCP_DISABLE_INIT_SIZE_MACROS
#define ucp_pool_options_init(options) ucp_pool_options_init_s((options), sizeof(*(options)))
#define ucp_endpoint_config_init(endpoint) \
    ucp_endpoint_config_init_s((endpoint), sizeof(*(endpoint)))
#define ucp_borrow_options_init(options) ucp_borrow_options_init_s((options), sizeof(*(options)))
#define ucp_pool_stats_init(stats) ucp_pool_stats_init_s((stats), sizeof(*(stats)))
#define ucp_endpoint_stats_init(stats) ucp_endpoint_stats_init_s((stats), sizeof(*(stats)))
#define ucp_error_info_init(error) ucp_error_info_init_s((error), sizeof(*(error)))
#endif

ucp_pool* ucp_pool_create(const ucp_pool_options* options);
ucp_status ucp_pool_create_ex(
    const ucp_pool_options* options,
    ucp_pool** out_pool,
    ucp_error_info* error);
ucp_status ucp_pool_destroy(ucp_pool* pool);
ucp_status ucp_pool_warmup(ucp_pool* pool);
ucp_status ucp_pool_resize(ucp_pool* pool, size_t min_size, size_t max_size);

ucp_status ucp_borrow(ucp_pool* pool, ucp_connection** out_connection, uint64_t timeout_ms);
ucp_status ucp_try_borrow(ucp_pool* pool, ucp_connection** out_connection);
ucp_status ucp_borrow_for(ucp_pool* pool, ucp_connection** out_connection, uint64_t timeout_ms);
ucp_status ucp_borrow_with_options(
    ucp_pool* pool,
    const ucp_borrow_options* options,
    ucp_connection** out_connection);
void* ucp_connection_get(ucp_connection* connection);
ucp_status ucp_return(ucp_pool* pool, ucp_connection* connection);
ucp_status ucp_invalidate(ucp_pool* pool, ucp_connection* connection);
ucp_status ucp_connection_release(ucp_connection* connection);
ucp_status ucp_connection_invalidate(ucp_connection* connection);

ucp_status ucp_pool_get_stats(ucp_pool* pool, ucp_pool_stats* stats);
ucp_status ucp_pool_get_endpoint_stats(
    ucp_pool* pool,
    ucp_endpoint_stats* stats,
    size_t capacity,
    size_t* out_count);
/* Non-alloc endpoint stats fill numeric fields only. Use the alloc API for strings. */
ucp_status ucp_pool_get_endpoint_stats_alloc(
    ucp_pool* pool,
    ucp_endpoint_stats** out_stats,
    size_t* out_count);
void ucp_endpoint_stats_free(ucp_endpoint_stats* stats, size_t count);
const char* ucp_pool_dump_json(ucp_pool* pool);
const char* ucp_pool_dump_diagnostics_json(ucp_pool* pool);
const char* ucp_status_message(ucp_status status);
const char* ucp_error_message(ucp_status status);
const char* ucp_last_create_error(void);
const char* ucp_pool_last_error(ucp_pool* pool);
ucp_status ucp_pool_dump_json_alloc(ucp_pool* pool, char** out_json);
ucp_status ucp_pool_dump_diagnostics_json_alloc(ucp_pool* pool, char** out_json);
ucp_status ucp_last_create_error_alloc(char** out_error);
ucp_status ucp_pool_last_error_alloc(ucp_pool* pool, char** out_error);
void ucp_string_free(char* value);

#ifdef __cplusplus
}
#endif
