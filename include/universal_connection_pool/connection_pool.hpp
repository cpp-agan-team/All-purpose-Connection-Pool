#pragma once

#include "universal_connection_pool/advisor.hpp"
#include "universal_connection_pool/borrowed_connection.hpp"
#include "universal_connection_pool/detail/format.hpp"
#include "universal_connection_pool/endpoint.hpp"
#include "universal_connection_pool/errors.hpp"
#include "universal_connection_pool/factory.hpp"
#include "universal_connection_pool/health_check.hpp"
#include "universal_connection_pool/options.hpp"
#include "universal_connection_pool/stats.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <exception>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <sstream>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace ucp {

namespace detail {

template <class T>
struct connection_record {
    template <class U>
    connection_record(std::uint64_t record_id, U&& value, endpoint_config endpoint_config)
        : id(record_id),
          connection(std::forward<U>(value)),
          endpoint(std::move(endpoint_config)),
          created_at(std::chrono::steady_clock::now()),
          last_used_at(created_at),
          tags(endpoint.tags) {}

    std::uint64_t id = 0;
    T connection;
    endpoint_config endpoint;
    connection_state state = connection_state::idle;
    std::chrono::steady_clock::time_point created_at;
    std::chrono::steady_clock::time_point last_used_at;
    std::chrono::steady_clock::time_point borrowed_at;
    std::size_t reuse_count = 0;
    bool leak_reported = false;
    std::atomic<bool> force_invalidated{false};
    std::size_t active_streams = 0;
    bool stream_draining = false;
    resource_cleanliness protocol_state = resource_cleanliness::clean;
    std::string credential_generation;
    std::chrono::system_clock::time_point credential_expires_at{};
    bool credential_draining = false;
    bool credential_drain_counted = false;
    bool credential_force_counted = false;
    std::chrono::steady_clock::time_point credential_force_retire_at{};
    std::uint64_t lease_generation = 0;
    bool invalidated_event_fired = false;
    std::vector<std::string> tags;
    std::vector<std::string> runtime_tags;
    std::string tenant_id;
    std::string pin_token;
    std::string affinity_key;
    std::chrono::steady_clock::time_point affinity_touched_at{};
    std::uint64_t warm_reuse_count = 0;
    std::unordered_map<std::string, std::uint64_t> active_stream_tenants;
    std::string stream_reuse_tenant_id;
};

template <class T>
class pool_state : public std::enable_shared_from_this<pool_state<T>> {
public:
    pool_state(connection_factory<T> factory,
               health_checker<T> checker,
               pool_options options)
        : factory_(std::move(factory)),
          checker_(std::move(checker)),
          options_(std::move(options)) {
        apply_performance_profile();
        validate_factory();
        bool allow_empty_endpoints = false;
        if (options_.endpoint_provider_source) {
            auto update = options_.endpoint_provider_source->snapshot();
            options_.endpoints = std::move(update.endpoints);
            topology_version_ = std::move(update.version);
            allow_empty_endpoints = true;
        }
        if (options_.endpoints.empty() && !allow_empty_endpoints) {
            options_.endpoints.push_back(endpoint_config{});
        }
        ucp::validate_options(options_, allow_empty_endpoints);
        initialize_endpoints(allow_empty_endpoints);
        initialize_tenant_policies();
        initialize_histograms();
        initialize_security_context();
        if (options_.reaper_interval.count() > 0) {
            reaper_thread_ = std::thread([this] { reaper_loop(); });
        }
    }

    ~pool_state() {
        close();
    }

    pool_state(const pool_state&) = delete;
    pool_state& operator=(const pool_state&) = delete;

    void warmup() {
        const auto target = std::max(options_.min_size, options_.initial_size);
        warmup_to(target);
    }

    void warmup_to(std::size_t target) {
        while (true) {
            endpoint_config endpoint;
            clock::time_point rate_limited_until{};
            {
                std::unique_lock<std::mutex> lock(mutex_);
                throw_if_closed_locked();
                const auto total = total_connections_with_orphans_locked();
                if (total >= target || total >= options_.max_size) {
                    break;
                }
                const auto now = clock::now();
                if (!create_rate_available_locked(now)) {
                    rate_limited_until = next_create_rate_time_locked(now);
                } else {
                    auto selected = select_endpoint_for_create_locked(borrow_options{}, now);
                    if (!selected) {
                        break;
                    }
                    endpoint = *selected;
                    begin_creating_locked(endpoint.id, now);
                }
            }

            if (rate_limited_until != clock::time_point{}) {
                std::this_thread::sleep_until(rate_limited_until);
                continue;
            }

            std::shared_ptr<connection_record<T>> record;
            bool creating_finished = false;
            bool idle_inserted = false;
            bool close_created = false;
            try {
                record = create_record(endpoint);
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    finish_creating_locked(endpoint.id);
                    creating_finished = true;
                    record_endpoint_success_locked(endpoint.id);
                    if (closed_ || endpoint_unavailable_locked(endpoint.id) ||
                        record_endpoint_metadata_obsolete_locked(*record) ||
                        record_endpoint_over_capacity_locked(*record) ||
                        record_credentials_obsolete_locked(*record)) {
                        if (!closed_) {
                            if (record_credentials_obsolete_locked(*record)) {
                                increment_stat_locked(&pool_stats::credential_drained_total);
                            }
                            increment_stat_locked(&pool_stats::retired_total);
                        }
                        close_created = true;
                    } else {
                        auto runtime = endpoint_runtime_.find(endpoint.id);
                        if (runtime == endpoint_runtime_.end()) {
                            record->state = connection_state::retired;
                            increment_stat_locked(&pool_stats::retired_total);
                            close_created = true;
                        } else {
                            record->state = connection_state::idle;
                            push_idle_record_locked(record);
                            idle_inserted = true;
                            ++runtime->second.idle_connections;
                        }
                    }
                }
                if (close_created) {
                    close_record(record);
                    cv_.notify_all();
                    break;
                }
            } catch (...) {
                const bool close_created_record = static_cast<bool>(record);
                {
                    std::unique_lock<std::mutex> lock(mutex_);
                    if (!creating_finished) {
                        finish_creating_locked(endpoint.id);
                    }
                    if (idle_inserted) {
                        auto idle = std::find(idle_.begin(), idle_.end(), record);
                        if (idle != idle_.end()) {
                            erase_idle_at_locked(idle);
                        }
                        auto runtime = endpoint_runtime_.find(endpoint.id);
                        if (runtime != endpoint_runtime_.end() &&
                            runtime->second.idle_connections > 0) {
                            --runtime->second.idle_connections;
                        }
                    }
                    if (close_created_record) {
                        record->state = connection_state::retired;
                        increment_stat_locked(&pool_stats::retired_total);
                    } else {
                        record_create_failure_locked(endpoint.id);
                    }
                    cv_.notify_all();
                }
                if (close_created_record) {
                    close_record(record);
                }
                throw;
            }
            cv_.notify_all();
        }
    }

    borrowed_connection<T> borrow(const borrow_options& options = {}) {
        overload_policy overload;
        std::chrono::milliseconds timeout;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            overload = options_.overload;
            timeout = options_.borrow_timeout;
        }
        if (overload == overload_policy::block) {
            auto result = acquire(std::chrono::steady_clock::time_point::max(), true, options, std::stop_token{});
            if (!result) {
                throw borrow_timeout();
            }
            return std::move(*result);
        }
        auto result = borrow_for(timeout, options);
        if (!result) {
            throw borrow_timeout();
        }
        return std::move(*result);
    }

    borrowed_connection<T> borrow(borrow_options_view options) {
        return borrow(materialize_borrow_options(options));
    }

    borrowed_connection<T> borrow_fast(borrow_options_view options) {
        return borrow(options);
    }

    std::optional<borrowed_connection<T>> try_borrow(const borrow_options& options = {}) {
        return acquire(std::chrono::steady_clock::time_point{}, false, options, std::stop_token{});
    }

    std::optional<borrowed_connection<T>> try_borrow(borrow_options_view options) {
        return try_borrow(materialize_borrow_options(options));
    }

    std::optional<borrowed_connection<T>> try_borrow_fast(borrow_options_view options) {
        return try_borrow(options);
    }

    std::optional<borrowed_connection<T>> borrow_for(std::chrono::milliseconds timeout,
                                                     const borrow_options& options = {}) {
        const auto deadline = deadline_after(timeout);
        return acquire(deadline, true, options, std::stop_token{});
    }

    std::optional<borrowed_connection<T>> borrow_for(std::chrono::milliseconds timeout,
                                                     borrow_options_view options) {
        return borrow_for(timeout, materialize_borrow_options(options));
    }

    std::optional<borrowed_connection<T>> borrow_for(std::chrono::milliseconds timeout,
                                                     std::stop_token stop_token,
                                                     const borrow_options& options = {}) {
        const auto deadline = deadline_after(timeout);
        return acquire(deadline, true, options, stop_token);
    }

    std::optional<borrowed_connection<T>> borrow_for(std::chrono::milliseconds timeout,
                                                     std::stop_token stop_token,
                                                     borrow_options_view options) {
        return borrow_for(timeout, stop_token, materialize_borrow_options(options));
    }

    std::optional<borrowed_connection<T>> borrow_until(std::chrono::steady_clock::time_point deadline,
                                                       std::stop_token stop_token,
                                                       const borrow_options& options = {}) {
        return acquire(deadline, true, options, stop_token);
    }

    std::optional<borrowed_connection<T>> borrow_until(std::chrono::steady_clock::time_point deadline,
                                                       std::stop_token stop_token,
                                                       borrow_options_view options) {
        return borrow_until(deadline, stop_token, materialize_borrow_options(options));
    }

    std::future<borrowed_connection<T>> borrow_async(const borrow_options& options = {}) {
        auto self = this->shared_from_this();
        if (!options_.async_executor) {
            return std::async(std::launch::async, [self, options] {
                return self->borrow(options);
            });
        }
        auto promise = std::make_shared<std::promise<borrowed_connection<T>>>();
        auto future = promise->get_future();
        try {
            options_.async_executor([self, options, promise] {
                try {
                    promise->set_value(self->borrow(options));
                } catch (...) {
                    promise->set_exception(std::current_exception());
                }
            });
        } catch (...) {
            promise->set_exception(std::current_exception());
        }
        return future;
    }

    std::future<borrowed_connection<T>> borrow_async(borrow_options_view options) {
        return borrow_async(materialize_borrow_options(options));
    }

    shadow_connection<T> shadow_borrow(const borrow_options& primary_options,
                                       borrow_options shadow_options = {}) {
        auto primary = borrow(primary_options);
        const auto primary_endpoint_id = primary.record_
            ? primary.record_->endpoint.id
            : std::string{};
        prepare_shadow_options(primary_options, primary_endpoint_id, shadow_options);
        std::optional<borrowed_connection<T>> shadow;
        std::chrono::milliseconds shadow_timeout;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            shadow_timeout = options_.shadow_borrow_timeout;
        }
        try {
            shadow = borrow_for(shadow_timeout, shadow_options);
        } catch (...) {
            shadow.reset();
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (shadow) {
                increment_stat_locked(&pool_stats::shadow_borrow_total);
            } else {
                increment_stat_locked(&pool_stats::shadow_borrow_miss_total);
            }
        }
        return shadow_connection<T>(std::move(primary), std::move(shadow));
    }

    stream_lease<T> borrow_stream(const borrow_options& options = {}) {
        overload_policy overload;
        std::chrono::milliseconds timeout;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            overload = options_.overload;
            timeout = options_.borrow_timeout;
        }
        if (overload == overload_policy::block) {
            auto result = acquire_stream(std::chrono::steady_clock::time_point::max(),
                                         true,
                                         options,
                                         std::stop_token{});
            if (!result) {
                throw borrow_timeout();
            }
            return std::move(*result);
        }
        auto result = borrow_stream_for(timeout, options);
        if (!result) {
            throw borrow_timeout();
        }
        return std::move(*result);
    }

    std::optional<stream_lease<T>> try_borrow_stream(const borrow_options& options = {}) {
        return acquire_stream(std::chrono::steady_clock::time_point{}, false, options, std::stop_token{});
    }

    std::optional<stream_lease<T>> borrow_stream_for(std::chrono::milliseconds timeout,
                                                     const borrow_options& options = {}) {
        const auto deadline = deadline_after(timeout);
        return acquire_stream(deadline, true, options, std::stop_token{});
    }

    std::optional<stream_lease<T>> borrow_stream_for(std::chrono::milliseconds timeout,
                                                     std::stop_token stop_token,
                                                     const borrow_options& options = {}) {
        const auto deadline = deadline_after(timeout);
        return acquire_stream(deadline, true, options, stop_token);
    }

    std::optional<stream_lease<T>> borrow_stream_until(
        std::chrono::steady_clock::time_point deadline,
        std::stop_token stop_token,
        const borrow_options& options = {}) {
        return acquire_stream(deadline, true, options, stop_token);
    }

    std::future<stream_lease<T>> borrow_stream_async(const borrow_options& options = {}) {
        auto self = this->shared_from_this();
        if (!options_.async_executor) {
            return std::async(std::launch::async, [self, options] {
                return self->borrow_stream(options);
            });
        }
        auto promise = std::make_shared<std::promise<stream_lease<T>>>();
        auto future = promise->get_future();
        try {
            options_.async_executor([self, options, promise] {
                try {
                    promise->set_value(self->borrow_stream(options));
                } catch (...) {
                    promise->set_exception(std::current_exception());
                }
            });
        } catch (...) {
            promise->set_exception(std::current_exception());
        }
        return future;
    }

    void resize(pool_resize_options resize_options) {
        if (resize_options.max_size == 0 || resize_options.min_size > resize_options.max_size) {
            throw invalid_pool_options("resize requires 0 <= min_size <= max_size and max_size > 0");
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            options_.min_size = resize_options.min_size;
            options_.max_size = resize_options.max_size;
        }
        cv_.notify_all();
        warmup_to(resize_options.min_size);
        reap_idle();
    }

    void update_endpoints(endpoint_update update) {
        std::vector<std::shared_ptr<connection_record<T>>> to_close;
        bool should_warmup = false;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            throw_if_closed_locked();
            auto next_endpoints = merge_endpoint_update_locked(update);
            validate_endpoint_configs(next_endpoints, true);
            std::unordered_set<std::string> active_ids;
            active_ids.reserve(next_endpoints.size());
            for (const auto& endpoint : next_endpoints) {
                active_ids.insert(endpoint.id);
            }
            for (auto& [id, runtime] : endpoint_runtime_) {
                if (active_ids.find(id) == active_ids.end()) {
                    runtime.draining = true;
                    retire_records_for_endpoint_config_change_locked(id, to_close);
                }
            }
            for (const auto& endpoint : next_endpoints) {
                auto found = endpoint_runtime_.find(endpoint.id);
                if (found == endpoint_runtime_.end()) {
                    endpoint_runtime runtime;
                    runtime.config = endpoint;
                    endpoint_runtime_.emplace(endpoint.id, std::move(runtime));
                    should_warmup = true;
                    continue;
                }
                if (found->second.draining) {
                    should_warmup = true;
                }
                if (endpoint_reuse_metadata_changed(found->second.config, endpoint)) {
                    retire_records_for_endpoint_config_change_locked(endpoint.id, to_close);
                    should_warmup = true;
                }
                if (endpoint_capacity_shrunk(found->second.config, endpoint)) {
                    retire_excess_records_for_endpoint_capacity_locked(endpoint, to_close);
                }
                found->second.config = endpoint;
                found->second.draining = false;
            }
            options_.endpoints = std::move(next_endpoints);
            topology_version_ = std::move(update.version);
            retire_unavailable_idle_locked(to_close);
        }
        for (auto& record : to_close) {
            close_record(record);
        }
        cv_.notify_all();
        if (should_warmup && options_.topology.prewarm_new_endpoints) {
            warmup_to(options_.min_size);
        }
    }

    void update_endpoints(std::vector<endpoint_config> endpoints) {
        endpoint_update update;
        update.endpoints = std::move(endpoints);
        update.full_snapshot = true;
        update_endpoints(std::move(update));
    }

    void update_from_provider() {
        auto provider = options_.endpoint_provider_source;
        if (!provider) {
            throw invalid_pool_options("endpoint_provider_source is not configured");
        }
        update_endpoints(provider->snapshot());
    }

    void update_from_provider(endpoint_provider& provider) {
        update_endpoints(provider.snapshot());
    }

    void apply_policy_update(policy_snapshot snapshot) {
        bool should_warmup = false;
        bool should_reap = false;
        std::size_t warmup_target = 0;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            throw_if_closed_locked();

            auto projected = options_;
            apply_policy_snapshot_to_options(snapshot, projected);
            normalize_policy_options(projected);
            validate_hot_policy_options(projected);

            const auto previous_max_size = options_.max_size;
            const bool histograms_changed =
                options_.enable_histograms != projected.enable_histograms ||
                options_.statistics != projected.statistics ||
                options_.performance.metrics_sampling.wait_time_histogram_sample_rate !=
                    projected.performance.metrics_sampling.wait_time_histogram_sample_rate;

            options_.min_size = projected.min_size;
            options_.max_size = projected.max_size;
            options_.max_pending_waiters = projected.max_pending_waiters;
            options_.borrow_timeout = projected.borrow_timeout;
            options_.routing = projected.routing;
            options_.latency_routing = projected.latency_routing;
            options_.performance = projected.performance;
            options_.enable_stats = projected.enable_stats;
            options_.statistics = projected.statistics;
            options_.enable_histograms = projected.enable_histograms;
            options_.feature_gates = std::move(projected.feature_gates);
            options_.policy_generation = std::move(projected.policy_generation);
            if (snapshot.replace_tenant_quotas) {
                options_.tenant_quotas = std::move(projected.tenant_quotas);
                rebuild_tenant_policies_locked(true);
            }
            if (histograms_changed) {
                initialize_histograms();
            }

            warmup_target = options_.min_size;
            should_warmup = total_connections_locked() < options_.min_size;
            should_reap = options_.max_size < previous_max_size;
        }
        cv_.notify_all();
        if (should_warmup) {
            warmup_to(warmup_target);
        }
        if (should_reap) {
            reap_idle();
        }
    }

    void update_policy_from_provider() {
        std::shared_ptr<policy_provider> provider;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            provider = options_.policy_provider_source;
        }
        if (!provider) {
            throw invalid_pool_options("policy_provider_source is not configured");
        }
        apply_policy_update(provider->snapshot());
    }

    void update_policy_from_provider(policy_provider& provider) {
        apply_policy_update(provider.snapshot());
    }

    void drain_endpoint(std::string endpoint_id) {
        std::vector<std::shared_ptr<connection_record<T>>> to_close;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            throw_if_closed_locked();
            mark_endpoint_draining_locked(endpoint_id);
            retire_unavailable_idle_locked(to_close);
        }
        for (auto& record : to_close) {
            close_record(record);
        }
        cv_.notify_all();
    }

    bool drain_endpoint_until(std::string endpoint_id, std::chrono::steady_clock::time_point deadline) {
        drain_endpoint(endpoint_id);
        std::unique_lock<std::mutex> lock(mutex_);
        return cv_.wait_until(lock, deadline, [&] {
            return endpoint_total_connections_locked(endpoint_id) == 0;
        });
    }

    bool drain_endpoint(std::string endpoint_id, std::chrono::steady_clock::time_point deadline) {
        return drain_endpoint_until(std::move(endpoint_id), deadline);
    }

    bool drain_endpoint_for(std::string endpoint_id, std::chrono::milliseconds timeout) {
        return drain_endpoint_until(std::move(endpoint_id), deadline_after(timeout));
    }

    void record_endpoint_latency(const std::string& endpoint_id,
                                 std::chrono::milliseconds latency,
                                 bool success = true) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto& runtime = endpoint_runtime_locked(endpoint_id);
        observe_endpoint_latency_locked(runtime, latency);
        if (success) {
            increment_u64_saturated(runtime.route_success_total);
            record_endpoint_success_locked(endpoint_id);
        } else {
            increment_u64_saturated(runtime.route_failure_total);
            record_endpoint_failure_locked(runtime);
        }
    }

    void observe_endpoint_latency(const std::string& endpoint_id,
                                  std::chrono::milliseconds latency) {
        std::lock_guard<std::mutex> lock(mutex_);
        auto& runtime = endpoint_runtime_locked(endpoint_id);
        observe_endpoint_latency_locked(runtime, latency);
    }

    void record_tenant_result(const std::string& tenant_id, bool success = true) {
        if (tenant_id.empty()) {
            return;
        }
        prefetch_tenant_policy(tenant_id);
        std::lock_guard<std::mutex> lock(mutex_);
        auto* runtime = ensure_tenant_runtime_locked(tenant_id);
        if (!runtime) {
            return;
        }
        if (success) {
            ++runtime->success_total;
            runtime->consecutive_failures = 0;
            runtime->circuit_open_until = clock::time_point{};
            return;
        }
        ++runtime->failure_total;
        if (runtime->quota.circuit_breaker_failure_threshold == 0) {
            return;
        }
        ++runtime->consecutive_failures;
        if (runtime->consecutive_failures >= runtime->quota.circuit_breaker_failure_threshold) {
            runtime->circuit_open_until = ::ucp::detail::saturated_time_add<clock>(
                clock::now(), runtime->quota.circuit_breaker_open_interval);
        }
    }

    void rotate_credentials() {
        std::shared_ptr<credential_provider> provider;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            throw_if_closed_locked();
            provider = options_.credential_provider_source;
        }
        if (!provider) {
            throw invalid_pool_options("credential_provider_source is required for rotate_credentials()");
        }
        rotate_credentials(provider->current());
    }

    void rotate_credentials(credential_snapshot snapshot) {
        apply_credential_rotation(make_security_context(std::move(snapshot)));
    }

    void close() noexcept {
        std::deque<std::shared_ptr<connection_record<T>>> to_close;
        std::vector<connection_event> invalidated_events;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const bool was_closed = closed_;
            closed_ = true;
            stop_reaper_ = true;
            if (!was_closed) {
                if (options_.shutdown == shutdown_policy::force) {
                    try {
                        invalidated_events.reserve(active_records_.size());
                    } catch (...) {
                    }
                    for (auto& [id, record] : active_records_) {
                        (void)id;
                        record->force_invalidated.store(true, std::memory_order_release);
                        append_invalidated_event_locked(record, invalidated_events);
                    }
                }
                to_close.swap(idle_);
                clear_idle_index_locked();
                for (auto& record : to_close) {
                    if (!record) {
                        continue;
                    }
                    auto runtime = endpoint_runtime_.find(record->endpoint.id);
                    if (runtime != endpoint_runtime_.end() &&
                        runtime->second.idle_connections > 0) {
                        --runtime->second.idle_connections;
                    }
                    record->state = connection_state::closing;
                }
            }
        }
        cv_.notify_all();
        for (auto& record : to_close) {
            close_record(record);
        }
        for (const auto& event : invalidated_events) {
            fire_connection_invalidated(event);
        }
        join_reaper_if_possible();
        wait_for_background_work_if_possible();
    }

    pool_stats snapshot() const {
        std::lock_guard<std::mutex> lock(mutex_);
        auto copy = stats_;
        copy.idle_connections = idle_.size();
        copy.active_connections = active_connections_;
        copy.active_streams = active_streams_;
        copy.creating_connections = creating_connections_;
        copy.checking_connections = checking_connections_;
        copy.waiting_requests = waiting_requests_;
        copy.total_connections = total_connections_locked();
        copy.metrics_label = options_.metrics_label;
        copy.topology_version = topology_version_;
        copy.current_credential_generation =
            credential_generation_for_dump_locked(current_security_context_.credential_generation);
        copy.policy_generation = options_.policy_generation;
        copy.feature_gates.clear();
        copy.feature_gates.reserve(options_.feature_gates.size());
        for (const auto& gate : options_.feature_gates) {
            copy.feature_gates.push_back(feature_gate_stats{gate.name, gate.enabled});
        }
        copy.endpoints.clear();
        copy.endpoints.reserve(std::max(options_.endpoints.size(), endpoint_runtime_.size()));
        std::unordered_set<std::string> seen;
        const auto now = clock::now();
        const auto append_endpoint = [&](const endpoint_config& endpoint, bool configured) {
            auto stat = endpoint_stats{};
            stat.id = endpoint.id;
            stat.group = endpoint.group;
            stat.region = endpoint.region;
            stat.role = endpoint_role_name(endpoint.role);
            stat.resource_class = endpoint.resource_class;
            stat.capability_tags = endpoint.capability_tags;
            stat.fallback_chain = endpoint.fallback_chain;
            stat.primary_compatible = endpoint.compatibility.allow_primary;
            stat.shadow_compatible = endpoint.compatibility.allow_shadow;
            stat.device_id = endpoint.device.device_id;
            stat.numa_node = endpoint.device.numa_node;
            stat.device_online = endpoint.device.online;
            stat.exclusive = endpoint.exclusivity == exclusive_resource_policy::exclusive;
            const auto found = endpoint_runtime_.find(endpoint.id);
            if (found != endpoint_runtime_.end()) {
                const auto& runtime = found->second;
                stat.draining = runtime.draining;
                stat.available = configured && !runtime.draining && endpoint.device.online;
                stat.active_connections = runtime.active_connections;
                stat.active_streams = runtime.active_streams;
                stat.idle_connections = runtime.idle_connections;
                stat.creating_connections = runtime.creating_connections;
                stat.checking_connections = runtime.checking_connections;
                stat.total_connections = endpoint_total_connections_locked(runtime);
                stat.create_failure_total = runtime.create_failure_total;
                stat.health_failure_total = runtime.health_failure_total;
                stat.ewma_latency_ms = runtime.latency_sample_count == 0
                    ? static_cast<double>(options_.latency_routing.cold_start_latency.count())
                    : runtime.ewma_latency_ms;
                stat.error_rate = endpoint_error_rate_locked(runtime);
                stat.latency_score = endpoint_latency_score_locked(endpoint.id, now);
                stat.circuit_open = runtime.circuit_open_until > now;
                if (stat.circuit_open) {
                    stat.circuit_open_remaining_ms = static_cast<std::uint64_t>(
                        std::chrono::duration_cast<std::chrono::milliseconds>(
                            runtime.circuit_open_until - now).count());
                }
                stat.recovery_probe_inflight = runtime.recovery_probe_inflight;
                stat.recovery_probe_pending = runtime.recovery_probe_pending;
            } else {
                stat.available = configured && endpoint.device.online;
            }
            accumulate_endpoint_warm_idle_locked(
                endpoint.id, now, stat.warm_connections, stat.warm_score);
            copy.endpoints.push_back(std::move(stat));
            seen.insert(endpoint.id);
        };
        for (const auto& endpoint : options_.endpoints) {
            append_endpoint(endpoint, true);
        }
        for (const auto& [id, runtime] : endpoint_runtime_) {
            if (seen.find(id) != seen.end()) {
                continue;
            }
            const auto total = endpoint_total_connections_locked(runtime);
            if (runtime.draining || total > 0) {
                append_endpoint(runtime.config, false);
            }
        }
        copy.tenants.clear();
        copy.tenants.reserve(tenant_runtime_.size());
        for (const auto& [tenant_id, runtime] : tenant_runtime_) {
            auto stat = tenant_stats{};
            stat.tenant_id = tenant_id;
            stat.active_connections = runtime.active_connections;
            stat.max_active = runtime.quota.max_active;
            stat.burst_active = runtime.quota.burst_active;
            stat.rejected_total = runtime.rejected_total;
            stat.success_total = runtime.success_total;
            stat.failure_total = runtime.failure_total;
            stat.circuit_open = runtime.circuit_open_until > now;
            if (stat.circuit_open) {
                stat.circuit_open_remaining_ms = static_cast<std::uint64_t>(
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        runtime.circuit_open_until - now).count());
            }
            copy.tenants.push_back(std::move(stat));
        }
        return copy;
    }

    std::string dump_json() const {
        return ucp::dump_json(snapshot());
    }

    std::string dump_diagnostics_json() const {
        std::lock_guard<std::mutex> lock(mutex_);
        const auto now = clock::now();
        std::ostringstream out;
        out << "{";
        out << "\"metrics_label\":\"" << json_escape(options_.metrics_label) << "\",";
        out << "\"policy_generation\":\"" << json_escape(options_.policy_generation) << "\",";
        out << "\"feature_gates\":[";
        for (std::size_t i = 0; i < options_.feature_gates.size(); ++i) {
            const auto& gate = options_.feature_gates[i];
            if (i != 0) {
                out << ",";
            }
            out << "{";
            out << "\"name\":\"" << json_escape(gate.name) << "\",";
            out << "\"enabled\":" << (gate.enabled ? "true" : "false");
            out << "}";
        }
        out << "],";
        out << "\"topology_version\":\"" << json_escape(topology_version_) << "\",";
        out << "\"current_credential_generation\":\"" <<
            json_escape(credential_generation_for_dump_locked(
                current_security_context_.credential_generation)) << "\",";
        out << "\"closed\":" << (closed_ ? "true" : "false") << ",";
        out << "\"waiting_requests\":" << waiting_requests_ << ",";
        out << "\"total_connections\":" << total_connections_locked() << ",";
        out << "\"shadow_borrow_timeout_ms\":"
            << options_.shadow_borrow_timeout.count() << ",";
        out << "\"active_streams\":" << active_streams_ << ",";
        out << "\"performance\":{";
        out << "\"profile\":\"" <<
            json_escape(performance_profile_name(options_.performance.profile)) << "\",";
        out << "\"lock_shard_count\":" << options_.performance.lock_shard_count << ",";
        out << "\"wait_time_histogram_sample_rate\":" <<
            options_.performance.metrics_sampling.wait_time_histogram_sample_rate << ",";
        out << "\"skip_redundant_notify\":" <<
            (options_.performance.fast_path.skip_redundant_notify ? "true" : "false") << ",";
        out << "\"prefer_idle_fast_path\":" <<
            (options_.performance.fast_path.prefer_idle_fast_path ? "true" : "false");
        out << "},";
        out << "\"resilience\":{";
        out << "\"retry_budget_enabled\":" <<
            (options_.resilience.retry.enabled ? "true" : "false") << ",";
        out << "\"retry_budget_max_retries_per_window\":" <<
            options_.resilience.retry.max_retries_per_window << ",";
        out << "\"retry_budget_window_ms\":" <<
            options_.resilience.retry.window.count() << ",";
        out << "\"brownout_enabled\":" <<
            (options_.resilience.brownout.enabled ? "true" : "false") << ",";
        out << "\"brownout_mode\":\"" <<
            json_escape(brownout_mode_name(options_.resilience.brownout.mode)) << "\",";
        out << "\"brownout_shed_below_priority\":" <<
            options_.resilience.brownout.shed_below_priority << ",";
        out << "\"failover_enabled\":" <<
            (options_.resilience.failover.enabled ? "true" : "false") << ",";
        out << "\"failover_primary_group\":\"" <<
            json_escape(options_.resilience.failover.primary_group) << "\",";
        out << "\"failover_standby_group\":\"" <<
            json_escape(options_.resilience.failover.standby_group) << "\",";
        out << "\"recovery_probe_enabled\":" <<
            (options_.resilience.recovery.enabled ? "true" : "false") << ",";
        out << "\"recovery_probe_max_concurrent\":" <<
            options_.resilience.recovery.max_concurrent_probes;
        out << "},";
        out << "\"locality\":{";
        out << "\"policy\":\"" <<
            json_escape(locality_policy_name(options_.locality.policy)) << "\",";
        out << "\"migration\":\"" <<
            json_escape(migration_policy_name(options_.locality.migration)) << "\",";
        out << "\"prefer_warm_connection\":" <<
            (options_.locality.prefer_warm_connection ? "true" : "false") << ",";
        out << "\"derive_from_shard_key\":" <<
            (options_.locality.derive_from_shard_key ? "true" : "false") << ",";
        out << "\"derive_from_tenant_id\":" <<
            (options_.locality.derive_from_tenant_id ? "true" : "false") << ",";
        out << "\"warm_score_ttl_ms\":" << options_.locality.warm_score_ttl.count();
        out << "},";
        out << "\"protocol_contract\":{";
        out << "\"reusable\":" << (options_.protocol.reusable ? "true" : "false") << ",";
        out << "\"resettable\":" << (options_.protocol.resettable ? "true" : "false") << ",";
        out << "\"thread_affine\":" << (options_.protocol.thread_affine ? "true" : "false") << ",";
        out << "\"multiplexed\":" << (options_.protocol.multiplexed ? "true" : "false") << ",";
        out << "\"allow_cross_tenant_reuse\":" <<
            (options_.protocol.allow_cross_tenant_reuse ? "true" : "false") << ",";
        out << "\"default_state\":\"" <<
            json_escape(resource_cleanliness_name(options_.protocol.default_state)) << "\",";
        out << "\"dirty_unresettable_policy\":\"" <<
            json_escape(return_policy_name(options_.protocol.dirty_unresettable_policy)) << "\",";
        out << "\"quarantined_policy\":\"" <<
            json_escape(return_policy_name(options_.protocol.quarantined_policy)) << "\"";
        out << "},";
        out << "\"active_borrows\":[";
        bool first = true;
        for (const auto& [id, record] : active_records_) {
            if (!record) {
                continue;
            }
            if (!first) {
                out << ",";
            }
            first = false;
            const auto held_for_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                now - record->borrowed_at).count();
            out << "{";
            out << "\"connection_id\":" << id << ",";
            out << "\"endpoint_id\":\"" << json_escape(record->endpoint.id) << "\",";
            out << "\"tenant_id\":\"" << json_escape(record->tenant_id) << "\",";
            out << "\"pin_token\":\"" << json_escape(record->pin_token) << "\",";
            out << "\"affinity_key\":\"" << json_escape(record->affinity_key) << "\",";
            out << "\"held_for_ms\":" << held_for_ms << ",";
            out << "\"reuse_count\":" << record->reuse_count << ",";
            out << "\"active_streams\":" << record->active_streams << ",";
            out << "\"stream_capacity\":" << stream_capacity_for_record_locked(*record) << ",";
            out << "\"stream_draining\":" << (record->stream_draining ? "true" : "false") << ",";
            out << "\"credential_generation\":\"" <<
                json_escape(credential_generation_for_dump_locked(
                    record->credential_generation)) << "\",";
            out << "\"credential_draining\":" <<
                (record->credential_draining ? "true" : "false") << ",";
            out << "\"protocol_state\":\"" <<
                json_escape(resource_cleanliness_name(record->protocol_state)) << "\",";
            out << "\"tags\":[";
            const auto tags = combined_record_tags_locked(*record);
            for (std::size_t i = 0; i < tags.size(); ++i) {
                if (i != 0) {
                    out << ",";
                }
                out << "\"" << json_escape(tags[i]) << "\"";
            }
            out << "]";
            out << "}";
        }
        out << "],";
        out << "\"endpoints\":[";
        bool first_endpoint = true;
        std::unordered_set<std::string> seen_endpoints;
        const auto write_endpoint = [&](const endpoint_config& endpoint, bool configured) {
            if (!first_endpoint) {
                out << ",";
            }
            first_endpoint = false;
            seen_endpoints.insert(endpoint.id);
            const auto found = endpoint_runtime_.find(endpoint.id);
            const endpoint_runtime* runtime = found == endpoint_runtime_.end() ? nullptr : &found->second;
            out << "{";
            out << "\"id\":\"" << json_escape(endpoint.id) << "\",";
            out << "\"group\":\"" << json_escape(endpoint.group) << "\",";
            out << "\"region\":\"" << json_escape(endpoint.region) << "\",";
            out << "\"role\":\"" << json_escape(endpoint_role_name(endpoint.role)) << "\",";
            out << "\"resource_class\":\"" << json_escape(endpoint.resource_class) << "\",";
            out << "\"capability_tags\":[";
            for (std::size_t i = 0; i < endpoint.capability_tags.size(); ++i) {
                if (i != 0) {
                    out << ",";
                }
                out << "\"" << json_escape(endpoint.capability_tags[i]) << "\"";
            }
            out << "],";
            out << "\"fallback_chain\":[";
            for (std::size_t i = 0; i < endpoint.fallback_chain.size(); ++i) {
                if (i != 0) {
                    out << ",";
                }
                out << "\"" << json_escape(endpoint.fallback_chain[i]) << "\"";
            }
            out << "],";
            out << "\"primary_compatible\":" <<
                (endpoint.compatibility.allow_primary ? "true" : "false") << ",";
            out << "\"shadow_compatible\":" <<
                (endpoint.compatibility.allow_shadow ? "true" : "false") << ",";
            out << "\"device_id\":\"" << json_escape(endpoint.device.device_id) << "\",";
            out << "\"numa_node\":" << endpoint.device.numa_node << ",";
            out << "\"device_online\":" << (endpoint.device.online ? "true" : "false") << ",";
            out << "\"exclusive\":" <<
                (endpoint.exclusivity == exclusive_resource_policy::exclusive ? "true" : "false") << ",";
            out << "\"available\":" <<
                (configured && runtime && !runtime->draining && endpoint.device.online ? "true" : "false") << ",";
            out << "\"draining\":" << (runtime && runtime->draining ? "true" : "false") << ",";
            out << "\"ewma_latency_ms\":" << (runtime ? runtime->ewma_latency_ms : 0.0) << ",";
            out << "\"error_rate\":" << (runtime ? endpoint_error_rate_locked(*runtime) : 0.0) << ",";
            out << "\"latency_score\":" <<
                (runtime ? endpoint_latency_score_locked(endpoint.id, now) : 0.0) << ",";
            out << "\"idle_connections\":" << (runtime ? runtime->idle_connections : 0) << ",";
            out << "\"active_connections\":" << (runtime ? runtime->active_connections : 0) << ",";
            out << "\"active_streams\":" << (runtime ? runtime->active_streams : 0) << ",";
            out << "\"creating_connections\":" << (runtime ? runtime->creating_connections : 0) << ",";
            out << "\"checking_connections\":" << (runtime ? runtime->checking_connections : 0) << ",";
            out << "\"recovery_probe_inflight\":" <<
                (runtime ? runtime->recovery_probe_inflight : 0) << ",";
            out << "\"recovery_probe_pending\":" <<
                (runtime && runtime->recovery_probe_pending ? "true" : "false") << ",";
            std::uint64_t warm_connections = 0;
            double warm_score = 0.0;
            accumulate_endpoint_warm_idle_locked(
                endpoint.id, now, warm_connections, warm_score);
            out << "\"warm_connections\":" << warm_connections << ",";
            out << "\"warm_score\":" << warm_score << ",";
            out << "\"circuit_open\":" <<
                (runtime && runtime->circuit_open_until > now ? "true" : "false");
            out << "}";
        };
        for (const auto& endpoint : options_.endpoints) {
            write_endpoint(endpoint, true);
        }
        for (const auto& [id, runtime] : endpoint_runtime_) {
            if (seen_endpoints.find(id) != seen_endpoints.end()) {
                continue;
            }
            const auto total = endpoint_total_connections_locked(runtime);
            if (runtime.draining || total > 0) {
                write_endpoint(runtime.config, false);
            }
        }
        out << "],";
        out << "\"tenants\":[";
        bool first_tenant = true;
        for (const auto& [tenant_id, runtime] : tenant_runtime_) {
            if (!first_tenant) {
                out << ",";
            }
            first_tenant = false;
            out << "{";
            out << "\"tenant_id\":\"" << json_escape(tenant_id) << "\",";
            out << "\"active_connections\":" << runtime.active_connections << ",";
            out << "\"max_active\":" << runtime.quota.max_active << ",";
            out << "\"burst_active\":" << runtime.quota.burst_active << ",";
            out << "\"rejected_total\":" << runtime.rejected_total << ",";
            out << "\"success_total\":" << runtime.success_total << ",";
            out << "\"failure_total\":" << runtime.failure_total << ",";
            out << "\"circuit_open\":" << (runtime.circuit_open_until > now ? "true" : "false");
            out << "}";
        }
        out << "]";
        out << "}";
        return out.str();
    }

    std::string to_prometheus(std::string_view pool_name = {}) const {
        const auto name = pool_name.empty() ? std::string_view(options_.metrics_label) : pool_name;
        return ucp::to_prometheus(snapshot(), name);
    }

    void return_record(std::shared_ptr<connection_record<T>> record, bool invalidated) noexcept {
        if (!record) {
            return;
        }
        const auto returned_at = std::chrono::steady_clock::now();
        bool should_check = false;
        bool keep = false;
        bool retire_cleanly = false;
        std::optional<connection_event> invalidated_event;
        std::optional<connection_event> returned_event;

        {
            std::lock_guard<std::mutex> lock(mutex_);
            const bool force_invalidated = record->force_invalidated.load(std::memory_order_acquire);
            const bool stream_draining = record->stream_draining;
            const bool credential_draining = record->credential_draining;
            const bool endpoint_obsolete = record_endpoint_metadata_obsolete_locked(*record);
            const bool obsolete_credentials = record_credentials_obsolete_locked(*record);
            keep = !invalidated &&
                !force_invalidated &&
                !stream_draining &&
                !credential_draining &&
                !endpoint_obsolete &&
                !obsolete_credentials;
            retire_cleanly = (stream_draining ||
                              credential_draining ||
                              endpoint_obsolete ||
                              obsolete_credentials) &&
                !invalidated &&
                !force_invalidated;
            active_records_.erase(record->id);
            if (active_connections_ > 0) {
                --active_connections_;
            }
            auto endpoint_runtime = endpoint_runtime_.find(record->endpoint.id);
            if (endpoint_runtime != endpoint_runtime_.end() &&
                endpoint_runtime->second.active_connections > 0) {
                --endpoint_runtime->second.active_connections;
            }
            release_active_tenant_locked(*record);
            if (invalidated || force_invalidated) {
                increment_stat_locked(&pool_stats::invalidated_total);
                invalidated_event = make_invalidated_event_locked(record);
            }
            if (keep && !closed_) {
                ++checking_connections_;
                if (endpoint_runtime != endpoint_runtime_.end()) {
                    ++endpoint_runtime->second.checking_connections;
                }
                should_check = true;
                record->state = connection_state::checking;
            }
        }

        if (should_check) {
            keep = prepare_returned_record(*record);
        }

        std::shared_ptr<connection_record<T>> to_close;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (should_check && checking_connections_ > 0) {
                --checking_connections_;
            }
            if (should_check) {
                auto endpoint_runtime = endpoint_runtime_.find(record->endpoint.id);
                if (endpoint_runtime != endpoint_runtime_.end() &&
                    endpoint_runtime->second.checking_connections > 0) {
                    --endpoint_runtime->second.checking_connections;
                }
            }
            const bool latest_force_invalidated =
                record->force_invalidated.load(std::memory_order_acquire);
            const bool latest_stream_draining = record->stream_draining;
            const bool latest_credential_draining = record->credential_draining;
            const bool latest_endpoint_obsolete = record_endpoint_metadata_obsolete_locked(*record);
            const bool latest_obsolete_credentials = record_credentials_obsolete_locked(*record);
            keep = keep &&
                !latest_force_invalidated &&
                !latest_stream_draining &&
                !latest_credential_draining &&
                !latest_endpoint_obsolete &&
                !latest_obsolete_credentials;
            retire_cleanly = retire_cleanly ||
                ((latest_stream_draining ||
                  latest_credential_draining ||
                  latest_endpoint_obsolete ||
                  latest_obsolete_credentials) &&
                 !invalidated &&
                 !latest_force_invalidated);
            if (closed_ || !keep || endpoint_unavailable_locked(record->endpoint.id) ||
                record_endpoint_over_capacity_locked(*record) ||
                should_retire_locked(*record, returned_at)) {
                record->state = (keep || retire_cleanly)
                    ? connection_state::retired
                    : connection_state::broken;
                increment_stat_locked(&pool_stats::retired_total);
                to_close = record;
            } else {
                record->state = connection_state::idle;
                record->last_used_at = returned_at;
                record->runtime_tags.clear();
                record->stream_reuse_tenant_id.clear();
                auto runtime = endpoint_runtime_.find(record->endpoint.id);
                if (runtime == endpoint_runtime_.end()) {
                    record->state = connection_state::retired;
                    increment_stat_locked(&pool_stats::retired_total);
                    to_close = record;
                } else {
                    try {
                        push_idle_record_locked(record);
                        ++runtime->second.idle_connections;
                        increment_stat_locked(&pool_stats::returned_total);
                        returned_event = make_connection_event_noexcept(
                            record->id, record->endpoint.id, record->state);
                        } catch (...) {
                            record->state = connection_state::retired;
                            increment_stat_locked(&pool_stats::retired_total);
                            increment_stat_locked(&pool_stats::idle_enqueue_failure_total);
                            to_close = record;
                        }
                }
            }
        }

        if (to_close) {
            close_record(to_close);
        }
        if (invalidated_event) {
            fire_connection_invalidated(*invalidated_event);
        }
        if (returned_event) {
            fire_connection_returned(*returned_event);
        }
        cv_.notify_all();
    }

    void return_stream_record(std::shared_ptr<connection_record<T>> record,
                              bool invalidated,
                              std::string tenant_id) noexcept {
        if (!record) {
            return;
        }

        bool return_physical = false;
        bool invalidate_physical = invalidated;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (invalidated) {
                record->force_invalidated.store(true, std::memory_order_release);
                record->stream_draining = true;
            }
            if (record->active_streams > 0) {
                --record->active_streams;
            }
            if (active_streams_ > 0) {
                --active_streams_;
            }
            auto runtime = endpoint_runtime_.find(record->endpoint.id);
            if (runtime != endpoint_runtime_.end() && runtime->second.active_streams > 0) {
                --runtime->second.active_streams;
            }
            release_stream_tenant_locked(*record, tenant_id);
            increment_stat_locked(&pool_stats::returned_stream_total);
            invalidate_physical =
                invalidate_physical ||
                record->force_invalidated.load(std::memory_order_acquire);
            return_physical = record->active_streams == 0;
        }

        if (return_physical) {
            return_record(std::move(record), invalidate_physical);
            return;
        }
        cv_.notify_all();
    }

    void drain_stream_record(const std::shared_ptr<connection_record<T>>& record) noexcept {
        if (!record) {
            return;
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            record->stream_draining = true;
        }
        cv_.notify_all();
    }

    void set_protocol_state(const std::shared_ptr<connection_record<T>>& record,
                            std::uint64_t lease_generation,
                            resource_cleanliness state) noexcept {
        if (!record) {
            return;
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!active_lease_matches_locked(record, lease_generation)) {
                return;
            }
            record->protocol_state = state;
        }
        cv_.notify_all();
    }

    resource_cleanliness protocol_state_of(
        const std::shared_ptr<connection_record<T>>& record,
        std::uint64_t lease_generation) const noexcept {
        if (!record) {
            return resource_cleanliness::quarantined;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        if (record->lease_generation != lease_generation) {
            return resource_cleanliness::quarantined;
        }
        return record->protocol_state;
    }

    void pin_record(const std::shared_ptr<connection_record<T>>& record,
                    std::uint64_t lease_generation,
                    std::string pin_token) noexcept {
        if (!record) {
            return;
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!active_lease_matches_locked(record, lease_generation)) {
                return;
            }
            try {
                record->pin_token = std::move(pin_token);
            } catch (...) {
                return;
            }
            record->protocol_state = resource_cleanliness::pinned;
        }
        cv_.notify_all();
    }

    void unpin_record(const std::shared_ptr<connection_record<T>>& record,
                      std::uint64_t lease_generation,
                      const std::string& expected_pin_token = {}) noexcept {
        if (!record) {
            return;
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!active_or_idle_lease_matches_locked(record, lease_generation)) {
                return;
            }
            if (!expected_pin_token.empty() && record->pin_token != expected_pin_token) {
                return;
            }
            record->pin_token.clear();
            if (record->protocol_state == resource_cleanliness::pinned) {
                record->protocol_state = resource_cleanliness::clean;
            }
        }
        cv_.notify_all();
    }

private:
    using clock = std::chrono::steady_clock;

    static clock::time_point deadline_after(std::chrono::milliseconds timeout) noexcept {
        const auto now = clock::now();
        if (timeout.count() <= 0) {
            return now;
        }
        return ::ucp::detail::saturated_time_add<clock>(now, timeout);
    }

    class background_work_guard {
    public:
        background_work_guard() noexcept = default;

        explicit background_work_guard(std::shared_ptr<pool_state<T>> state) noexcept
            : state_(std::move(state)) {}

        background_work_guard(const background_work_guard&) = delete;
        background_work_guard& operator=(const background_work_guard&) = delete;

        background_work_guard(background_work_guard&& other) noexcept
            : state_(),
              count_released_(true),
              entered_thread_(false),
              previous_thread_guard_(nullptr) {
            std::lock_guard<std::mutex> lock(other.mutex_);
            state_ = std::move(other.state_);
            count_released_ = other.count_released_;
            entered_thread_ = other.entered_thread_;
            entered_thread_id_ = other.entered_thread_id_;
            previous_thread_guard_ = other.previous_thread_guard_;
            if (entered_thread_) {
                pool_state<T>::replace_background_work_stack_guard(&other, this);
            }
            other.count_released_ = true;
            other.entered_thread_ = false;
            other.entered_thread_id_ = {};
            other.previous_thread_guard_ = nullptr;
        }

        background_work_guard& operator=(background_work_guard&& other) noexcept {
            if (this != &other) {
                release();
                std::lock_guard<std::mutex> lock(other.mutex_);
                state_ = std::move(other.state_);
                count_released_ = other.count_released_;
                entered_thread_ = other.entered_thread_;
                entered_thread_id_ = other.entered_thread_id_;
                previous_thread_guard_ = other.previous_thread_guard_;
                if (entered_thread_) {
                    pool_state<T>::replace_background_work_stack_guard(&other, this);
                }
                other.count_released_ = true;
                other.entered_thread_ = false;
                other.entered_thread_id_ = {};
                other.previous_thread_guard_ = nullptr;
            }
            return *this;
        }

        ~background_work_guard() {
            release();
        }

        void mark_current_thread() noexcept {
            std::lock_guard<std::mutex> lock(mutex_);
            if (state_ && !entered_thread_) {
                previous_thread_guard_ = pool_state<T>::background_work_stack_;
                pool_state<T>::background_work_stack_ = this;
                entered_thread_ = true;
                entered_thread_id_ = std::this_thread::get_id();
            }
        }

        void release() noexcept {
            std::shared_ptr<pool_state<T>> state_to_finish;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                if (!state_ && count_released_) {
                    return;
                }
                if (entered_thread_ && entered_thread_id_ == std::this_thread::get_id()) {
                    pool_state<T>::remove_background_work_stack_guard(this);
                    entered_thread_ = false;
                    entered_thread_id_ = {};
                    previous_thread_guard_ = nullptr;
                }
                if (!count_released_ && state_) {
                    state_to_finish = state_;
                    count_released_ = true;
                }
                if (!entered_thread_) {
                    state_.reset();
                }
            }
            if (state_to_finish) {
                state_to_finish->finish_background_work();
            }
        }

    private:
        mutable std::mutex mutex_;
        std::shared_ptr<pool_state<T>> state_;
        bool count_released_ = false;
        bool entered_thread_ = false;
        std::thread::id entered_thread_id_{};
        background_work_guard* previous_thread_guard_ = nullptr;

        friend class pool_state<T>;
    };

    bool active_lease_matches_locked(
        const std::shared_ptr<connection_record<T>>& record,
        std::uint64_t lease_generation) const noexcept {
        if (!record || record->lease_generation != lease_generation ||
            record->state != connection_state::active) {
            return false;
        }
        const auto found = active_records_.find(record->id);
        return found != active_records_.end() && found->second == record;
    }

    bool active_or_idle_lease_matches_locked(
        const std::shared_ptr<connection_record<T>>& record,
        std::uint64_t lease_generation) const noexcept {
        if (!record || record->lease_generation != lease_generation) {
            return false;
        }
        if (active_lease_matches_locked(record, lease_generation)) {
            return true;
        }
        return record->state == connection_state::idle;
    }

    using idle_iterator = typename std::deque<std::shared_ptr<connection_record<T>>>::iterator;

    void index_idle_record_locked(const std::shared_ptr<connection_record<T>>& record) {
        if (!record) {
            return;
        }
        idle_by_endpoint_[record->endpoint.id][record->id] = record;
    }

    void unindex_idle_record_locked(
        const std::shared_ptr<connection_record<T>>& record) noexcept {
        if (!record) {
            return;
        }
        const auto endpoint = idle_by_endpoint_.find(record->endpoint.id);
        if (endpoint == idle_by_endpoint_.end()) {
            return;
        }
        endpoint->second.erase(record->id);
        if (endpoint->second.empty()) {
            idle_by_endpoint_.erase(endpoint);
        }
    }

    void push_idle_record_locked(const std::shared_ptr<connection_record<T>>& record) {
        idle_.push_back(record);
        try {
            index_idle_record_locked(record);
        } catch (...) {
            idle_.pop_back();
            throw;
        }
    }

    idle_iterator erase_idle_at_locked(idle_iterator it) {
        unindex_idle_record_locked(*it);
        return idle_.erase(it);
    }

    void pop_front_idle_locked() {
        if (idle_.empty()) {
            return;
        }
        unindex_idle_record_locked(idle_.front());
        idle_.pop_front();
    }

    void clear_idle_index_locked() noexcept {
        idle_by_endpoint_.clear();
    }

    void accumulate_endpoint_warm_idle_locked(
        const std::string& endpoint_id,
        clock::time_point now,
        std::uint64_t& warm_connections,
        double& warm_score) const {
        const auto endpoint = idle_by_endpoint_.find(endpoint_id);
        if (endpoint == idle_by_endpoint_.end()) {
            return;
        }
        for (const auto& [id, record] : endpoint->second) {
            (void)id;
            if (record && record_warm_metadata_valid_locked(*record, now)) {
                ++warm_connections;
                warm_score += record_warm_score_locked(*record, now);
            }
        }
    }

    template <class Predicate>
    bool any_idle_record_matching_locked(const borrow_options& borrow_opts,
                                         Predicate&& predicate) {
        if (!borrow_opts.endpoint_hint.empty()) {
            const auto endpoint = idle_by_endpoint_.find(borrow_opts.endpoint_hint);
            if (endpoint == idle_by_endpoint_.end()) {
                return false;
            }
            return std::any_of(
                endpoint->second.begin(),
                endpoint->second.end(),
                [&](const auto& entry) {
                    return predicate(entry.second);
                });
        }
        return std::any_of(idle_.begin(), idle_.end(), [&](const auto& record) {
            return predicate(record);
        });
    }

    template <class Predicate>
    bool any_idle_record_matching_endpoints_locked(
        const std::vector<std::string>& endpoint_ids,
        Predicate&& predicate) {
        for (const auto& endpoint_id : endpoint_ids) {
            const auto endpoint = idle_by_endpoint_.find(endpoint_id);
            if (endpoint == idle_by_endpoint_.end()) {
                continue;
            }
            if (std::any_of(
                    endpoint->second.begin(),
                    endpoint->second.end(),
                    [&](const auto& entry) {
                        return predicate(entry.second);
                    })) {
                return true;
            }
        }
        return false;
    }

    struct endpoint_runtime {
        endpoint_config config;
        std::uint64_t idle_connections = 0;
        std::uint64_t active_connections = 0;
        std::uint64_t active_streams = 0;
        std::uint64_t creating_connections = 0;
        std::uint64_t checking_connections = 0;
        std::uint64_t create_failure_total = 0;
        std::uint64_t health_failure_total = 0;
        std::size_t consecutive_failures = 0;
        clock::time_point circuit_open_until{};
        bool draining = false;
        double ewma_latency_ms = 0.0;
        std::uint64_t latency_sample_count = 0;
        std::uint64_t route_success_total = 0;
        std::uint64_t route_failure_total = 0;
        std::uint64_t recovery_probe_inflight = 0;
        bool recovery_probe_pending = false;
    };

    struct tenant_runtime {
        tenant_quota quota;
        std::uint64_t active_connections = 0;
        std::uint64_t rejected_total = 0;
        std::uint64_t success_total = 0;
        std::uint64_t failure_total = 0;
        std::size_t consecutive_failures = 0;
        clock::time_point circuit_open_until{};
        bool policy_lookup_failed = false;
        clock::time_point next_policy_lookup_at{};
    };

    struct waiter_node {
        std::uint64_t sequence = 0;
        std::int64_t priority = 0;
        bool authorized = false;
        std::string lane_key;
        borrow_options options;
    };

    static std::string endpoint_role_name(endpoint_role role) {
        switch (role) {
            case endpoint_role::read:
                return "read";
            case endpoint_role::write:
                return "write";
            case endpoint_role::any:
            default:
                return "any";
        }
    }

    static std::string resource_cleanliness_name(resource_cleanliness state) {
        switch (state) {
            case resource_cleanliness::dirty_resettable:
                return "dirty_resettable";
            case resource_cleanliness::dirty_unresettable:
                return "dirty_unresettable";
            case resource_cleanliness::pinned:
                return "pinned";
            case resource_cleanliness::quarantined:
                return "quarantined";
            case resource_cleanliness::clean:
            default:
                return "clean";
        }
    }

    static std::string return_policy_name(return_policy policy) {
        switch (policy) {
            case return_policy::reset_then_reuse:
                return "reset_then_reuse";
            case return_policy::close:
                return "close";
            case return_policy::quarantine:
                return "quarantine";
            case return_policy::reuse:
            default:
                return "reuse";
        }
    }

    static std::string performance_profile_name(performance_profile profile) {
        switch (profile) {
            case performance_profile::low_latency:
                return "low_latency";
            case performance_profile::high_throughput:
                return "high_throughput";
            case performance_profile::diagnostics:
                return "diagnostics";
            case performance_profile::balanced:
            default:
                return "balanced";
        }
    }

    static std::string brownout_mode_name(brownout_mode mode) {
        switch (mode) {
            case brownout_mode::reject_new:
                return "reject_new";
            case brownout_mode::shed_low_priority:
                return "shed_low_priority";
            case brownout_mode::disabled:
            default:
                return "disabled";
        }
    }

    static std::string locality_policy_name(locality_policy policy) {
        switch (policy) {
            case locality_policy::prefer_warm:
                return "prefer_warm";
            case locality_policy::strict_affinity:
                return "strict_affinity";
            case locality_policy::disabled:
            default:
                return "disabled";
        }
    }

    static std::string migration_policy_name(migration_policy policy) {
        switch (policy) {
            case migration_policy::reject_cross_locality:
                return "reject_cross_locality";
            case migration_policy::allow:
            default:
                return "allow";
        }
    }

    static std::string json_escape(std::string_view value) {
        return ::ucp::detail::escape_json_string(value);
    }

    static void apply_performance_profile(pool_options& options) {
        switch (options.performance.profile) {
            case performance_profile::low_latency:
            case performance_profile::high_throughput:
                options.statistics = stats_mode::counters_only;
                options.enable_histograms = false;
                break;
            case performance_profile::diagnostics:
                options.enable_stats = true;
                options.statistics = stats_mode::full;
                options.enable_histograms = true;
                break;
            case performance_profile::balanced:
            default:
                break;
        }
    }

    void apply_performance_profile() {
        apply_performance_profile(options_);
    }

    static void validate_tenant_quota_values(const tenant_quota& quota) {
        if (quota.tenant_id.empty()) {
            throw invalid_pool_options("tenant quota tenant_id must not be empty");
        }
        if (quota.max_active != 0 &&
            quota.overflow == quota_overflow_policy::borrow_from_shared &&
            quota.burst_active > std::numeric_limits<std::size_t>::max() - quota.max_active) {
            throw invalid_pool_options(
                "tenant quota max_active plus burst_active overflows: " + quota.tenant_id);
        }
    }

    static void validate_tenant_quotas(const std::vector<tenant_quota>& quotas) {
        std::unordered_set<std::string> tenant_ids;
        tenant_ids.reserve(quotas.size());
        for (const auto& quota : quotas) {
            validate_tenant_quota_values(quota);
            if (!tenant_ids.insert(quota.tenant_id).second) {
                throw invalid_pool_options("tenant quota tenant_id must be unique: " + quota.tenant_id);
            }
        }
    }

    static void validate_feature_gates(const std::vector<feature_gate>& gates) {
        std::unordered_set<std::string> names;
        names.reserve(gates.size());
        for (const auto& gate : gates) {
            if (gate.name.empty()) {
                throw invalid_pool_options("feature gate name must not be empty");
            }
            if (!names.insert(gate.name).second) {
                throw invalid_pool_options("feature gate name must be unique: " + gate.name);
            }
        }
    }

    static void validate_policy_runtime_options(const pool_options& options) {
        if (options.max_size == 0) {
            throw invalid_pool_options("max_size must be greater than 0");
        }
        if (options.min_size > options.max_size) {
            throw invalid_pool_options("min_size must not exceed max_size");
        }
        if (options.borrow_timeout.count() < 0) {
            throw invalid_pool_options("borrow_timeout must not be negative");
        }
        if (options.shadow_borrow_timeout.count() < 0) {
            throw invalid_pool_options("shadow_borrow_timeout must not be negative");
        }
        if (options.idle_timeout.count() < 0) {
            throw invalid_pool_options("idle_timeout must not be negative");
        }
        if (options.max_lifetime.count() < 0) {
            throw invalid_pool_options("max_lifetime must not be negative");
        }
        if (options.health_check_interval.count() < 0) {
            throw invalid_pool_options("health_check_interval must not be negative");
        }
        if (options.reaper_interval.count() < 0) {
            throw invalid_pool_options("reaper_interval must not be negative");
        }
        if (options.leak_detection_threshold.count() < 0) {
            throw invalid_pool_options("leak_detection_threshold must not be negative");
        }
        if (options.resources.close_timeout.count() < 0) {
            throw invalid_pool_options("resources.close_timeout must not be negative");
        }
        if (options.topology.refresh_interval.count() < 0) {
            throw invalid_pool_options("topology.refresh_interval must not be negative");
        }
        if (options.topology.drain_timeout.count() < 0) {
            throw invalid_pool_options("topology.drain_timeout must not be negative");
        }
        if (options.performance.lock_shard_count == 0) {
            throw invalid_pool_options("performance.lock_shard_count must be greater than 0");
        }
        if (options.performance.metrics_sampling.wait_time_histogram_sample_rate == 0) {
            throw invalid_pool_options(
                "performance.metrics_sampling.wait_time_histogram_sample_rate must be greater than 0");
        }
        if (options.locality.warm_score_ttl.count() < 0) {
            throw invalid_pool_options("locality.warm_score_ttl must not be negative");
        }
        if (options.latency_routing.cold_start_latency.count() < 0) {
            throw invalid_pool_options("latency_routing.cold_start_latency must not be negative");
        }
        if (!std::isfinite(options.latency_routing.ewma_alpha) ||
            options.latency_routing.ewma_alpha <= 0.0 ||
            options.latency_routing.ewma_alpha > 1.0) {
            throw invalid_pool_options("latency_routing.ewma_alpha must be between 0 and 1");
        }
        if (!std::isfinite(options.latency_routing.error_penalty) ||
            options.latency_routing.error_penalty < 0.0) {
            throw invalid_pool_options(
                "latency_routing.error_penalty must be finite and non-negative");
        }
        if (!std::isfinite(options.latency_routing.inflight_penalty) ||
            options.latency_routing.inflight_penalty < 0.0) {
            throw invalid_pool_options(
                "latency_routing.inflight_penalty must be finite and non-negative");
        }
        if (options.retry_initial_delay.count() < 0) {
            throw invalid_pool_options("retry_initial_delay must not be negative");
        }
        if (options.retry_max_delay.count() < 0) {
            throw invalid_pool_options("retry_max_delay must not be negative");
        }
        if (options.circuit_breaker_open_interval.count() < 0) {
            throw invalid_pool_options("circuit_breaker_open_interval must not be negative");
        }
        if (options.resilience.retry.enabled &&
            options.resilience.retry.window.count() <= 0) {
            throw invalid_pool_options("resilience.retry.window must be greater than 0");
        }
        if (options.credentials.pre_expire_drain.count() < 0) {
            throw invalid_pool_options("credentials.pre_expire_drain must not be negative");
        }
        if (options.credentials.force_retire_after.count() < 0) {
            throw invalid_pool_options("credentials.force_retire_after must not be negative");
        }
        if (options.resilience.recovery.enabled &&
            options.resilience.recovery.max_concurrent_probes == 0) {
            throw invalid_pool_options(
                "resilience.recovery.max_concurrent_probes must be greater than 0");
        }
        validate_tenant_quotas(options.tenant_quotas);
        validate_feature_gates(options.feature_gates);
    }

    void validate_factory() const {
        if (!factory_.has_create()) {
            throw invalid_pool_options(
                "connection_factory must provide a synchronous, asynchronous, or security-aware create callback");
        }
    }

    static void normalize_policy_options(pool_options& options) {
        apply_performance_profile(options);
        options.initial_size = std::min(options.initial_size, options.max_size);
    }

    static void validate_hot_policy_options(const pool_options& options) {
        validate_policy_runtime_options(options);
    }

    static void apply_policy_snapshot_to_options(const policy_snapshot& snapshot,
                                                 pool_options& options) {
        if (snapshot.min_size) {
            options.min_size = *snapshot.min_size;
        }
        if (snapshot.max_size) {
            options.max_size = *snapshot.max_size;
        }
        if (snapshot.max_pending_waiters) {
            options.max_pending_waiters = *snapshot.max_pending_waiters;
        }
        if (snapshot.borrow_timeout) {
            options.borrow_timeout = *snapshot.borrow_timeout;
        }
        if (snapshot.routing) {
            options.routing = *snapshot.routing;
        }
        if (snapshot.latency_routing) {
            options.latency_routing = *snapshot.latency_routing;
        }
        if (snapshot.performance) {
            options.performance = *snapshot.performance;
        }
        if (snapshot.replace_tenant_quotas) {
            options.tenant_quotas = snapshot.tenant_quotas;
        }
        if (!snapshot.feature_gates.empty()) {
            options.feature_gates = snapshot.feature_gates;
        }
        if (!snapshot.generation.empty()) {
            options.policy_generation = snapshot.generation;
        }
    }

    void initialize_endpoints(bool allow_empty) {
        endpoint_runtime_.clear();
        validate_endpoint_configs(options_.endpoints, allow_empty);
        for (auto& endpoint : options_.endpoints) {
            endpoint_runtime runtime;
            runtime.config = endpoint;
            endpoint_runtime_.emplace(endpoint.id, std::move(runtime));
        }
    }

    static void validate_endpoint_configs(const std::vector<endpoint_config>& endpoints,
                                          bool allow_empty) {
        if (!allow_empty && endpoints.empty()) {
            throw invalid_pool_options("at least one endpoint is required");
        }
        std::unordered_set<std::string> ids;
        ids.reserve(endpoints.size());
        std::size_t total_weight = 0;
        for (const auto& endpoint : endpoints) {
            if (endpoint.id.empty()) {
                throw invalid_pool_options("endpoint id must not be empty");
            }
            if (!ids.insert(endpoint.id).second) {
                throw invalid_pool_options("endpoint id must be unique: " + endpoint.id);
            }
            if (!add_endpoint_weight_checked(total_weight, endpoint)) {
                throw invalid_pool_options("endpoint weight total overflows size_t");
            }
        }
        for (const auto& endpoint : endpoints) {
            for (const auto& fallback_id : endpoint.fallback_chain) {
                if (fallback_id.empty()) {
                    throw invalid_pool_options("endpoint fallback id must not be empty");
                }
                if (fallback_id == endpoint.id) {
                    throw invalid_pool_options("endpoint fallback chain must not reference itself: " + endpoint.id);
                }
                if (ids.find(fallback_id) == ids.end()) {
                    throw invalid_pool_options(
                        "endpoint fallback chain references unknown endpoint: " + fallback_id);
                }
            }
        }
    }

    std::vector<endpoint_config> merge_endpoint_update_locked(const endpoint_update& update) const {
        if (update.full_snapshot) {
            return update.endpoints;
        }
        auto merged = options_.endpoints;
        for (const auto& endpoint : update.endpoints) {
            auto found = std::find_if(merged.begin(), merged.end(), [&](const endpoint_config& item) {
                return item.id == endpoint.id;
            });
            if (found == merged.end()) {
                merged.push_back(endpoint);
            } else {
                *found = endpoint;
            }
        }
        return merged;
    }

    bool endpoint_configured_locked(const std::string& endpoint_id) const {
        return std::any_of(options_.endpoints.begin(), options_.endpoints.end(),
                           [&](const endpoint_config& endpoint) {
                               return endpoint.id == endpoint_id;
                           });
    }

    bool endpoint_unavailable_locked(const std::string& endpoint_id) const {
        const auto found = endpoint_runtime_.find(endpoint_id);
        if (found != endpoint_runtime_.end() && found->second.draining) {
            return true;
        }
        if (found != endpoint_runtime_.end() && !found->second.config.device.online) {
            return true;
        }
        return !endpoint_configured_locked(endpoint_id);
    }

    std::uint64_t endpoint_total_connections_locked(const std::string& endpoint_id) const {
        const auto found = endpoint_runtime_.find(endpoint_id);
        if (found == endpoint_runtime_.end()) {
            return 0;
        }
        return endpoint_total_connections_locked(found->second);
    }

    void mark_endpoint_draining_locked(const std::string& endpoint_id) {
        auto& runtime = endpoint_runtime_locked(endpoint_id);
        runtime.draining = true;
        options_.endpoints.erase(
            std::remove_if(options_.endpoints.begin(), options_.endpoints.end(),
                           [&](const endpoint_config& endpoint) {
                               return endpoint.id == endpoint_id;
                           }),
            options_.endpoints.end());
    }

    void retire_unavailable_idle_locked(
        std::vector<std::shared_ptr<connection_record<T>>>& to_close) {
        std::unordered_set<std::string> unavailable_endpoint_ids;
        unavailable_endpoint_ids.reserve(idle_by_endpoint_.size());
        for (const auto& [endpoint_id, records] : idle_by_endpoint_) {
            if (!records.empty() && endpoint_unavailable_locked(endpoint_id)) {
                unavailable_endpoint_ids.insert(endpoint_id);
            }
        }
        if (unavailable_endpoint_ids.empty()) {
            return;
        }
        auto it = idle_.begin();
        while (it != idle_.end()) {
            auto& record = *it;
            if (record &&
                unavailable_endpoint_ids.find(record->endpoint.id) !=
                    unavailable_endpoint_ids.end()) {
                record->state = connection_state::retired;
                auto& runtime = endpoint_runtime_locked(record->endpoint.id);
                if (runtime.idle_connections > 0) {
                    --runtime.idle_connections;
                }
                increment_stat_locked(&pool_stats::retired_total);
                to_close.push_back(record);
                it = erase_idle_at_locked(it);
            } else {
                ++it;
            }
        }
    }

    void initialize_tenant_policies() {
        rebuild_tenant_policies_locked(false);
    }

    void rebuild_tenant_policies_locked(bool preserve_runtime) {
        validate_tenant_quotas(options_.tenant_quotas);
        std::unordered_map<std::string, tenant_runtime> next;
        next.reserve(options_.tenant_quotas.size());
        for (const auto& quota : options_.tenant_quotas) {
            tenant_runtime runtime;
            runtime.quota = quota;
            if (preserve_runtime) {
                const auto old = tenant_runtime_.find(quota.tenant_id);
                if (old != tenant_runtime_.end()) {
                    runtime.rejected_total = old->second.rejected_total;
                    runtime.success_total = old->second.success_total;
                    runtime.failure_total = old->second.failure_total;
                    runtime.consecutive_failures = old->second.consecutive_failures;
                    runtime.circuit_open_until = old->second.circuit_open_until;
                }
                const auto active = tenant_active_counts_.find(quota.tenant_id);
                if (active != tenant_active_counts_.end()) {
                    runtime.active_connections = active->second;
                }
            }
            next.emplace(quota.tenant_id, std::move(runtime));
        }
        tenant_runtime_ = std::move(next);
    }

    void initialize_histograms() {
        stats_.wait_time_histogram = duration_histogram{};
        wait_histogram_sample_sequence_ = 0;
        if (!histograms_enabled()) {
            return;
        }
        std::vector<std::uint64_t> buckets;
        buckets.reserve(options_.histogram_buckets.size());
        for (const auto& bucket : options_.histogram_buckets) {
            if (bucket.count() <= 0) {
                continue;
            }
            buckets.push_back(static_cast<std::uint64_t>(
                std::chrono::duration_cast<std::chrono::nanoseconds>(bucket).count()));
        }
        std::sort(buckets.begin(), buckets.end());
        buckets.erase(std::unique(buckets.begin(), buckets.end()), buckets.end());
        stats_.wait_time_histogram.buckets.clear();
        stats_.wait_time_histogram.buckets.reserve(buckets.size());
        for (const auto upper_bound_ns : buckets) {
            stats_.wait_time_histogram.buckets.push_back(histogram_bucket{upper_bound_ns, 0});
        }
    }

    static security_context make_security_context(credential_snapshot snapshot) {
        security_context context;
        context.credential_generation = std::move(snapshot.generation);
        context.expires_at = snapshot.expires_at;
        context.secret = std::move(snapshot.secret);
        return context;
    }

    void initialize_security_context() {
        if (!options_.credential_provider_source) {
            return;
        }
        current_security_context_ = make_security_context(options_.credential_provider_source->current());
    }

    security_context security_context_for_create() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return current_security_context_;
    }

    std::string credential_generation_for_dump_locked(
        const std::string& generation) const {
        if (generation.empty()) {
            return {};
        }
        if (options_.credentials.redact_generation_in_logs) {
            return options_.credentials.redacted_generation_label;
        }
        return generation;
    }

    bool record_credentials_obsolete_locked(const connection_record<T>& record) const {
        if (current_security_context_.credential_generation.empty()) {
            return false;
        }
        return record.credential_generation != current_security_context_.credential_generation;
    }

    bool mark_record_credential_force_invalidated_locked(
        const std::shared_ptr<connection_record<T>>& record,
        std::vector<connection_event>& invalidated_events) {
        if (!record || record->credential_force_counted) {
            return false;
        }
        const bool already_invalidated =
            record->force_invalidated.exchange(true, std::memory_order_acq_rel);
        record->credential_force_counted = true;
        increment_stat_locked(&pool_stats::credential_force_invalidated_total);
        if (!already_invalidated) {
            append_invalidated_event_locked(record, invalidated_events);
        }
        return true;
    }

    void mark_record_credential_draining_locked(
        const std::shared_ptr<connection_record<T>>& record,
        clock::time_point now,
        std::vector<connection_event>& invalidated_events) {
        if (!record || current_security_context_.credential_generation.empty() ||
            record->credential_generation == current_security_context_.credential_generation) {
            return;
        }
        record->credential_draining = true;
        if (!record->credential_drain_counted) {
            record->credential_drain_counted = true;
            increment_stat_locked(&pool_stats::credential_drained_total);
        }
        const auto force_after = options_.credentials.force_retire_after;
        record->credential_force_retire_at = force_after.count() <= 0
            ? now
            : ::ucp::detail::saturated_time_add<clock>(now, force_after);
        if (force_after.count() <= 0) {
            mark_record_credential_force_invalidated_locked(record, invalidated_events);
        }
    }

    void enforce_credential_deadlines_locked(
        clock::time_point now,
        std::vector<connection_event>& invalidated_events) {
        for (auto& [id, record] : active_records_) {
            (void)id;
            if (!record || !record->credential_draining ||
                record->credential_force_retire_at == clock::time_point{} ||
                now < record->credential_force_retire_at) {
                continue;
            }
            mark_record_credential_force_invalidated_locked(record, invalidated_events);
        }
    }

    void fire_invalidated_events(const std::vector<connection_event>& events) const noexcept {
        for (const auto& event : events) {
            fire_connection_invalidated(event);
        }
    }

    static std::optional<connection_event> make_connection_event_noexcept(
        std::uint64_t connection_id,
        const std::string& endpoint_id,
        connection_state state) noexcept {
        try {
            return connection_event{connection_id, endpoint_id, state};
        } catch (...) {
            return std::nullopt;
        }
    }

    std::optional<connection_event> make_invalidated_event_locked(
        const std::shared_ptr<connection_record<T>>& record) noexcept {
        if (!record || record->invalidated_event_fired) {
            return std::nullopt;
        }
        auto event = make_connection_event_noexcept(
            record->id, record->endpoint.id, connection_state::broken);
        if (!event) {
            return std::nullopt;
        }
        record->invalidated_event_fired = true;
        return event;
    }

    void append_invalidated_event_locked(
        const std::shared_ptr<connection_record<T>>& record,
        std::vector<connection_event>& events) noexcept {
        auto event = make_invalidated_event_locked(record);
        if (event) {
            try {
                events.push_back(std::move(*event));
            } catch (...) {
            }
        }
    }

    void apply_credential_rotation(security_context next_context) {
        std::vector<std::shared_ptr<connection_record<T>>> to_close;
        std::vector<connection_event> invalidated_events;
        const auto now = clock::now();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            throw_if_closed_locked();
            current_security_context_ = std::move(next_context);
            increment_stat_locked(&pool_stats::credential_rotation_total);

            auto idle = idle_.begin();
            while (idle != idle_.end()) {
                auto record = *idle;
                if (record && record_credentials_obsolete_locked(*record)) {
                    record->state = connection_state::retired;
                    auto& runtime = endpoint_runtime_locked(record->endpoint.id);
                    if (runtime.idle_connections > 0) {
                        --runtime.idle_connections;
                    }
                    increment_stat_locked(&pool_stats::credential_drained_total);
                    increment_stat_locked(&pool_stats::retired_total);
                    to_close.push_back(record);
                    idle = erase_idle_at_locked(idle);
                } else {
                    ++idle;
                }
            }

            for (auto& [id, record] : active_records_) {
                (void)id;
                mark_record_credential_draining_locked(record, now, invalidated_events);
            }
        }
        for (auto& record : to_close) {
            close_record(record);
        }
        fire_invalidated_events(invalidated_events);
        cv_.notify_all();
    }

    void enforce_credential_deadlines() {
        std::vector<connection_event> invalidated_events;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            enforce_credential_deadlines_locked(clock::now(), invalidated_events);
        }
        fire_invalidated_events(invalidated_events);
        if (!invalidated_events.empty()) {
            cv_.notify_all();
        }
    }

    [[nodiscard]] bool stats_enabled() const noexcept {
        return options_.enable_stats && options_.statistics != stats_mode::disabled;
    }

    [[nodiscard]] bool full_stats_enabled() const noexcept {
        return stats_enabled() && options_.statistics == stats_mode::full;
    }

    [[nodiscard]] bool histograms_enabled() const noexcept {
        return full_stats_enabled() && options_.enable_histograms;
    }

    static std::uint64_t saturating_u64_add(
        std::uint64_t lhs,
        std::uint64_t rhs) noexcept {
        if (lhs > std::numeric_limits<std::uint64_t>::max() - rhs) {
            return std::numeric_limits<std::uint64_t>::max();
        }
        return lhs + rhs;
    }

    static void increment_u64_saturated(std::uint64_t& value,
                                        std::uint64_t amount = 1) noexcept {
        value = saturating_u64_add(value, amount);
    }

    void increment_stat_locked(std::uint64_t pool_stats::*field,
                               std::uint64_t amount = 1) noexcept {
        if (stats_enabled()) {
            increment_u64_saturated(stats_.*field, amount);
        }
    }

    void observe_endpoint_latency_locked(endpoint_runtime& runtime,
                                         std::chrono::milliseconds latency) noexcept {
        const auto latency_ms = static_cast<double>(std::max<std::chrono::milliseconds>(
            latency, std::chrono::milliseconds(0)).count());
        if (runtime.latency_sample_count == 0) {
            runtime.ewma_latency_ms = latency_ms;
        } else {
            const auto alpha = std::clamp(options_.latency_routing.ewma_alpha, 0.0, 1.0);
            runtime.ewma_latency_ms =
                alpha * latency_ms + (1.0 - alpha) * runtime.ewma_latency_ms;
        }
        increment_u64_saturated(runtime.latency_sample_count);
    }

    void record_wait_time_locked(std::uint64_t wait_ns) noexcept {
        if (!stats_enabled()) {
            return;
        }
        increment_u64_saturated(stats_.wait_time_total_ns, wait_ns);
        stats_.wait_time_max_ns = std::max(stats_.wait_time_max_ns, wait_ns);
        increment_u64_saturated(stats_.wait_time_sample_total);
        if (!histograms_enabled()) {
            return;
        }
        const auto sample_rate =
            options_.performance.metrics_sampling.wait_time_histogram_sample_rate;
        ++wait_histogram_sample_sequence_;
        if (sample_rate > 1 && wait_histogram_sample_sequence_ % sample_rate != 0) {
            return;
        }
        increment_u64_saturated(stats_.wait_time_histogram.count);
        increment_u64_saturated(stats_.wait_time_histogram.sum_ns, wait_ns);
        for (auto& bucket : stats_.wait_time_histogram.buckets) {
            if (wait_ns <= bucket.upper_bound_ns) {
                increment_u64_saturated(bucket.count);
            }
        }
    }

    std::shared_ptr<waiter_node> make_waiter_locked(const borrow_options& borrow_opts) {
        auto waiter = std::make_shared<waiter_node>();
        waiter->sequence = next_waiter_sequence_++;
        waiter->priority = wait_priority(borrow_opts);
        waiter->lane_key = waiter_lane_key(borrow_opts, options_);
        waiter->options = borrow_opts;
        waiters_.push_back(waiter);
        waiting_requests_ = static_cast<std::uint64_t>(waiters_.size());
        authorize_next_waiter_locked();
        return waiter;
    }

    static std::size_t saturating_size_add(std::size_t lhs, std::size_t rhs) noexcept {
        if (lhs > std::numeric_limits<std::size_t>::max() - rhs) {
            return std::numeric_limits<std::size_t>::max();
        }
        return lhs + rhs;
    }

    static std::uint64_t size_to_u64_saturated(std::size_t value) noexcept {
        constexpr auto max_u64 = std::numeric_limits<std::uint64_t>::max();
        if (value > static_cast<std::size_t>(max_u64)) {
            return max_u64;
        }
        return static_cast<std::uint64_t>(value);
    }

    static std::size_t u64_to_size_saturated(std::uint64_t value) noexcept {
        if constexpr (sizeof(std::size_t) < sizeof(std::uint64_t)) {
            constexpr auto max_size = std::numeric_limits<std::size_t>::max();
            if (value > static_cast<std::uint64_t>(max_size)) {
                return max_size;
            }
        }
        return static_cast<std::size_t>(value);
    }

    std::int64_t wait_priority(const borrow_options& borrow_opts) {
        return static_cast<std::int64_t>(borrow_opts.priority) +
            static_cast<std::int64_t>(tenant_priority_boost_locked(borrow_opts.tenant_id));
    }

    void prefetch_tenant_policy(const std::string& tenant_id) {
        if (tenant_id.empty()) {
            return;
        }
        std::shared_ptr<tenant_policy_provider> provider;
        const auto now = clock::now();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) {
                return;
            }
            const auto found = tenant_runtime_.find(tenant_id);
            if (found != tenant_runtime_.end() &&
                (!found->second.policy_lookup_failed ||
                 now < found->second.next_policy_lookup_at)) {
                return;
            }
            provider = options_.tenant_policy_source;
        }
        if (!provider) {
            return;
        }

        std::optional<tenant_quota> quota;
        bool lookup_failed = false;
        try {
            quota = provider->lookup(tenant_id);
            if (quota) {
                quota->tenant_id = tenant_id;
                validate_tenant_quota_values(*quota);
            }
        } catch (...) {
            lookup_failed = true;
            quota.reset();
        }

        std::lock_guard<std::mutex> lock(mutex_);
        auto found = tenant_runtime_.find(tenant_id);
        if (quota) {
            tenant_runtime runtime;
            if (found != tenant_runtime_.end()) {
                runtime = found->second;
            }
            runtime.quota = std::move(*quota);
            runtime.policy_lookup_failed = false;
            runtime.next_policy_lookup_at = {};
            runtime.circuit_open_until = {};
            tenant_runtime_[tenant_id] = std::move(runtime);
            return;
        }
        if (!lookup_failed) {
            return;
        }
        if (found != tenant_runtime_.end() && !found->second.policy_lookup_failed) {
            return;
        }
        tenant_runtime runtime;
        if (found != tenant_runtime_.end()) {
            runtime = found->second;
        }
        runtime.quota.tenant_id = tenant_id;
        runtime.quota.overflow = quota_overflow_policy::reject;
        runtime.policy_lookup_failed = true;
        runtime.circuit_open_until = now + std::chrono::seconds(1);
        runtime.next_policy_lookup_at = now + std::chrono::seconds(1);
        tenant_runtime_[tenant_id] = std::move(runtime);
    }

    static void append_lane_part(std::ostringstream& out,
                                 std::string_view name,
                                 std::string_view value) {
        if (!value.empty()) {
            out << '|' << name << '=' << value;
        }
    }

    static void append_lane_part(std::ostringstream& out,
                                 std::string_view name,
                                 std::size_t value) {
        if (value != 0) {
            out << '|' << name << '=' << value;
        }
    }

    static void append_lane_part(std::ostringstream& out,
                                 std::string_view name,
                                 int value) {
        if (value != 0) {
            out << '|' << name << '=' << value;
        }
    }

    static void append_lane_list(std::ostringstream& out,
                                 std::string_view name,
                                 const std::vector<std::string>& values) {
        if (values.empty()) {
            return;
        }
        out << '|' << name << '=';
        if (values.size() == 1) {
            out << values.front() << ',';
            return;
        }
        constexpr std::size_t small_lane_list_size = 8;
        if (values.size() <= small_lane_list_size) {
            std::array<std::string_view, small_lane_list_size> canonical{};
            std::size_t count = 0;
            for (const auto& value : values) {
                canonical[count++] = value;
            }
            auto begin = canonical.begin();
            auto end = begin + static_cast<std::ptrdiff_t>(count);
            std::sort(begin, end);
            end = std::unique(begin, end);
            for (auto it = begin; it != end; ++it) {
                out << *it << ',';
            }
            return;
        }
        auto canonical = values;
        std::sort(canonical.begin(), canonical.end());
        canonical.erase(std::unique(canonical.begin(), canonical.end()), canonical.end());
        for (const auto& value : canonical) {
            out << value << ',';
        }
    }

    static void append_consistent_hash_lane(std::ostringstream& out,
                                            const borrow_options& borrow_opts) {
        if (!borrow_opts.shard_key.empty()) {
            append_lane_part(out, "hash_shard", borrow_opts.shard_key);
            return;
        }
        if (!borrow_opts.tenant_id.empty()) {
            append_lane_part(out, "hash_tenant", borrow_opts.tenant_id);
            return;
        }
        if (!borrow_opts.affinity_key.empty()) {
            append_lane_part(out, "hash_affinity", borrow_opts.affinity_key);
            return;
        }
        append_lane_part(out, "hash", borrow_opts.hash_key);
    }

    static bool hard_locality_lane_required(const pool_options& options) noexcept {
        return options.locality.policy == locality_policy::strict_affinity ||
            options.locality.migration == migration_policy::reject_cross_locality;
    }

    static std::string locality_lane_key(const borrow_options& borrow_opts,
                                         const pool_options& options) {
        if (!hard_locality_lane_required(options)) {
            return {};
        }
        if (!borrow_opts.affinity_key.empty()) {
            return borrow_opts.affinity_key;
        }
        if (options.locality.derive_from_shard_key && !borrow_opts.shard_key.empty()) {
            return borrow_opts.shard_key;
        }
        if (options.locality.derive_from_tenant_id && !borrow_opts.tenant_id.empty()) {
            return borrow_opts.tenant_id;
        }
        return {};
    }

    static std::string waiter_lane_key(const borrow_options& borrow_opts,
                                       const pool_options& options) {
        std::ostringstream out;
        out << "scope";
        if (options.routing == routing_policy::read_write_split ||
            options.routing == routing_policy::latency_aware) {
            append_lane_part(out, "intent", static_cast<int>(borrow_opts.intent));
        }
        append_lane_part(out, "endpoint", borrow_opts.endpoint_hint);
        append_lane_part(out, "route", borrow_opts.route_hint);
        append_lane_part(out, "group", borrow_opts.group_hint);
        append_lane_part(out, "region", borrow_opts.region_hint);
        if (options.wait != wait_policy::priority) {
            append_lane_part(out, "tenant", borrow_opts.tenant_id);
        }
        if (options.routing == routing_policy::consistent_hash) {
            append_consistent_hash_lane(out, borrow_opts);
        }
        if (const auto locality_key = locality_lane_key(borrow_opts, options);
            !locality_key.empty()) {
            append_lane_part(out, "locality", locality_key);
        }
        append_lane_part(out, "resource_class", borrow_opts.resource_class);
        append_lane_part(out, "pin", borrow_opts.pin_token);
        append_lane_part(out, "device", borrow_opts.device_id);
        append_lane_part(out, "numa", borrow_opts.numa_node);
        append_lane_part(out, "workload", borrow_opts.workload_tag);
        append_lane_part(out, "exclusive", borrow_opts.require_exclusive ? 1 : 0);
        switch (borrow_opts.affinity.kind) {
            case resource_affinity_kind::thread:
            case resource_affinity_kind::device_id:
            case resource_affinity_kind::workload_tag:
                if (!borrow_opts.affinity.key.empty()) {
                    append_lane_part(out, "affinity_kind",
                                     static_cast<int>(borrow_opts.affinity.kind));
                    append_lane_part(out, "affinity_key", borrow_opts.affinity.key);
                }
                break;
            case resource_affinity_kind::numa_node:
                if (borrow_opts.affinity.numa_node >= 0) {
                    append_lane_part(out, "affinity_kind",
                                     static_cast<int>(borrow_opts.affinity.kind));
                    append_lane_part(out, "affinity_numa", borrow_opts.affinity.numa_node);
                }
                break;
            case resource_affinity_kind::none:
            default:
                break;
        }
        append_lane_list(out, "required_tags", borrow_opts.required_tags);
        append_lane_list(out, "required_capabilities", borrow_opts.required_capabilities);
        append_lane_list(out, "excluded", borrow_opts.excluded_endpoint_ids);
        return out.str();
    }

    void remove_waiter_locked(const std::shared_ptr<waiter_node>& waiter) noexcept {
        if (!waiter) {
            return;
        }
        auto it = std::find(waiters_.begin(), waiters_.end(), waiter);
        if (it != waiters_.end()) {
            waiters_.erase(it);
        }
        waiting_requests_ = static_cast<std::uint64_t>(waiters_.size());
        authorize_next_waiter_locked();
    }

    [[nodiscard]] bool can_attempt_acquire_locked(
        const std::shared_ptr<waiter_node>& waiter) const noexcept {
        if (waiters_.empty()) {
            return true;
        }
        return waiter && waiter->authorized;
    }

    [[nodiscard]] bool waiter_precedes_locked(
        const std::shared_ptr<waiter_node>& candidate,
        const std::shared_ptr<waiter_node>& current) const noexcept {
        if (!candidate) {
            return false;
        }
        if (!current) {
            return true;
        }
        if (options_.wait == wait_policy::priority &&
            candidate->priority != current->priority) {
            return candidate->priority > current->priority;
        }
        return candidate->sequence < current->sequence;
    }

    void authorize_next_waiter_slow_locked() noexcept {
        if (waiters_.empty()) {
            return;
        }
        for (auto& waiter : waiters_) {
            waiter->authorized = false;
        }

        for (const auto& queued : waiters_) {
            bool selected = true;
            for (const auto& other : waiters_) {
                if (other == queued || other->lane_key != queued->lane_key) {
                    continue;
                }
                if (options_.wait == wait_policy::priority) {
                    if (other->priority > queued->priority ||
                        (other->priority == queued->priority &&
                         other->sequence < queued->sequence)) {
                        selected = false;
                        break;
                    }
                } else if (other->sequence < queued->sequence) {
                    selected = false;
                    break;
                }
            }
            if (selected) {
                queued->authorized = true;
            }
        }
    }

    void authorize_next_waiter_locked() noexcept {
        if (waiters_.empty()) {
            return;
        }
        for (auto& waiter : waiters_) {
            waiter->authorized = false;
        }

        try {
            std::unordered_map<std::string_view, std::shared_ptr<waiter_node>> selected_by_lane;
            selected_by_lane.reserve(waiters_.size());
            for (const auto& queued : waiters_) {
                auto [it, inserted] =
                    selected_by_lane.emplace(std::string_view(queued->lane_key), queued);
                if (!inserted && waiter_precedes_locked(queued, it->second)) {
                    it->second = queued;
                }
            }
            for (const auto& [lane, waiter] : selected_by_lane) {
                (void)lane;
                if (waiter) {
                    waiter->authorized = true;
                }
            }
        } catch (...) {
            authorize_next_waiter_slow_locked();
        }
    }

    [[nodiscard]] bool waiter_queue_full_locked() const noexcept {
        return options_.max_pending_waiters > 0 &&
            waiters_.size() >= options_.max_pending_waiters;
    }

    overload_context make_overload_context_locked(const borrow_options& borrow_opts) const {
        overload_context context;
        context.borrow = borrow_opts;
        context.total_connections = total_connections_locked();
        context.idle_connections = idle_.size();
        context.active_connections = active_connections_;
        context.creating_connections = creating_connections_;
        context.waiting_requests = waiting_requests_;
        context.max_connections = options_.max_size;
        context.max_pending_waiters = options_.max_pending_waiters;
        context.active_streams = active_streams_;
        context.stream_capacity = total_stream_capacity_locked();
        context.available_stream_slots = context.stream_capacity > context.active_streams
            ? context.stream_capacity - context.active_streams
            : 0;
        context.max_streams_per_connection =
            size_to_u64_saturated(options_.streams.max_streams_per_connection);
        return context;
    }

    overload_decision decide_custom_overload(const overload_context& context) const noexcept {
        try {
            if (options_.custom_overload) {
                return options_.custom_overload(context);
            }
        } catch (...) {
        }
        return overload_decision{overload_action::reject};
    }

    static bool contains_value(const std::vector<std::string>& values,
                               const std::string& expected) {
        return std::find(values.begin(), values.end(), expected) != values.end();
    }

    static bool contains_all_values(const std::vector<std::string>& values,
                                    const std::vector<std::string>& required) {
        return std::all_of(required.begin(), required.end(), [&](const std::string& item) {
            return contains_value(values, item);
        });
    }

    static void append_unique(std::vector<std::string>& values,
                              const std::vector<std::string>& additions) {
        for (const auto& item : additions) {
            if (!item.empty() && !contains_value(values, item)) {
                values.push_back(item);
            }
        }
    }

    static int priority_class_boost(priority_class priority) noexcept {
        switch (priority) {
            case priority_class::low:
                return -100;
            case priority_class::high:
                return 100;
            case priority_class::critical:
                return 1000;
            case priority_class::normal:
            default:
                return 0;
        }
    }

    int tenant_priority_boost_locked(const std::string& tenant_id) {
        auto* runtime = ensure_tenant_runtime_locked(tenant_id);
        if (!runtime) {
            return 0;
        }
        return priority_class_boost(runtime->quota.priority);
    }

    bool brownout_reject_locked(const borrow_options& borrow_opts) {
        const auto& brownout = options_.resilience.brownout;
        if (!brownout.enabled || brownout.mode == brownout_mode::disabled) {
            return false;
        }
        bool reject = brownout.mode == brownout_mode::reject_new;
        if (brownout.mode == brownout_mode::shed_low_priority) {
            reject = wait_priority(borrow_opts) < brownout.shed_below_priority;
        }
        if (reject) {
            increment_stat_locked(&pool_stats::brownout_rejected_total);
        }
        return reject;
    }

    tenant_runtime* ensure_tenant_runtime_locked(const std::string& tenant_id) {
        if (tenant_id.empty()) {
            return nullptr;
        }
        auto found = tenant_runtime_.find(tenant_id);
        if (found != tenant_runtime_.end()) {
            return &found->second;
        }
        if (options_.max_active_per_tenant == 0) {
            return nullptr;
        }
        tenant_runtime runtime;
        runtime.quota.tenant_id = tenant_id;
        runtime.quota.max_active = options_.max_active_per_tenant;
        runtime.quota.overflow = quota_overflow_policy::queue;
        auto [it, inserted] = tenant_runtime_.emplace(tenant_id, std::move(runtime));
        (void)inserted;
        return &it->second;
    }

    const tenant_runtime* find_tenant_runtime_locked(const std::string& tenant_id) const {
        if (tenant_id.empty()) {
            return nullptr;
        }
        auto found = tenant_runtime_.find(tenant_id);
        return found == tenant_runtime_.end() ? nullptr : &found->second;
    }

    bool tenant_circuit_open_locked(const tenant_runtime& runtime, clock::time_point now) const {
        return runtime.circuit_open_until > now;
    }

    bool tenant_capacity_available_locked(const borrow_options& borrow_opts) {
        if (borrow_opts.tenant_id.empty()) {
            return true;
        }
        auto* runtime = ensure_tenant_runtime_locked(borrow_opts.tenant_id);
        if (!runtime) {
            return true;
        }
        if (tenant_circuit_open_locked(*runtime, clock::now())) {
            return false;
        }
        if (runtime->quota.max_active == 0) {
            return true;
        }
        auto limit = runtime->quota.max_active;
        if (runtime->quota.overflow == quota_overflow_policy::borrow_from_shared) {
            limit = saturating_size_add(limit, runtime->quota.burst_active);
        }
        return runtime->active_connections < limit;
    }

    bool tenant_overflow_reject_locked(const borrow_options& borrow_opts) {
        if (borrow_opts.tenant_id.empty()) {
            return false;
        }
        auto* runtime = ensure_tenant_runtime_locked(borrow_opts.tenant_id);
        if (!runtime) {
            return false;
        }
        const auto now = clock::now();
        if (tenant_circuit_open_locked(*runtime, now)) {
            ++runtime->rejected_total;
            return true;
        }
        if (runtime->quota.max_active == 0 ||
            runtime->active_connections < runtime->quota.max_active) {
            return false;
        }
        switch (runtime->quota.overflow) {
            case quota_overflow_policy::reject:
                ++runtime->rejected_total;
                return true;
            case quota_overflow_policy::shed_low_priority:
                if (wait_priority(borrow_opts) < priority_class_boost(priority_class::high)) {
                    ++runtime->rejected_total;
                    return true;
                }
                return false;
            case quota_overflow_policy::borrow_from_shared:
            case quota_overflow_policy::queue:
            default:
                return false;
        }
    }

    void retain_active_tenant_locked(connection_record<T>& record,
                                     const borrow_options& borrow_opts) {
        std::string tenant_id = borrow_opts.tenant_id;
        prepare_active_tenant_locked(tenant_id);
        retain_active_tenant_prepared_locked(record, tenant_id);
    }

    void prepare_active_tenant_locked(const std::string& tenant_id) {
        if (tenant_id.empty()) {
            return;
        }
        tenant_active_counts_.try_emplace(tenant_id, 0);
        (void)ensure_tenant_runtime_locked(tenant_id);
    }

    void retain_active_tenant_prepared_locked(connection_record<T>& record,
                                             std::string& tenant_id) noexcept {
        if (tenant_id.empty()) {
            record.tenant_id.clear();
            return;
        }
        record.tenant_id.swap(tenant_id);
        auto active = tenant_active_counts_.find(record.tenant_id);
        if (active != tenant_active_counts_.end()) {
            increment_u64_saturated(active->second);
        }
        auto runtime = tenant_runtime_.find(record.tenant_id);
        if (runtime != tenant_runtime_.end()) {
            increment_u64_saturated(runtime->second.active_connections);
        }
    }

    void release_active_tenant_locked(connection_record<T>& record) noexcept {
        if (record.tenant_id.empty()) {
            return;
        }
        auto found = tenant_active_counts_.find(record.tenant_id);
        if (found != tenant_active_counts_.end()) {
            if (found->second > 0) {
                --found->second;
            }
            if (found->second == 0) {
                tenant_active_counts_.erase(found);
            }
        }
        auto runtime = tenant_runtime_.find(record.tenant_id);
        if (runtime != tenant_runtime_.end() && runtime->second.active_connections > 0) {
            --runtime->second.active_connections;
        }
        record.tenant_id.clear();
    }

    void retain_stream_tenant_locked(connection_record<T>& record,
                                     const std::string& tenant_id) {
        std::string stream_reuse_tenant_id = record.stream_reuse_tenant_id;
        if (!options_.protocol.allow_cross_tenant_reuse &&
            stream_reuse_tenant_id.empty()) {
            stream_reuse_tenant_id = tenant_id;
        }
        prepare_stream_tenant_locked(record, tenant_id);
        retain_stream_tenant_prepared_locked(record, tenant_id, stream_reuse_tenant_id);
    }

    void prepare_stream_tenant_locked(connection_record<T>& record,
                                      const std::string& tenant_id) {
        if (tenant_id.empty()) {
            return;
        }
        record.active_stream_tenants.try_emplace(tenant_id, 0);
        prepare_active_tenant_locked(tenant_id);
    }

    void retain_stream_tenant_prepared_locked(connection_record<T>& record,
                                             const std::string& tenant_id,
                                             std::string& stream_reuse_tenant_id) noexcept {
        record.stream_reuse_tenant_id.swap(stream_reuse_tenant_id);
        if (tenant_id.empty()) {
            return;
        }
        auto stream_tenant = record.active_stream_tenants.find(tenant_id);
        if (stream_tenant != record.active_stream_tenants.end()) {
            increment_u64_saturated(stream_tenant->second);
        }
        auto active = tenant_active_counts_.find(tenant_id);
        if (active != tenant_active_counts_.end()) {
            increment_u64_saturated(active->second);
        }
        auto runtime = tenant_runtime_.find(tenant_id);
        if (runtime != tenant_runtime_.end()) {
            increment_u64_saturated(runtime->second.active_connections);
        }
    }

    void release_stream_tenant_locked(connection_record<T>& record,
                                      const std::string& tenant_id) noexcept {
        if (tenant_id.empty()) {
            return;
        }
        auto stream_tenant = record.active_stream_tenants.find(tenant_id);
        if (stream_tenant != record.active_stream_tenants.end()) {
            if (stream_tenant->second > 0) {
                --stream_tenant->second;
            }
            if (stream_tenant->second == 0) {
                record.active_stream_tenants.erase(stream_tenant);
            }
        }
        auto active = tenant_active_counts_.find(tenant_id);
        if (active != tenant_active_counts_.end()) {
            if (active->second > 0) {
                --active->second;
            }
            if (active->second == 0) {
                tenant_active_counts_.erase(active);
            }
        }
        auto runtime = tenant_runtime_.find(tenant_id);
        if (runtime != tenant_runtime_.end() && runtime->second.active_connections > 0) {
            --runtime->second.active_connections;
        }
    }

    bool stream_tenant_reuse_allowed_locked(const connection_record<T>& record,
                                            const std::string& tenant_id) const {
        if (options_.protocol.allow_cross_tenant_reuse) {
            return true;
        }
        if (record.active_stream_tenants.empty()) {
            return tenant_id.empty();
        }
        if (tenant_id.empty()) {
            return false;
        }
        return record.active_stream_tenants.size() == 1 &&
            record.active_stream_tenants.find(tenant_id) != record.active_stream_tenants.end();
    }

    std::vector<std::string> combined_record_tags_locked(
        const connection_record<T>& record) const {
        auto tags = record.tags;
        append_unique(tags, record.runtime_tags);
        return tags;
    }

    bool pin_token_active_locked(const std::string& pin_token) const {
        if (pin_token.empty()) {
            return false;
        }
        return std::any_of(active_records_.begin(), active_records_.end(), [&](const auto& entry) {
            return entry.second && entry.second->pin_token == pin_token;
        });
    }

    bool pin_token_owned_locked(const std::string& pin_token) const {
        if (pin_token.empty()) {
            return false;
        }
        if (pin_token_active_locked(pin_token)) {
            return true;
        }
        return std::any_of(idle_.begin(), idle_.end(), [&](const auto& record) {
            return record && record->pin_token == pin_token;
        });
    }

    bool endpoint_allows_tenant(const endpoint_config& endpoint,
                                const std::string& tenant_id) const {
        return tenant_id.empty() ||
            endpoint.tenant_ids.empty() ||
            contains_value(endpoint.tenant_ids, tenant_id);
    }

    bool endpoint_has_required_tags(const endpoint_config& endpoint,
                                    const borrow_options& borrow_opts) const {
        return contains_all_values(endpoint.tags, borrow_opts.required_tags);
    }

    bool endpoint_has_required_capabilities(const endpoint_config& endpoint,
                                            const borrow_options& borrow_opts) const {
        return contains_all_values(endpoint.capability_tags, borrow_opts.required_capabilities);
    }

    bool endpoint_is_excluded(const endpoint_config& endpoint,
                              const borrow_options& borrow_opts) const {
        return contains_value(borrow_opts.excluded_endpoint_ids, endpoint.id);
    }

    void prepare_shadow_options(const borrow_options& primary_options,
                                const std::string& primary_endpoint_id,
                                borrow_options& shadow_options) const {
        if (shadow_options.resource_class.empty()) {
            shadow_options.resource_class = primary_options.resource_class;
        }
        if (shadow_options.required_capabilities.empty()) {
            shadow_options.required_capabilities = primary_options.required_capabilities;
        }
        if (shadow_options.intent == borrow_intent::any) {
            shadow_options.intent = primary_options.intent;
        }
        shadow_options.shadow_request = true;
        shadow_options.pin_token.clear();
        if (!primary_endpoint_id.empty() &&
            !contains_value(shadow_options.excluded_endpoint_ids, primary_endpoint_id)) {
            shadow_options.excluded_endpoint_ids.push_back(primary_endpoint_id);
        }
    }

    bool endpoint_matches_heterogeneous_options(const endpoint_config& endpoint,
                                                const borrow_options& borrow_opts) const {
        if (endpoint_is_excluded(endpoint, borrow_opts)) {
            return false;
        }
        if (!borrow_opts.resource_class.empty() &&
            endpoint.resource_class != borrow_opts.resource_class) {
            return false;
        }
        if (!endpoint_has_required_capabilities(endpoint, borrow_opts)) {
            return false;
        }
        if (borrow_opts.shadow_request) {
            return endpoint.compatibility.allow_shadow;
        }
        return endpoint.compatibility.allow_primary;
    }

    bool endpoint_supports_workload_tag(const endpoint_config& endpoint,
                                        const std::string& workload_tag) const {
        if (workload_tag.empty()) {
            return true;
        }
        return contains_value(endpoint.device.workload_tags, workload_tag) ||
            contains_value(endpoint.tags, workload_tag);
    }

    bool endpoint_matches_affinity(const endpoint_config& endpoint,
                                   const resource_affinity& affinity) const {
        switch (affinity.kind) {
            case resource_affinity_kind::thread:
                return affinity.key.empty() ||
                    endpoint.affinity.key.empty() ||
                    endpoint.affinity.key == affinity.key;
            case resource_affinity_kind::numa_node:
                return affinity.numa_node < 0 ||
                    endpoint.device.numa_node < 0 ||
                    endpoint.device.numa_node == affinity.numa_node;
            case resource_affinity_kind::device_id:
                return affinity.key.empty() || endpoint.device.device_id == affinity.key;
            case resource_affinity_kind::workload_tag:
                return endpoint_supports_workload_tag(endpoint, affinity.key);
            case resource_affinity_kind::none:
            default:
                return true;
        }
    }

    bool endpoint_matches_resource_options(const endpoint_config& endpoint,
                                           const borrow_options& borrow_opts) const {
        if (!endpoint_matches_heterogeneous_options(endpoint, borrow_opts)) {
            return false;
        }
        if (!endpoint.device.online) {
            return false;
        }
        if (borrow_opts.require_exclusive &&
            endpoint.exclusivity != exclusive_resource_policy::exclusive) {
            return false;
        }
        if (!borrow_opts.device_id.empty() &&
            endpoint.device.device_id != borrow_opts.device_id) {
            return false;
        }
        if (borrow_opts.numa_node >= 0 &&
            endpoint.device.numa_node >= 0 &&
            endpoint.device.numa_node != borrow_opts.numa_node) {
            return false;
        }
        if (!endpoint_supports_workload_tag(endpoint, borrow_opts.workload_tag)) {
            return false;
        }
        return endpoint_matches_affinity(endpoint, borrow_opts.affinity);
    }

    std::size_t route_hash(const borrow_options& borrow_opts) const {
        if (!borrow_opts.shard_key.empty()) {
            return std::hash<std::string>{}(borrow_opts.shard_key);
        }
        if (!borrow_opts.tenant_id.empty()) {
            return std::hash<std::string>{}(borrow_opts.tenant_id);
        }
        if (!borrow_opts.affinity_key.empty()) {
            return std::hash<std::string>{}(borrow_opts.affinity_key);
        }
        return borrow_opts.hash_key;
    }

    bool endpoint_matches_scope_options(const endpoint_config& endpoint,
                                        const borrow_options& borrow_opts,
        bool ignore_group_route,
        bool ignore_region) const {
        if (!borrow_opts.endpoint_hint.empty() &&
            endpoint.id != borrow_opts.endpoint_hint) {
            return false;
        }
        if (!ignore_group_route &&
            !borrow_opts.route_hint.empty() &&
            endpoint.id != borrow_opts.route_hint &&
            endpoint.group != borrow_opts.route_hint) {
            return false;
        }
        if (!ignore_group_route &&
            !borrow_opts.group_hint.empty() && endpoint.group != borrow_opts.group_hint) {
            return false;
        }
        if (!ignore_region &&
            !borrow_opts.region_hint.empty() && endpoint.region != borrow_opts.region_hint) {
            return false;
        }
        if (!endpoint_allows_tenant(endpoint, borrow_opts.tenant_id)) {
            return false;
        }
        if (!endpoint_matches_resource_options(endpoint, borrow_opts)) {
            return false;
        }
        if (options_.routing == routing_policy::read_write_split ||
            options_.routing == routing_policy::latency_aware) {
            if (borrow_opts.intent == borrow_intent::read) {
                return endpoint.role == endpoint_role::read || endpoint.role == endpoint_role::any;
            }
            if (borrow_opts.intent == borrow_intent::write) {
                return endpoint.role == endpoint_role::write || endpoint.role == endpoint_role::any;
            }
        }
        return true;
    }

    bool endpoint_matches_base_options(const endpoint_config& endpoint,
                                       const borrow_options& borrow_opts) const {
        return endpoint_matches_scope_options(endpoint, borrow_opts, false, false);
    }

    bool endpoint_matches_latency_fallback_options(const endpoint_config& endpoint,
                                                   const borrow_options& borrow_opts) const {
        switch (options_.latency_routing.fallback) {
            case fallback_mode::same_group:
                return endpoint_matches_scope_options(endpoint, borrow_opts, false, true);
            case fallback_mode::same_region:
                return endpoint_matches_scope_options(endpoint, borrow_opts, true, false);
            case fallback_mode::any_healthy:
                return endpoint_matches_scope_options(endpoint, borrow_opts, true, true);
            case fallback_mode::fail_fast:
            default:
                return false;
        }
    }

    std::optional<std::string> consistent_hash_endpoint_id(const borrow_options& borrow_opts) const {
        std::vector<endpoint_config> candidates;
        candidates.reserve(options_.endpoints.size());
        for (const auto& endpoint : options_.endpoints) {
            if (endpoint_matches_base_options(endpoint, borrow_opts)) {
                candidates.push_back(endpoint);
            }
        }
        if (candidates.empty()) {
            return std::nullopt;
        }
        return candidates[route_hash(borrow_opts) % candidates.size()].id;
    }

    bool endpoint_matches_borrow_options(const endpoint_config& endpoint,
                                         const borrow_options& borrow_opts) const {
        if (!endpoint_matches_base_options(endpoint, borrow_opts)) {
            return false;
        }
        if (options_.routing == routing_policy::consistent_hash &&
            borrow_opts.endpoint_hint.empty()) {
            const auto expected = consistent_hash_endpoint_id(borrow_opts);
            return !expected || endpoint.id == *expected;
        }
        return true;
    }

    const endpoint_config* find_configured_endpoint_locked(const std::string& endpoint_id) const {
        if (endpoint_id.empty()) {
            return nullptr;
        }
        auto found = std::find_if(options_.endpoints.begin(), options_.endpoints.end(),
                                  [&](const endpoint_config& endpoint) {
                                      return endpoint.id == endpoint_id;
                                  });
        return found == options_.endpoints.end() ? nullptr : &*found;
    }

    std::string fallback_source_endpoint_id(const borrow_options& borrow_opts) const {
        if (!borrow_opts.endpoint_hint.empty()) {
            return borrow_opts.endpoint_hint;
        }
        if (!borrow_opts.route_hint.empty() &&
            find_configured_endpoint_locked(borrow_opts.route_hint)) {
            return borrow_opts.route_hint;
        }
        return {};
    }

    borrow_options fallback_chain_borrow_options(borrow_options borrow_opts) const {
        const auto source = fallback_source_endpoint_id(borrow_opts);
        if (!source.empty() && borrow_opts.route_hint == source) {
            borrow_opts.route_hint.clear();
        }
        borrow_opts.endpoint_hint.clear();
        return borrow_opts;
    }

    bool fallback_source_needs_fallback_locked(const std::string& source_id,
                                               clock::time_point now) {
        return !source_id.empty() &&
            (endpoint_unavailable_locked(source_id) ||
             endpoint_circuit_open_locked(source_id, now));
    }

    std::vector<std::string> fallback_chain_for_borrow_locked(
        const borrow_options& borrow_opts,
        clock::time_point now) {
        const auto source = fallback_source_endpoint_id(borrow_opts);
        const auto* endpoint = find_configured_endpoint_locked(source);
        if (!endpoint || endpoint->fallback_chain.empty() ||
            !fallback_source_needs_fallback_locked(source, now)) {
            return {};
        }
        return endpoint->fallback_chain;
    }

    bool endpoint_matches_fallback_chain_options(
        const endpoint_config& endpoint,
        const borrow_options& borrow_opts,
        const std::vector<std::string>& chain) {
        if (!contains_value(chain, endpoint.id)) {
            return false;
        }
        return endpoint_matches_borrow_options(
            endpoint,
            fallback_chain_borrow_options(borrow_opts));
    }

    bool endpoint_matches_fallback_chain_options(const endpoint_config& endpoint,
                                                 const borrow_options& borrow_opts,
                                                 clock::time_point now) {
        return endpoint_matches_fallback_chain_options(
            endpoint, borrow_opts, fallback_chain_for_borrow_locked(borrow_opts, now));
    }

    struct locality_update_plan {
        std::string key;
        bool warm_reuse = false;
        bool migration = false;
    };

    bool locality_enabled_locked() const noexcept {
        return options_.locality.policy != locality_policy::disabled;
    }

    std::string affinity_key_for_borrow_locked(const borrow_options& borrow_opts) const {
        if (!borrow_opts.affinity_key.empty()) {
            return borrow_opts.affinity_key;
        }
        if (options_.locality.derive_from_shard_key && !borrow_opts.shard_key.empty()) {
            return borrow_opts.shard_key;
        }
        if (options_.locality.derive_from_tenant_id && !borrow_opts.tenant_id.empty()) {
            return borrow_opts.tenant_id;
        }
        return {};
    }

    bool record_warm_metadata_valid_locked(const connection_record<T>& record,
                                           clock::time_point now) const noexcept {
        if (record.affinity_key.empty()) {
            return false;
        }
        const auto ttl = options_.locality.warm_score_ttl;
        if (ttl.count() == 0) {
            return true;
        }
        if (record.affinity_touched_at == clock::time_point{}) {
            return false;
        }
        if (now <= record.affinity_touched_at) {
            return true;
        }
        return now - record.affinity_touched_at <= ttl;
    }

    locality_update_plan make_locality_update_plan_locked(
        const connection_record<T>& record,
        const borrow_options& borrow_opts,
        clock::time_point now) const {
        locality_update_plan plan;
        if (!locality_enabled_locked()) {
            return plan;
        }
        plan.key = affinity_key_for_borrow_locked(borrow_opts);
        if (plan.key.empty()) {
            return plan;
        }
        const bool had_valid_affinity = record_warm_metadata_valid_locked(record, now);
        if (record.affinity_key == plan.key && had_valid_affinity) {
            plan.warm_reuse = true;
            return plan;
        }
        plan.migration = !record.affinity_key.empty() && had_valid_affinity;
        return plan;
    }

    void apply_locality_update_plan_locked(connection_record<T>& record,
                                           locality_update_plan& plan,
                                           clock::time_point now) noexcept {
        if (plan.key.empty()) {
            return;
        }
        if (plan.warm_reuse) {
            record.warm_reuse_count = saturating_u64_add(record.warm_reuse_count, 1);
            record.affinity_touched_at = now;
            increment_stat_locked(&pool_stats::warm_reuse_total);
            return;
        }
        if (plan.migration) {
            increment_stat_locked(&pool_stats::affinity_migration_total);
        }
        record.affinity_key.swap(plan.key);
        record.affinity_touched_at = now;
        record.warm_reuse_count = 0;
    }

    double record_warm_score_locked(const connection_record<T>& record,
                                    clock::time_point now) const noexcept {
        if (!record_warm_metadata_valid_locked(record, now)) {
            return 0.0;
        }
        return 1.0 + static_cast<double>(record.warm_reuse_count);
    }

    bool record_matches_locality_locked(const connection_record<T>& record,
                                        const std::string& requested_key,
                                        clock::time_point now) {
        if (!locality_enabled_locked() || requested_key.empty() ||
            !record_warm_metadata_valid_locked(record, now) ||
            record.affinity_key == requested_key) {
            return true;
        }
        if (options_.locality.policy == locality_policy::strict_affinity ||
            options_.locality.migration == migration_policy::reject_cross_locality) {
            increment_stat_locked(&pool_stats::locality_rejected_total);
            return false;
        }
        return true;
    }

    bool stream_record_matches_locality_locked(const connection_record<T>& record,
                                               const borrow_options& borrow_opts,
                                               clock::time_point now) {
        const auto requested_key = affinity_key_for_borrow_locked(borrow_opts);
        if (!locality_enabled_locked() || requested_key.empty() ||
            !record_warm_metadata_valid_locked(record, now) ||
            record.affinity_key == requested_key) {
            return true;
        }
        increment_stat_locked(&pool_stats::locality_rejected_total);
        return false;
    }

    bool record_matches_borrow_options(const std::shared_ptr<connection_record<T>>& record,
                                       const borrow_options& borrow_opts,
                                       clock::time_point now) {
        if (!record || !endpoint_matches_borrow_options(record->endpoint, borrow_opts)) {
            return false;
        }
        if (record->credential_draining || record_credentials_obsolete_locked(*record)) {
            return false;
        }
        if (record->pin_token != borrow_opts.pin_token && !record->pin_token.empty()) {
            return false;
        }
        if (!endpoint_has_required_tags(record->endpoint, borrow_opts)) {
            return false;
        }
        if (endpoint_unavailable_locked(record->endpoint.id)) {
            return false;
        }
        if (!record_matches_locality_locked(
                *record, affinity_key_for_borrow_locked(borrow_opts), now)) {
            return false;
        }
        return !endpoint_circuit_open_locked(record->endpoint.id, now);
    }

    bool record_matches_latency_fallback_options(const std::shared_ptr<connection_record<T>>& record,
                                                 const borrow_options& borrow_opts,
                                                 clock::time_point now) {
        if (!record || !endpoint_matches_latency_fallback_options(record->endpoint, borrow_opts)) {
            return false;
        }
        if (record->credential_draining || record_credentials_obsolete_locked(*record)) {
            return false;
        }
        if (record->pin_token != borrow_opts.pin_token && !record->pin_token.empty()) {
            return false;
        }
        if (!endpoint_has_required_tags(record->endpoint, borrow_opts)) {
            return false;
        }
        if (endpoint_unavailable_locked(record->endpoint.id)) {
            return false;
        }
        if (!record_matches_locality_locked(
                *record, affinity_key_for_borrow_locked(borrow_opts), now)) {
            return false;
        }
        return !endpoint_circuit_open_locked(record->endpoint.id, now);
    }

    bool record_matches_fallback_chain_options(const std::shared_ptr<connection_record<T>>& record,
                                               const borrow_options& borrow_opts,
                                               clock::time_point now,
                                               const std::vector<std::string>& chain) {
        if (!record ||
            !endpoint_matches_fallback_chain_options(record->endpoint, borrow_opts, chain)) {
            return false;
        }
        if (record->credential_draining || record_credentials_obsolete_locked(*record)) {
            return false;
        }
        if (record->pin_token != borrow_opts.pin_token && !record->pin_token.empty()) {
            return false;
        }
        if (!endpoint_has_required_tags(record->endpoint, borrow_opts)) {
            return false;
        }
        if (endpoint_unavailable_locked(record->endpoint.id)) {
            return false;
        }
        if (!record_matches_locality_locked(
                *record, affinity_key_for_borrow_locked(borrow_opts), now)) {
            return false;
        }
        return !endpoint_circuit_open_locked(record->endpoint.id, now);
    }

    bool record_matches_fallback_chain_options(const std::shared_ptr<connection_record<T>>& record,
                                               const borrow_options& borrow_opts,
                                               clock::time_point now) {
        return record_matches_fallback_chain_options(
            record, borrow_opts, now, fallback_chain_for_borrow_locked(borrow_opts, now));
    }

    std::size_t stream_capacity_for_endpoint_locked(const endpoint_config& endpoint) const noexcept {
        if (endpoint.exclusivity == exclusive_resource_policy::exclusive) {
            return 1;
        }
        const auto configured = endpoint.stream_capacity == 0
            ? options_.streams.max_streams_per_connection
            : endpoint.stream_capacity;
        return std::max<std::size_t>(configured, 1);
    }

    std::size_t stream_capacity_for_record_locked(const connection_record<T>& record) const noexcept {
        return stream_capacity_for_endpoint_locked(record.endpoint);
    }

    std::uint64_t total_stream_capacity_locked() const noexcept {
        std::uint64_t capacity = 0;
        for (const auto& [id, record] : active_records_) {
            (void)id;
            if (!record || record->active_streams == 0 || record->stream_draining) {
                continue;
            }
            capacity = saturating_u64_add(
                capacity, size_to_u64_saturated(stream_capacity_for_record_locked(*record)));
        }
        return capacity;
    }

    bool record_can_accept_stream_locked(const std::shared_ptr<connection_record<T>>& record,
                                         const borrow_options& borrow_opts,
                                         clock::time_point now,
                                         bool fallback) {
        if (!record ||
            record->state != connection_state::active ||
            record->active_streams == 0 ||
            record->stream_draining ||
            record->credential_draining ||
            record->force_invalidated.load(std::memory_order_acquire) ||
            record->active_streams >= stream_capacity_for_record_locked(*record)) {
            return false;
        }
        if (!tenant_capacity_available_locked(borrow_opts)) {
            return false;
        }
        if (!borrow_opts.pin_token.empty()) {
            if (record->pin_token.empty() || record->pin_token != borrow_opts.pin_token) {
                return false;
            }
        }
        if (!stream_tenant_reuse_allowed_locked(*record, borrow_opts.tenant_id)) {
            return false;
        }
        if (!stream_record_matches_locality_locked(*record, borrow_opts, now)) {
            return false;
        }
        return fallback
            ? record_matches_latency_fallback_options(record, borrow_opts, now)
            : record_matches_borrow_options(record, borrow_opts, now);
    }

    void activate_stream_slot_locked(const std::shared_ptr<connection_record<T>>& record,
                                     clock::time_point started,
                                     const borrow_options& borrow_opts) {
        const auto now = clock::now();
        std::vector<std::string> runtime_tags = record->runtime_tags;
        append_unique(runtime_tags, borrow_opts.attach_tags);
        std::string pin_token = record->pin_token;
        if (!borrow_opts.pin_token.empty()) {
            pin_token = borrow_opts.pin_token;
        }
        std::string stream_reuse_tenant_id = record->stream_reuse_tenant_id;
        if (!options_.protocol.allow_cross_tenant_reuse &&
            stream_reuse_tenant_id.empty()) {
            stream_reuse_tenant_id = borrow_opts.tenant_id;
        }
        auto locality_plan = make_locality_update_plan_locked(*record, borrow_opts, now);
        auto& runtime = endpoint_runtime_locked(record->endpoint.id);
        prepare_stream_tenant_locked(*record, borrow_opts.tenant_id);

        record->active_streams = saturating_size_add(record->active_streams, 1);
        increment_u64_saturated(active_streams_);
        increment_u64_saturated(runtime.active_streams);
        record->runtime_tags.swap(runtime_tags);
        record->pin_token.swap(pin_token);
        retain_stream_tenant_prepared_locked(
            *record, borrow_opts.tenant_id, stream_reuse_tenant_id);
        apply_locality_update_plan_locked(*record, locality_plan, now);
        record_endpoint_success_locked(record->endpoint.id);
        increment_stat_locked(&pool_stats::borrowed_stream_total);
        const auto wait_ns = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(now - started).count());
        record_wait_time_locked(wait_ns);
    }

    std::shared_ptr<connection_record<T>> take_stream_slot_locked(
        const borrow_options& borrow_opts,
        clock::time_point now,
        clock::time_point started) {
        auto select = [&](bool fallback) -> std::shared_ptr<connection_record<T>> {
            std::shared_ptr<connection_record<T>> selected;
            double selected_score = std::numeric_limits<double>::max();
            for (const auto& [id, record] : active_records_) {
                (void)id;
                if (!record_can_accept_stream_locked(record, borrow_opts, now, fallback)) {
                    continue;
                }
                if (!borrow_opts.pin_token.empty() &&
                    record->pin_token.empty() &&
                    pin_token_owned_locked(borrow_opts.pin_token)) {
                    continue;
                }
                if (options_.routing != routing_policy::latency_aware) {
                    selected = record;
                    break;
                }
                const auto score = endpoint_latency_score_locked(record->endpoint.id, now);
                if (!selected || score < selected_score ||
                    (score == selected_score && record->endpoint.id < selected->endpoint.id)) {
                    selected = record;
                    selected_score = score;
                }
            }
            return selected;
        };

        auto selected = select(false);
        if (!selected &&
            options_.routing == routing_policy::latency_aware &&
            options_.latency_routing.fallback != fallback_mode::fail_fast) {
            selected = select(true);
        }
        if (!selected) {
            return {};
        }
        activate_stream_slot_locked(selected, started, borrow_opts);
        return selected;
    }

    bool has_stream_slot_locked(const borrow_options& borrow_opts, clock::time_point now) {
        return std::any_of(active_records_.begin(), active_records_.end(), [&](const auto& entry) {
            return record_can_accept_stream_locked(entry.second, borrow_opts, now, false);
        }) ||
            (options_.routing == routing_policy::latency_aware &&
             options_.latency_routing.fallback != fallback_mode::fail_fast &&
             std::any_of(active_records_.begin(), active_records_.end(), [&](const auto& entry) {
                 return record_can_accept_stream_locked(entry.second, borrow_opts, now, true);
             }));
    }

    bool has_physical_borrow_candidate_for_stream_locked(const borrow_options& borrow_opts,
                                                         clock::time_point now) {
        if (has_idle_match_locked(borrow_opts, now)) {
            return true;
        }
        return options_.streams.create_new_connection_on_saturation &&
            has_create_candidate_locked(borrow_opts, now);
    }

    stream_lease<T> adopt_borrowed_as_stream(borrowed_connection<T>&& borrowed,
                                             const borrow_options& borrow_opts) {
        auto state = borrowed.state_;
        auto record = borrowed.record_;
        std::string tenant_id = borrow_opts.tenant_id;

        {
            std::lock_guard<std::mutex> lock(mutex_);
            std::string stream_reuse_tenant_id = record->stream_reuse_tenant_id;
            if (!options_.protocol.allow_cross_tenant_reuse &&
                stream_reuse_tenant_id.empty()) {
                stream_reuse_tenant_id = tenant_id;
            }
            auto& runtime = endpoint_runtime_locked(record->endpoint.id);
            prepare_stream_tenant_locked(*record, tenant_id);
            release_active_tenant_locked(*record);
            record->active_streams = 1;
            increment_u64_saturated(active_streams_);
            increment_u64_saturated(runtime.active_streams);
            retain_stream_tenant_prepared_locked(*record, tenant_id, stream_reuse_tenant_id);
            increment_stat_locked(&pool_stats::borrowed_stream_total);
        }
        borrowed.state_.reset();
        borrowed.record_.reset();
        borrowed.lease_generation_ = 0;
        borrowed.invalidated_ = false;
        cv_.notify_all();
        return stream_lease<T>(std::move(state), std::move(record), std::move(tenant_id));
    }

    std::optional<borrowed_connection<T>> try_borrow_existing_physical(
        const borrow_options& borrow_opts) {
        const auto started = clock::now();
        while (true) {
            std::shared_ptr<connection_record<T>> record;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                throw_if_closed_locked();
                record = take_idle_locked(borrow_opts, clock::now());
            }
            if (!record) {
                return std::nullopt;
            }
            if (!validate_borrowed_record(record, false)) {
                retire_checked_record(record);
                continue;
            }
            try {
                return activate_record(record, started, borrow_opts);
            } catch (const borrow_timeout&) {
                continue;
            }
        }
    }

    std::optional<stream_lease<T>> acquire_stream(clock::time_point deadline,
                                                  bool wait,
        const borrow_options& borrow_opts,
        std::stop_token stop_token) {
        prefetch_tenant_policy(borrow_opts.tenant_id);
        const auto started = clock::now();
        class waiter_guard {
        public:
            explicit waiter_guard(pool_state& state) : state_(state) {}
            waiter_guard(const waiter_guard&) = delete;
            waiter_guard& operator=(const waiter_guard&) = delete;
            ~waiter_guard() {
                release();
            }

            [[nodiscard]] bool active() const noexcept {
                return active_;
            }

            [[nodiscard]] const std::shared_ptr<waiter_node>& node() const noexcept {
                return node_;
            }

            void activate_locked(const borrow_options& options) {
                node_ = state_.make_waiter_locked(options);
                active_ = true;
            }

            bool release_locked() noexcept {
                if (!active_) {
                    return false;
                }
                state_.remove_waiter_locked(node_);
                node_.reset();
                active_ = false;
                return true;
            }

            void release() noexcept {
                if (!active_) {
                    return;
                }
                bool released = false;
                {
                    std::lock_guard<std::mutex> lock(state_.mutex_);
                    released = release_locked();
                }
                if (released) {
                    state_.cv_.notify_all();
                }
            }

        private:
            pool_state& state_;
            std::shared_ptr<waiter_node> node_;
            bool active_ = false;
        };

        waiter_guard waiter(*this);
        std::optional<overload_decision> pending_custom_decision;
        while (true) {
            std::shared_ptr<connection_record<T>> stream_record;
            bool use_physical_borrow = false;
            bool should_wait = false;
            bool need_custom_decision = false;
            overload_context custom_context;
            std::optional<borrow_event> queued_event;
            std::optional<borrow_event> acquired_event;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                throw_if_closed_locked();
                const auto now = clock::now();

                if (stop_token.stop_requested()) {
                    const bool released = waiter.release_locked();
                    increment_stat_locked(&pool_stats::borrow_cancelled_total);
                    if (released) {
                        cv_.notify_all();
                    }
                    return std::nullopt;
                }

                const bool deadline_expired = wait &&
                    deadline != clock::time_point{} &&
                    now >= deadline;

                if (brownout_reject_locked(borrow_opts)) {
                    const bool released = waiter.release_locked();
                    if (released) {
                        cv_.notify_all();
                    }
                    return std::nullopt;
                }

                if (tenant_overflow_reject_locked(borrow_opts)) {
                    const bool released = waiter.release_locked();
                    increment_stat_locked(&pool_stats::tenant_quota_reject_total);
                    if (released) {
                        cv_.notify_all();
                    }
                    return std::nullopt;
                }

                if (can_attempt_acquire_locked(waiter.node())) {
                    stream_record = take_stream_slot_locked(borrow_opts, now, started);
                    if (stream_record) {
                        const bool released = waiter.release_locked();
                        acquired_event = borrow_event{stream_record->endpoint.id, borrow_opts.tag};
                        if (released) {
                            cv_.notify_all();
                        }
                    } else if ((!deadline_expired &&
                                has_physical_borrow_candidate_for_stream_locked(borrow_opts, now)) ||
                               (deadline_expired && has_idle_match_locked(borrow_opts, now))) {
                        use_physical_borrow = true;
                        const bool released = waiter.release_locked();
                        if (released) {
                            cv_.notify_all();
                        }
                    }
                }

                if (!stream_record && !use_physical_borrow) {
                    if (deadline_expired) {
                        const bool released = waiter.release_locked();
                        increment_stat_locked(&pool_stats::borrow_timeout_total);
                        if (released) {
                            cv_.notify_all();
                        }
                        return std::nullopt;
                    }
                    if (!wait || options_.overload == overload_policy::fail_fast) {
                        return std::nullopt;
                    }

                    if (options_.overload == overload_policy::custom &&
                        !waiter.active() &&
                        !pending_custom_decision) {
                        custom_context = make_overload_context_locked(borrow_opts);
                        need_custom_decision = true;
                    } else {
                        if (pending_custom_decision) {
                            const auto decision = *pending_custom_decision;
                            pending_custom_decision.reset();
                            if (decision.action == overload_action::reject ||
                                decision.action == overload_action::shed_low_priority) {
                                increment_stat_locked(&pool_stats::borrow_timeout_total);
                                return std::nullopt;
                            }
                            if (decision.action == overload_action::create_if_allowed &&
                                can_attempt_acquire_locked(waiter.node()) &&
                                !deadline_expired &&
                                has_physical_borrow_candidate_for_stream_locked(borrow_opts, now)) {
                                use_physical_borrow = true;
                            }
                        }

                        if (!use_physical_borrow && !waiter.active()) {
                            if (waiter_queue_full_locked()) {
                                increment_stat_locked(&pool_stats::borrow_timeout_total);
                                return std::nullopt;
                            }
                            waiter.activate_locked(borrow_opts);
                            queued_event = borrow_event{borrow_opts.endpoint_hint, borrow_opts.tag};
                        }
                        if (!use_physical_borrow) {
                            should_wait = true;
                        }
                    }
                }
            }

            if (need_custom_decision) {
                pending_custom_decision = decide_custom_overload(custom_context);
                continue;
            }

            if (acquired_event) {
                fire_borrow_acquired(*acquired_event);
            }
            if (stream_record) {
                return stream_lease<T>(this->shared_from_this(), stream_record, borrow_opts.tenant_id);
            }

            if (queued_event) {
                fire_borrow_queued(*queued_event);
                cv_.notify_all();
            }

            if (use_physical_borrow) {
                std::optional<borrowed_connection<T>> borrowed;
                const bool immediate_existing_only = wait &&
                    deadline != clock::time_point{} &&
                    clock::now() >= deadline;
                if (immediate_existing_only) {
                    borrowed = try_borrow_existing_physical(borrow_opts);
                } else if (wait) {
                    borrowed = borrow_until(deadline, stop_token, borrow_opts);
                } else {
                    borrowed = try_borrow(borrow_opts);
                }
                if (!borrowed) {
                    return std::nullopt;
                }
                return adopt_borrowed_as_stream(std::move(*borrowed), borrow_opts);
            }

            if (!should_wait) {
                continue;
            }

            {
                std::unique_lock<std::mutex> lock(mutex_);
                const auto now = clock::now();
                const auto rate_deadline = next_create_rate_time_locked(now);
                const auto circuit_deadline = next_circuit_probe_time_locked(borrow_opts, now);
                auto wake_deadline = deadline;
                if (rate_deadline != clock::time_point{} && rate_deadline < wake_deadline) {
                    wake_deadline = rate_deadline;
                }
                if (circuit_deadline != clock::time_point{} && circuit_deadline < wake_deadline) {
                    wake_deadline = circuit_deadline;
                }
                std::function<void()> notify_stop = [this] {
                    cv_.notify_all();
                };
                std::optional<std::stop_callback<std::function<void()>>> stop_callback;
                if (stop_token.stop_possible()) {
                    stop_callback.emplace(stop_token, std::move(notify_stop));
                }
                const bool ready = cv_.wait_until(lock, wake_deadline, [this, &borrow_opts, &waiter, &stop_token] {
                    const auto now = clock::now();
                    return closed_ ||
                        stop_token.stop_requested() ||
                        (can_attempt_acquire_locked(waiter.node()) &&
                         (has_stream_slot_locked(borrow_opts, now) ||
                          has_physical_borrow_candidate_for_stream_locked(borrow_opts, now)));
                });
                if (stop_token.stop_requested()) {
                    const bool released = waiter.release_locked();
                    increment_stat_locked(&pool_stats::borrow_cancelled_total);
                    if (released) {
                        cv_.notify_all();
                    }
                    return std::nullopt;
                }
                if (!ready) {
                    const auto woke_at = clock::now();
                    if (woke_at < deadline &&
                        can_attempt_acquire_locked(waiter.node()) &&
                        has_physical_borrow_candidate_for_stream_locked(borrow_opts, woke_at)) {
                        continue;
                    }
                    const bool released = waiter.release_locked();
                    increment_stat_locked(&pool_stats::borrow_timeout_total);
                    if (released) {
                        cv_.notify_all();
                    }
                    return std::nullopt;
                }
                if (closed_) {
                    throw pool_closed();
                }
            }
        }
    }

    std::optional<borrowed_connection<T>> acquire(clock::time_point deadline,
                                                  bool wait,
                                                  const borrow_options& borrow_opts,
                                                  std::stop_token stop_token) {
        prefetch_tenant_policy(borrow_opts.tenant_id);
        const auto started = clock::now();
        class waiter_guard {
        public:
            explicit waiter_guard(pool_state& state) : state_(state) {}
            waiter_guard(const waiter_guard&) = delete;
            waiter_guard& operator=(const waiter_guard&) = delete;
            ~waiter_guard() {
                release();
            }

            [[nodiscard]] bool active() const noexcept {
                return active_;
            }

            [[nodiscard]] const std::shared_ptr<waiter_node>& node() const noexcept {
                return node_;
            }

            void activate_locked(const borrow_options& options) {
                node_ = state_.make_waiter_locked(options);
                active_ = true;
            }

            bool release_locked() noexcept {
                if (!active_) {
                    return false;
                }
                state_.remove_waiter_locked(node_);
                node_.reset();
                active_ = false;
                return true;
            }

            void release() noexcept {
                if (!active_) {
                    return;
                }
                bool released = false;
                {
                    std::lock_guard<std::mutex> lock(state_.mutex_);
                    released = release_locked();
                }
                if (released) {
                    state_.cv_.notify_all();
                }
            }

        private:
            pool_state& state_;
            std::shared_ptr<waiter_node> node_;
            bool active_ = false;
        };

        waiter_guard waiter(*this);
        std::optional<overload_decision> pending_custom_decision;
        while (true) {
            std::shared_ptr<connection_record<T>> record;
            endpoint_config endpoint;
            bool create_new = false;
            bool should_wait = false;
            bool need_custom_decision = false;
            overload_context custom_context;
            std::optional<borrow_event> queued_event;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                throw_if_closed_locked();
                const auto now = clock::now();

                if (stop_token.stop_requested()) {
                    const bool released = waiter.release_locked();
                    increment_stat_locked(&pool_stats::borrow_cancelled_total);
                    if (released) {
                        cv_.notify_all();
                    }
                    return std::nullopt;
                }

                const bool deadline_expired = wait &&
                    deadline != clock::time_point{} &&
                    now >= deadline;

                if (brownout_reject_locked(borrow_opts)) {
                    const bool released = waiter.release_locked();
                    if (released) {
                        cv_.notify_all();
                    }
                    return std::nullopt;
                }

                if (tenant_overflow_reject_locked(borrow_opts)) {
                    const bool released = waiter.release_locked();
                    increment_stat_locked(&pool_stats::tenant_quota_reject_total);
                    if (released) {
                        cv_.notify_all();
                    }
                    return std::nullopt;
                }

                if (can_attempt_acquire_locked(waiter.node())) {
                    record = take_idle_locked(borrow_opts, now);

                    if (!record && wait && !deadline_expired && can_create_locked()) {
                        auto selected = select_endpoint_for_create_locked(borrow_opts, now);
                        if (selected) {
                            endpoint = *selected;
                            create_new = true;
                        }
                    }
                }

                if (create_new) {
                    begin_creating_locked(endpoint.id, now);
                }

                if (!record && !create_new) {
                    if (deadline_expired) {
                        const bool released = waiter.release_locked();
                        increment_stat_locked(&pool_stats::borrow_timeout_total);
                        if (released) {
                            cv_.notify_all();
                        }
                        return std::nullopt;
                    }
                    if (!wait || options_.overload == overload_policy::fail_fast) {
                        return std::nullopt;
                    }

                    if (options_.overload == overload_policy::custom &&
                        !waiter.active() &&
                        !pending_custom_decision) {
                        custom_context = make_overload_context_locked(borrow_opts);
                        need_custom_decision = true;
                    } else {
                        if (pending_custom_decision) {
                            const auto decision = *pending_custom_decision;
                            pending_custom_decision.reset();
                            if (decision.action == overload_action::reject ||
                                decision.action == overload_action::shed_low_priority) {
                                increment_stat_locked(&pool_stats::borrow_timeout_total);
                                return std::nullopt;
                            }
                            if (decision.action == overload_action::create_if_allowed &&
                                can_attempt_acquire_locked(waiter.node()) &&
                                !deadline_expired &&
                                can_create_locked()) {
                                auto selected = select_endpoint_for_create_locked(borrow_opts, now);
                                if (selected) {
                                    endpoint = *selected;
                                    create_new = true;
                                    begin_creating_locked(endpoint.id, now);
                                }
                            }
                        }

                        if (!create_new && !waiter.active()) {
                            if (waiter_queue_full_locked()) {
                                increment_stat_locked(&pool_stats::borrow_timeout_total);
                                return std::nullopt;
                            }
                            waiter.activate_locked(borrow_opts);
                            queued_event = borrow_event{borrow_opts.endpoint_hint, borrow_opts.tag};
                        }
                        if (!create_new) {
                            should_wait = true;
                        }
                    }
                }
            }

            if (need_custom_decision) {
                pending_custom_decision = decide_custom_overload(custom_context);
                continue;
            }

            if (queued_event) {
                fire_borrow_queued(*queued_event);
                cv_.notify_all();
            }

            if (should_wait) {
                std::unique_lock<std::mutex> lock(mutex_);
                const auto now = clock::now();
                const auto rate_deadline = next_create_rate_time_locked(now);
                const auto circuit_deadline = next_circuit_probe_time_locked(borrow_opts, now);
                auto wake_deadline = deadline;
                if (rate_deadline != clock::time_point{} && rate_deadline < wake_deadline) {
                    wake_deadline = rate_deadline;
                }
                if (circuit_deadline != clock::time_point{} && circuit_deadline < wake_deadline) {
                    wake_deadline = circuit_deadline;
                }
                std::function<void()> notify_stop = [this] {
                    cv_.notify_all();
                };
                std::optional<std::stop_callback<std::function<void()>>> stop_callback;
                if (stop_token.stop_possible()) {
                    stop_callback.emplace(stop_token, std::move(notify_stop));
                }
                const bool ready = cv_.wait_until(lock, wake_deadline, [this, &borrow_opts, &waiter, &stop_token] {
                    const auto now = clock::now();
                    return closed_ ||
                        stop_token.stop_requested() ||
                        (can_attempt_acquire_locked(waiter.node()) &&
                         (has_idle_match_locked(borrow_opts, now) ||
                          has_create_candidate_locked(borrow_opts, now)));
                });
                if (stop_token.stop_requested()) {
                    const bool released = waiter.release_locked();
                    increment_stat_locked(&pool_stats::borrow_cancelled_total);
                    if (released) {
                        cv_.notify_all();
                    }
                    return std::nullopt;
                }
                if (!ready) {
                    const auto woke_at = clock::now();
                    if (woke_at < deadline &&
                        can_attempt_acquire_locked(waiter.node()) &&
                        has_create_candidate_locked(borrow_opts, woke_at)) {
                        continue;
                    }
                    const bool released = waiter.release_locked();
                    increment_stat_locked(&pool_stats::borrow_timeout_total);
                    if (released) {
                        cv_.notify_all();
                    }
                    return std::nullopt;
                }
                if (closed_) {
                    throw pool_closed();
                }
                continue;
            }

            if (record) {
                if (!validate_borrowed_record(record, wait)) {
                    retire_checked_record(record);
                    continue;
                }
                waiter.release();
                try {
                    return activate_record(record, started, borrow_opts);
                } catch (const borrow_timeout&) {
                    continue;
                }
            }

            if (create_new) {
                bool creating_finished = false;
                try {
                    auto created = create_record_with_retry(endpoint, deadline, wait, stop_token);
                    bool expired_after_create = false;
                    bool retired_after_create = false;
                    {
                        std::lock_guard<std::mutex> lock(mutex_);
                        finish_creating_locked(endpoint.id);
                        creating_finished = true;
                        expired_after_create = wait &&
                            deadline != clock::time_point{} &&
                            clock::now() >= deadline;
                        if (expired_after_create) {
                            increment_stat_locked(&pool_stats::borrow_timeout_total);
                            increment_stat_locked(&pool_stats::retired_total);
                            record_recovery_probe_failure_locked(endpoint.id);
                        } else if (endpoint_unavailable_locked(endpoint.id) ||
                                   record_credentials_obsolete_locked(*created)) {
                            retired_after_create = true;
                            if (record_credentials_obsolete_locked(*created)) {
                                increment_stat_locked(&pool_stats::credential_drained_total);
                            }
                            increment_stat_locked(&pool_stats::retired_total);
                            record_recovery_probe_failure_locked(endpoint.id);
                        }
                    }
                    if (expired_after_create || retired_after_create) {
                        waiter.release();
                        close_record(created);
                        cv_.notify_all();
                        if (expired_after_create) {
                            return std::nullopt;
                        }
                        continue;
                    }
                    waiter.release();
                    if (options_.validate_on_borrow && !check_health(*created)) {
                        {
                            std::lock_guard<std::mutex> lock(mutex_);
                            increment_stat_locked(&pool_stats::retired_total);
                        }
                        close_record(created);
                        continue;
                    }
                    return activate_created_record(created, started, borrow_opts);
                } catch (const borrow_timeout&) {
                    std::lock_guard<std::mutex> lock(mutex_);
                    if (!creating_finished) {
                        finish_creating_locked(endpoint.id);
                    }
                    increment_stat_locked(&pool_stats::borrow_timeout_total);
                    record_recovery_probe_failure_locked(endpoint.id);
                    cv_.notify_all();
                    return std::nullopt;
                } catch (const borrow_cancelled&) {
                    std::lock_guard<std::mutex> lock(mutex_);
                    if (!creating_finished) {
                        finish_creating_locked(endpoint.id);
                    }
                    increment_stat_locked(&pool_stats::borrow_cancelled_total);
                    record_recovery_probe_failure_locked(endpoint.id);
                    cv_.notify_all();
                    return std::nullopt;
                } catch (const pool_closed&) {
                    std::lock_guard<std::mutex> lock(mutex_);
                    if (!creating_finished) {
                        finish_creating_locked(endpoint.id);
                    }
                    cv_.notify_all();
                    throw;
                } catch (const connection_create_error&) {
                    std::lock_guard<std::mutex> lock(mutex_);
                    if (!creating_finished) {
                        finish_creating_locked(endpoint.id);
                    }
                    cv_.notify_all();
                    throw;
                } catch (const std::exception& ex) {
                    std::lock_guard<std::mutex> lock(mutex_);
                    if (!creating_finished) {
                        finish_creating_locked(endpoint.id);
                    }
                    cv_.notify_all();
                    throw connection_create_error(ex.what());
                } catch (...) {
                    std::lock_guard<std::mutex> lock(mutex_);
                    if (!creating_finished) {
                        finish_creating_locked(endpoint.id);
                    }
                    cv_.notify_all();
                    throw connection_create_error("unknown error");
                }
            }
        }
    }

    std::shared_ptr<connection_record<T>> create_record(const endpoint_config& endpoint) {
        auto security = security_context_for_create();
        auto connection = factory_.make(endpoint, security);
        return create_record_from_connection(endpoint, std::move(connection), security);
    }

    template <class U>
    std::shared_ptr<connection_record<T>> create_record_from_connection(
        const endpoint_config& endpoint,
        U&& connection,
        const security_context& security) {
        auto record = std::make_shared<connection_record<T>>(
            next_id_.fetch_add(1), std::forward<U>(connection), endpoint);
        record->credential_generation = security.credential_generation;
        record->credential_expires_at = security.expires_at;
        return record;
    }

    std::shared_ptr<connection_record<T>> create_record_before_deadline(
        const endpoint_config& endpoint,
        clock::time_point deadline,
        bool wait,
        std::stop_token stop_token) {
        if (!wait || deadline == clock::time_point::max()) {
            return create_record(endpoint);
        }
        if (clock::now() >= deadline) {
            throw borrow_timeout();
        }
        if (stop_token.stop_requested()) {
            throw borrow_cancelled();
        }
        if (factory_.has_async_create()) {
            return create_async_record_before_deadline(endpoint, deadline, stop_token);
        }
        reserve_orphan_create_budget();

        struct async_create_delivery {
            std::mutex mutex;
            bool abandoned = false;
            bool completed = false;
            bool orphan_counted = false;
            std::promise<std::shared_ptr<connection_record<T>>> promise;
        };

        auto delivery = std::make_shared<async_create_delivery>();
        auto future = delivery->promise.get_future();
        auto self = this->shared_from_this();
        auto background = make_background_work_guard();
        try {
            std::thread([self, endpoint, deadline, delivery, background = std::move(background)]() mutable {
            background.mark_current_thread();
            bool finish_orphan = false;
            bool release_budget = false;
            try {
                auto record = self->create_record(endpoint);
                bool close_late = false;
                {
                    std::lock_guard<std::mutex> lock(delivery->mutex);
                    delivery->completed = true;
                    close_late = delivery->abandoned || clock::now() >= deadline;
                    finish_orphan = delivery->orphan_counted;
                    release_budget = !delivery->orphan_counted;
                    if (!close_late) {
                        delivery->promise.set_value(record);
                    }
                }
                if (close_late) {
                    {
                        std::lock_guard<std::mutex> lock(self->mutex_);
                        self->increment_stat_locked(&pool_stats::retired_total);
                    }
                    self->close_record(record);
                }
            } catch (...) {
                std::lock_guard<std::mutex> lock(delivery->mutex);
                delivery->completed = true;
                finish_orphan = delivery->orphan_counted;
                release_budget = !delivery->orphan_counted;
                if (!delivery->abandoned && clock::now() < deadline) {
                    delivery->promise.set_exception(std::current_exception());
                }
            }
            if (finish_orphan) {
                self->finish_orphaned_create(endpoint.id);
            } else if (release_budget) {
                self->release_orphan_create_budget();
            }
            }).detach();
        } catch (...) {
            release_orphan_create_budget();
            throw;
        }

        while (true) {
            const auto now = clock::now();
            if (stop_token.stop_requested()) {
                break;
            }
            if (now >= deadline) {
                break;
            }
            const auto poll_deadline = std::min(deadline, now + std::chrono::milliseconds(10));
            if (future.wait_until(poll_deadline) == std::future_status::ready) {
                return future.get();
            }
        }
        {
            bool count_orphan = false;
            {
                std::lock_guard<std::mutex> lock(delivery->mutex);
                delivery->abandoned = true;
                if (!delivery->completed && !delivery->orphan_counted) {
                    delivery->orphan_counted = true;
                    count_orphan = true;
                }
            }
            if (count_orphan) {
                note_orphaned_create(endpoint.id);
            }
        }
        if (stop_token.stop_requested()) {
            throw borrow_cancelled();
        }
        throw borrow_timeout();
    }

    std::shared_ptr<connection_record<T>> create_async_record_before_deadline(
        const endpoint_config& endpoint,
        clock::time_point deadline,
        std::stop_token stop_token) {
        auto security = security_context_for_create();
        reserve_orphan_create_budget();
        bool budget_owned = true;
        try {
            auto future = factory_.make_async(endpoint, security);
            if (future.wait_for(std::chrono::milliseconds(0)) == std::future_status::deferred) {
                throw connection_create_error("async create returned deferred future");
            }
            while (true) {
                const auto now = clock::now();
                if (stop_token.stop_requested() || now >= deadline) {
                    break;
                }
                const auto poll_deadline = std::min(deadline, now + std::chrono::milliseconds(10));
                const auto status = future.wait_until(poll_deadline);
                if (status == std::future_status::ready) {
                    auto record = create_record_from_connection(endpoint, future.get(), security);
                    release_orphan_create_budget();
                    budget_owned = false;
                    return record;
                }
            }

            auto self = this->shared_from_this();
            note_orphaned_create(endpoint.id);
            budget_owned = false;
            try {
                auto background = make_background_work_guard();
                std::thread([self,
                             endpoint,
                             security,
                             future = std::move(future),
                             background = std::move(background)]() mutable {
                    background.mark_current_thread();
                    try {
                        auto record = self->create_record_from_connection(endpoint, future.get(), security);
                        {
                            std::lock_guard<std::mutex> lock(self->mutex_);
                            self->increment_stat_locked(&pool_stats::retired_total);
                        }
                        self->close_record(record);
                    } catch (...) {
                    }
                    self->finish_orphaned_create(endpoint.id);
                }).detach();
            } catch (...) {
                self->finish_orphaned_create(endpoint.id);
                throw;
            }

            if (stop_token.stop_requested()) {
                throw borrow_cancelled();
            }
            throw borrow_timeout();
        } catch (...) {
            if (budget_owned) {
                release_orphan_create_budget();
            }
            throw;
        }
    }

    std::shared_ptr<connection_record<T>> create_record_with_retry(
        const endpoint_config& endpoint,
        clock::time_point deadline,
        bool wait,
        std::stop_token stop_token) {
        std::size_t attempt = 0;
        while (true) {
            try {
                return create_record_before_deadline(endpoint, deadline, wait, stop_token);
            } catch (const borrow_timeout&) {
                throw;
            } catch (const borrow_cancelled&) {
                throw;
            } catch (const pool_closed&) {
                throw;
            } catch (const std::exception& ex) {
                record_create_failure(endpoint.id);
                if (!wait_for_retry_slot(endpoint, ++attempt, deadline, wait, stop_token)) {
                    throw connection_create_error(ex.what());
                }
            } catch (...) {
                record_create_failure(endpoint.id);
                if (!wait_for_retry_slot(endpoint, ++attempt, deadline, wait, stop_token)) {
                    throw connection_create_error("unknown error");
                }
            }
        }
    }

    bool wait_for_retry_slot(const endpoint_config& endpoint,
                             std::size_t attempt,
                             clock::time_point deadline,
                             bool wait,
                             std::stop_token stop_token) {
        if (!wait || options_.retry_initial_delay.count() <= 0) {
            return false;
        }
        const auto retry_at = ::ucp::detail::saturated_time_add<clock>(
            clock::now(), retry_delay(attempt));
        while (true) {
            if (stop_token.stop_requested()) {
                throw borrow_cancelled();
            }
            clock::time_point wake_at = retry_at;
            {
                std::lock_guard<std::mutex> lock(mutex_);
                throw_if_closed_locked();
                const auto now = clock::now();
                if (endpoint_circuit_open_locked(endpoint.id, now)) {
                    return false;
                }
                const auto rate_at = next_create_rate_time_locked(now);
                if (rate_at != clock::time_point{} && rate_at > wake_at) {
                    wake_at = rate_at;
                }
                if (deadline != clock::time_point{} && wake_at >= deadline) {
                    return false;
                }
                if (now >= wake_at && create_rate_available_locked(now)) {
                    if (!reserve_retry_create_attempt_locked(now)) {
                        return false;
                    }
                    increment_stat_locked(&pool_stats::reconnect_total);
                    return true;
                }
            }
            const auto poll_at = std::min(wake_at, clock::now() + std::chrono::milliseconds(10));
            std::this_thread::sleep_until(poll_at);
        }
    }

    std::chrono::milliseconds retry_delay(std::size_t attempt) const {
        const auto max_delay = options_.retry_max_delay.count() > 0
            ? options_.retry_max_delay
            : options_.retry_initial_delay;
        auto delay = std::min(options_.retry_initial_delay, max_delay);
        for (std::size_t i = 1; i < attempt && delay < max_delay; ++i) {
            delay = ::ucp::detail::saturated_duration_multiply_by_two(delay, max_delay);
        }
        if (options_.retry_jitter && delay.count() > 1) {
            static thread_local std::mt19937_64 rng{std::random_device{}()};
            std::uniform_int_distribution<long long> distribution(delay.count() / 2, delay.count());
            delay = std::chrono::milliseconds(distribution(rng));
        }
        return delay;
    }

    void record_create_failure(const std::string& endpoint_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        record_create_failure_locked(endpoint_id);
    }

    void record_create_failure_locked(const std::string& endpoint_id) {
        increment_stat_locked(&pool_stats::create_failure_total);
        auto& runtime = endpoint_runtime_locked(endpoint_id);
        if (stats_enabled()) {
            increment_u64_saturated(runtime.create_failure_total);
        }
        record_endpoint_failure_locked(runtime);
    }

    void record_health_failure_locked(const std::string& endpoint_id) {
        increment_stat_locked(&pool_stats::health_failure_total);
        auto& runtime = endpoint_runtime_locked(endpoint_id);
        if (stats_enabled()) {
            increment_u64_saturated(runtime.health_failure_total);
        }
        record_endpoint_failure_locked(runtime);
    }

    void record_endpoint_failure_locked(endpoint_runtime& runtime) {
        if (runtime.recovery_probe_pending || runtime.recovery_probe_inflight > 0) {
            increment_stat_locked(&pool_stats::recovery_probe_failure_total);
            runtime.recovery_probe_pending = false;
            runtime.recovery_probe_inflight = 0;
        }
        if (options_.circuit_breaker_failure_threshold == 0) {
            return;
        }
        runtime.consecutive_failures = saturating_size_add(runtime.consecutive_failures, 1);
        if (runtime.consecutive_failures >= options_.circuit_breaker_failure_threshold) {
            runtime.circuit_open_until = ::ucp::detail::saturated_time_add<clock>(
                clock::now(), options_.circuit_breaker_open_interval);
        }
    }

    void record_endpoint_success_locked(const std::string& endpoint_id) {
        auto& runtime = endpoint_runtime_locked(endpoint_id);
        if (runtime.recovery_probe_pending || runtime.recovery_probe_inflight > 0) {
            increment_stat_locked(&pool_stats::recovery_probe_success_total);
            runtime.recovery_probe_pending = false;
            runtime.recovery_probe_inflight = 0;
        }
        runtime.consecutive_failures = 0;
        runtime.circuit_open_until = clock::time_point{};
    }

    void record_recovery_probe_failure_locked(const std::string& endpoint_id) {
        auto& runtime = endpoint_runtime_locked(endpoint_id);
        if (!runtime.recovery_probe_pending && runtime.recovery_probe_inflight == 0) {
            return;
        }
        record_endpoint_failure_locked(runtime);
    }

    bool endpoint_circuit_open_locked(const std::string& endpoint_id, clock::time_point now) {
        if (options_.circuit_breaker_failure_threshold == 0) {
            return false;
        }
        auto& runtime = endpoint_runtime_locked(endpoint_id);
        if (runtime.circuit_open_until == clock::time_point{}) {
            return false;
        }
        if (now < runtime.circuit_open_until) {
            return true;
        }
        if (options_.resilience.recovery.enabled) {
            runtime.recovery_probe_pending = true;
            return runtime.recovery_probe_inflight >=
                options_.resilience.recovery.max_concurrent_probes;
        }
        runtime.circuit_open_until = clock::time_point{};
        runtime.consecutive_failures = 0;
        return false;
    }

    void begin_recovery_probe_if_needed_locked(const std::string& endpoint_id,
                                               clock::time_point now) {
        if (!options_.resilience.recovery.enabled) {
            return;
        }
        auto& runtime = endpoint_runtime_locked(endpoint_id);
        if (runtime.circuit_open_until == clock::time_point{} ||
            now < runtime.circuit_open_until ||
            runtime.recovery_probe_inflight >=
                options_.resilience.recovery.max_concurrent_probes) {
            return;
        }
        runtime.recovery_probe_pending = true;
        ++runtime.recovery_probe_inflight;
        increment_stat_locked(&pool_stats::recovery_probe_total);
    }

    double endpoint_error_rate_locked(const endpoint_runtime& runtime) const noexcept {
        const auto total = saturating_u64_add(
            runtime.route_success_total, runtime.route_failure_total);
        if (total == 0) {
            return 0.0;
        }
        return static_cast<double>(runtime.route_failure_total) / static_cast<double>(total);
    }

    double endpoint_latency_ms_locked(const endpoint_runtime& runtime) const noexcept {
        if (runtime.latency_sample_count == 0) {
            return static_cast<double>(options_.latency_routing.cold_start_latency.count());
        }
        return runtime.ewma_latency_ms;
    }

    double endpoint_latency_score_locked(const std::string& endpoint_id,
                                         clock::time_point now) const {
        const auto found = endpoint_runtime_.find(endpoint_id);
        if (found == endpoint_runtime_.end()) {
            return static_cast<double>(options_.latency_routing.cold_start_latency.count());
        }
        const auto& runtime = found->second;
        const auto active_inflight = std::max(runtime.active_connections, runtime.active_streams);
        const auto inflight = saturating_u64_add(
            saturating_u64_add(active_inflight, runtime.creating_connections),
            runtime.checking_connections);
        auto score = endpoint_latency_ms_locked(runtime) +
            endpoint_error_rate_locked(runtime) * options_.latency_routing.error_penalty +
            static_cast<double>(inflight) * options_.latency_routing.inflight_penalty;
        if (runtime.circuit_open_until > now) {
            score += options_.latency_routing.error_penalty * 1000.0;
        }
        return score;
    }

    endpoint_score endpoint_score_locked(const std::string& endpoint_id,
                                         clock::time_point now) const {
        endpoint_score score;
        const auto found = endpoint_runtime_.find(endpoint_id);
        if (found == endpoint_runtime_.end()) {
            score.ewma_latency_ms =
                static_cast<double>(options_.latency_routing.cold_start_latency.count());
            score.score = score.ewma_latency_ms;
            return score;
        }
        const auto& runtime = found->second;
        score.ewma_latency_ms = endpoint_latency_ms_locked(runtime);
        score.error_rate = endpoint_error_rate_locked(runtime);
        score.inflight = u64_to_size_saturated(saturating_u64_add(
            saturating_u64_add(
                std::max(runtime.active_connections, runtime.active_streams),
                runtime.creating_connections),
            runtime.checking_connections));
        score.circuit_open = runtime.circuit_open_until > now;
        score.score = endpoint_latency_score_locked(endpoint_id, now);
        return score;
    }

    clock::time_point next_circuit_probe_time_locked(const borrow_options& borrow_opts,
                                                     clock::time_point now) {
        if (options_.circuit_breaker_failure_threshold == 0 || !can_create_locked()) {
            return clock::time_point{};
        }
        clock::time_point next{};
        for (const auto& endpoint : options_.endpoints) {
            if (!endpoint_matches_borrow_options(endpoint, borrow_opts) ||
                !endpoint_has_create_capacity_locked(endpoint)) {
                continue;
            }
            const auto found = endpoint_runtime_.find(endpoint.id);
            if (found == endpoint_runtime_.end()) {
                continue;
            }
            const auto open_until = found->second.circuit_open_until;
            if (open_until > now && (next == clock::time_point{} || open_until < next)) {
                next = open_until;
            }
        }
        return next;
    }

    endpoint_runtime& endpoint_runtime_locked(const std::string& endpoint_id) {
        auto found = endpoint_runtime_.find(endpoint_id);
        if (found != endpoint_runtime_.end()) {
            return found->second;
        }
        endpoint_runtime runtime;
        runtime.config.id = endpoint_id.empty() ? endpoint_config{}.id : endpoint_id;
        auto [it, inserted] = endpoint_runtime_.emplace(runtime.config.id, std::move(runtime));
        (void)inserted;
        return it->second;
    }

    static bool resource_affinity_equal(const resource_affinity& left,
                                        const resource_affinity& right) noexcept {
        return left.kind == right.kind &&
            left.key == right.key &&
            left.numa_node == right.numa_node;
    }

    static bool device_topology_equal(const device_topology& left,
                                      const device_topology& right) noexcept {
        return left.device_id == right.device_id &&
            left.numa_node == right.numa_node &&
            left.workload_tags == right.workload_tags &&
            left.online == right.online;
    }

    static bool compatibility_equal(const compatibility_contract& left,
                                    const compatibility_contract& right) noexcept {
        return left.allow_primary == right.allow_primary &&
            left.allow_shadow == right.allow_shadow &&
            left.version == right.version;
    }

    bool endpoint_reuse_metadata_changed(const endpoint_config& current,
                                         const endpoint_config& next) const noexcept {
        return current.group != next.group ||
            current.region != next.region ||
            current.role != next.role ||
            current.stream_capacity != next.stream_capacity ||
            current.tags != next.tags ||
            current.tenant_ids != next.tenant_ids ||
            !resource_affinity_equal(current.affinity, next.affinity) ||
            current.exclusivity != next.exclusivity ||
            !device_topology_equal(current.device, next.device) ||
            current.close != next.close ||
            current.resource_class != next.resource_class ||
            current.capability_tags != next.capability_tags ||
            current.fallback_chain != next.fallback_chain ||
            !compatibility_equal(current.compatibility, next.compatibility);
    }

    bool endpoint_capacity_shrunk(const endpoint_config& current,
                                  const endpoint_config& next) const noexcept {
        if (next.max_size == 0) {
            return false;
        }
        return current.max_size == 0 || next.max_size < current.max_size;
    }

    bool record_endpoint_metadata_obsolete_locked(
        const connection_record<T>& record) const {
        const auto found = endpoint_runtime_.find(record.endpoint.id);
        if (found == endpoint_runtime_.end()) {
            return true;
        }
        if (found->second.draining || !found->second.config.device.online) {
            return true;
        }
        if (!endpoint_configured_locked(record.endpoint.id)) {
            return true;
        }
        return endpoint_reuse_metadata_changed(record.endpoint, found->second.config);
    }

    bool record_endpoint_over_capacity_locked(
        const connection_record<T>& record) const {
        const auto found = endpoint_runtime_.find(record.endpoint.id);
        if (found == endpoint_runtime_.end() || found->second.config.max_size == 0) {
            return false;
        }
        return endpoint_total_connections_locked(record.endpoint.id) >= found->second.config.max_size;
    }

    void retire_records_for_endpoint_config_change_locked(
        const std::string& endpoint_id,
        std::vector<std::shared_ptr<connection_record<T>>>& to_close) {
        for (auto it = idle_.begin(); it != idle_.end();) {
            auto& record = *it;
            if (record && record->endpoint.id == endpoint_id) {
                record->state = connection_state::retired;
                record->stream_draining = true;
                to_close.push_back(record);
                it = erase_idle_at_locked(it);
                auto& runtime = endpoint_runtime_locked(endpoint_id);
                if (runtime.idle_connections > 0) {
                    --runtime.idle_connections;
                }
                increment_stat_locked(&pool_stats::retired_total);
                continue;
            }
            ++it;
        }
        for (auto& [id, record] : active_records_) {
            (void)id;
            if (record && record->endpoint.id == endpoint_id) {
                record->stream_draining = true;
            }
        }
    }

    void retire_excess_records_for_endpoint_capacity_locked(
        const endpoint_config& endpoint,
        std::vector<std::shared_ptr<connection_record<T>>>& to_close) {
        if (endpoint.max_size == 0) {
            return;
        }
        auto& runtime = endpoint_runtime_locked(endpoint.id);
        auto projected_total = endpoint_total_connections_locked(runtime);
        for (auto it = idle_.begin(); it != idle_.end() && projected_total > endpoint.max_size;) {
            auto& record = *it;
            if (record && record->endpoint.id == endpoint.id) {
                record->state = connection_state::retired;
                record->stream_draining = true;
                to_close.push_back(record);
                it = erase_idle_at_locked(it);
                if (runtime.idle_connections > 0) {
                    --runtime.idle_connections;
                }
                if (projected_total > 0) {
                    --projected_total;
                }
                increment_stat_locked(&pool_stats::retired_total);
                continue;
            }
            ++it;
        }
    }

    bool endpoint_has_create_capacity_locked(const endpoint_config& endpoint) {
        const auto& runtime = endpoint_runtime_locked(endpoint.id);
        const auto orphaned = orphaned_creates_for_endpoint_locked(endpoint.id);
        const auto total = saturating_u64_add(
            endpoint_total_connections_locked(runtime), orphaned);
        if (endpoint.exclusivity == exclusive_resource_policy::exclusive && total > 0) {
            return false;
        }
        if (endpoint.max_size == 0) {
            return true;
        }
        return total < endpoint.max_size;
    }

    std::optional<endpoint_config> select_endpoint_for_create_locked(
        const borrow_options& borrow_opts,
        clock::time_point now) {
        if (!create_rate_available_locked(now) ||
            !tenant_capacity_available_locked(borrow_opts) ||
            pin_token_active_locked(borrow_opts.pin_token) ||
            pin_token_owned_locked(borrow_opts.pin_token)) {
            return std::nullopt;
        }
        std::vector<endpoint_config> candidates;
        collect_create_candidates_locked(candidates, borrow_opts, now);
        filter_create_candidates_by_tags(candidates, borrow_opts);
        if (candidates.empty()) {
            return std::nullopt;
        }
        auto selected = options_.routing == routing_policy::latency_aware
            ? select_latency_aware_endpoint_locked(candidates, now)
            : router_.select_pre_filtered(candidates, options_.routing, borrow_opts);
        if (failover_endpoint_selected_locked(selected, borrow_opts)) {
            increment_stat_locked(&pool_stats::failover_activated_total);
        }
        if (fallback_chain_endpoint_selected_locked(selected, borrow_opts, now)) {
            increment_stat_locked(&pool_stats::resource_fallback_total);
        }
        begin_recovery_probe_if_needed_locked(selected.id, now);
        return selected;
    }

    void collect_create_candidates_locked(std::vector<endpoint_config>& candidates,
                                          const borrow_options& borrow_opts,
                                          clock::time_point now) {
        candidates.clear();
        candidates.reserve(options_.endpoints.size());
        const auto collect = [&](bool fallback, std::string_view required_group) {
            for (const auto& endpoint : options_.endpoints) {
                if (!required_group.empty() && endpoint.group != required_group) {
                    continue;
                }
                const bool matches = fallback
                    ? endpoint_matches_latency_fallback_options(endpoint, borrow_opts)
                    : endpoint_matches_borrow_options(endpoint, borrow_opts);
                if (matches &&
                    !endpoint_unavailable_locked(endpoint.id) &&
                    endpoint_has_create_capacity_locked(endpoint) &&
                    !endpoint_circuit_open_locked(endpoint.id, now)) {
                    candidates.push_back(endpoint);
                }
            }
        };
        const auto collect_chain = [&] {
            for (const auto& endpoint : options_.endpoints) {
                if (endpoint_matches_fallback_chain_options(endpoint, borrow_opts, now) &&
                    !endpoint_unavailable_locked(endpoint.id) &&
                    endpoint_has_create_capacity_locked(endpoint) &&
                    !endpoint_circuit_open_locked(endpoint.id, now)) {
                    candidates.push_back(endpoint);
                }
            }
        };
        if (failover_plan_applies_locked(borrow_opts)) {
            collect(false, options_.resilience.failover.primary_group);
            if (candidates.empty()) {
                collect(false, options_.resilience.failover.standby_group);
            }
        } else {
            collect(false, {});
        }
        if (candidates.empty()) {
            collect_chain();
        }
        if (candidates.empty() &&
            options_.routing == routing_policy::latency_aware &&
            options_.latency_routing.fallback != fallback_mode::fail_fast) {
            if (failover_plan_applies_locked(borrow_opts)) {
                collect(true, options_.resilience.failover.primary_group);
                if (candidates.empty()) {
                    collect(true, options_.resilience.failover.standby_group);
                }
            } else {
                collect(true, {});
            }
        }
    }

    bool failover_plan_applies_locked(const borrow_options& borrow_opts) const {
        const auto& plan = options_.resilience.failover;
        return plan.enabled &&
            !plan.primary_group.empty() &&
            !plan.standby_group.empty() &&
            borrow_opts.endpoint_hint.empty() &&
            borrow_opts.group_hint.empty() &&
            borrow_opts.route_hint.empty();
    }

    bool failover_endpoint_selected_locked(const endpoint_config& endpoint,
                                           const borrow_options& borrow_opts) const {
        return failover_plan_applies_locked(borrow_opts) &&
            endpoint.group == options_.resilience.failover.standby_group;
    }

    bool fallback_chain_endpoint_selected_locked(const endpoint_config& endpoint,
                                                 const borrow_options& borrow_opts,
                                                 clock::time_point now) {
        const auto chain = fallback_chain_for_borrow_locked(borrow_opts, now);
        return contains_value(chain, endpoint.id);
    }

    endpoint_config select_latency_aware_endpoint_locked(
        const std::vector<endpoint_config>& candidates,
        clock::time_point now) const {
        return *std::min_element(
            candidates.begin(), candidates.end(),
            [&](const endpoint_config& left, const endpoint_config& right) {
                const auto left_score = endpoint_latency_score_locked(left.id, now);
                const auto right_score = endpoint_latency_score_locked(right.id, now);
                if (left_score == right_score) {
                    return left.id < right.id;
                }
                return left_score < right_score;
            });
    }

    void filter_create_candidates_by_tags(std::vector<endpoint_config>& candidates,
                                          const borrow_options& borrow_opts) const {
        if (borrow_opts.required_tags.empty()) {
            return;
        }
        std::vector<endpoint_config> tagged;
        tagged.reserve(candidates.size());
        for (const auto& endpoint : candidates) {
            if (endpoint_has_required_tags(endpoint, borrow_opts)) {
                tagged.push_back(endpoint);
            }
        }
        candidates = std::move(tagged);
    }

    std::shared_ptr<connection_record<T>> take_idle_locked(
        const borrow_options& borrow_opts,
        clock::time_point now) {
        if (!tenant_capacity_available_locked(borrow_opts)) {
            return {};
        }
        if (!borrow_opts.pin_token.empty()) {
            auto pinned = std::find_if(idle_.begin(), idle_.end(), [&](const auto& record) {
                return record &&
                    record->pin_token == borrow_opts.pin_token &&
                    record_matches_borrow_options(record, borrow_opts, now);
            });
            if (pinned != idle_.end()) {
                return take_idle_at_locked(pinned);
            }
            if (pin_token_owned_locked(borrow_opts.pin_token)) {
                return {};
            }
        }
        auto warm = select_warm_idle_locked(borrow_opts, now, false);
        if (warm == idle_.end() &&
            options_.routing == routing_policy::latency_aware &&
            options_.latency_routing.fallback != fallback_mode::fail_fast) {
            warm = select_warm_idle_locked(borrow_opts, now, true);
        }
        if (warm != idle_.end()) {
            return take_idle_at_locked(warm);
        }
        if (options_.routing == routing_policy::latency_aware) {
            auto selected = select_latency_aware_idle_locked(borrow_opts, now, false);
            if (selected == idle_.end() &&
                options_.latency_routing.fallback != fallback_mode::fail_fast) {
                selected = select_latency_aware_idle_locked(borrow_opts, now, true);
            }
            if (selected != idle_.end()) {
                return take_idle_at_locked(selected);
            }
            selected = std::find_if(idle_.begin(), idle_.end(), [&](const auto& record) {
                return record_matches_fallback_chain_options(record, borrow_opts, now);
            });
            if (selected != idle_.end()) {
                increment_stat_locked(&pool_stats::resource_fallback_total);
                return take_idle_at_locked(selected);
            }
            return {};
        }
        auto it = std::find_if(idle_.begin(), idle_.end(), [&](const auto& record) {
            return record_matches_borrow_options(record, borrow_opts, now);
        });
        if (it == idle_.end()) {
            it = std::find_if(idle_.begin(), idle_.end(), [&](const auto& record) {
                return record_matches_fallback_chain_options(record, borrow_opts, now);
            });
            if (it != idle_.end()) {
                increment_stat_locked(&pool_stats::resource_fallback_total);
            }
        }
        if (it == idle_.end()) {
            return {};
        }
        return take_idle_at_locked(it);
    }

    typename std::deque<std::shared_ptr<connection_record<T>>>::iterator
    select_warm_idle_locked(const borrow_options& borrow_opts,
                            clock::time_point now,
                            bool fallback) {
        if (!locality_enabled_locked() || !options_.locality.prefer_warm_connection) {
            return idle_.end();
        }
        const auto key = affinity_key_for_borrow_locked(borrow_opts);
        if (key.empty()) {
            return idle_.end();
        }
        auto selected = idle_.end();
        double selected_score = -1.0;
        for (auto it = idle_.begin(); it != idle_.end(); ++it) {
            const auto& record = *it;
            if (!record || record->affinity_key != key ||
                !record_warm_metadata_valid_locked(*record, now)) {
                continue;
            }
            const bool matches = fallback
                ? record_matches_latency_fallback_options(record, borrow_opts, now)
                : record_matches_borrow_options(record, borrow_opts, now);
            if (!matches) {
                continue;
            }
            const auto score = record_warm_score_locked(*record, now);
            if (selected == idle_.end() || score > selected_score ||
                (score == selected_score && record->last_used_at > (*selected)->last_used_at)) {
                selected = it;
                selected_score = score;
            }
        }
        return selected;
    }

    typename std::deque<std::shared_ptr<connection_record<T>>>::iterator
    select_latency_aware_idle_locked(const borrow_options& borrow_opts,
                                     clock::time_point now,
                                     bool fallback) {
        auto selected = idle_.end();
        double selected_score = std::numeric_limits<double>::max();
        for (auto it = idle_.begin(); it != idle_.end(); ++it) {
            const auto& record = *it;
            const bool matches = fallback
                ? record_matches_latency_fallback_options(record, borrow_opts, now)
                : record_matches_borrow_options(record, borrow_opts, now);
            if (!matches) {
                continue;
            }
            const auto score = endpoint_latency_score_locked(record->endpoint.id, now);
            if (selected == idle_.end() || score < selected_score ||
                (score == selected_score && record->endpoint.id < (*selected)->endpoint.id)) {
                selected = it;
                selected_score = score;
            }
        }
        return selected;
    }

    std::shared_ptr<connection_record<T>> take_idle_at_locked(
        typename std::deque<std::shared_ptr<connection_record<T>>>::iterator it) {
        auto record = *it;
        erase_idle_at_locked(it);
        auto& runtime = endpoint_runtime_locked(record->endpoint.id);
        if (runtime.idle_connections > 0) {
            --runtime.idle_connections;
        }
        ++runtime.checking_connections;
        ++checking_connections_;
        record->state = connection_state::checking;
        return record;
    }

    bool has_idle_match_locked(const borrow_options& borrow_opts, clock::time_point now) {
        if (!tenant_capacity_available_locked(borrow_opts)) {
            return false;
        }
        if (!borrow_opts.pin_token.empty()) {
            if (pin_token_active_locked(borrow_opts.pin_token)) {
                return false;
            }
            const bool has_pinned_idle = any_idle_record_matching_locked(
                borrow_opts,
                [&](const auto& record) {
                    return record &&
                        record->pin_token == borrow_opts.pin_token &&
                        record_matches_borrow_options(record, borrow_opts, now);
                });
            if (has_pinned_idle) {
                return true;
            }
            if (pin_token_owned_locked(borrow_opts.pin_token)) {
                return false;
            }
        }
        const auto fallback_chain = fallback_chain_for_borrow_locked(borrow_opts, now);
        return any_idle_record_matching_locked(
            borrow_opts,
            [&](const auto& record) {
                return record_matches_borrow_options(record, borrow_opts, now);
            }) ||
            any_idle_record_matching_endpoints_locked(
                fallback_chain,
                [&](const auto& record) {
                    return record_matches_fallback_chain_options(
                        record, borrow_opts, now, fallback_chain);
            }) ||
            (options_.routing == routing_policy::latency_aware &&
             options_.latency_routing.fallback != fallback_mode::fail_fast &&
             std::any_of(idle_.begin(), idle_.end(), [&](const auto& record) {
                 return record_matches_latency_fallback_options(record, borrow_opts, now);
             }));
    }

    bool has_create_candidate_locked(const borrow_options& borrow_opts, clock::time_point now) {
        if (!can_create_locked() ||
            !create_rate_available_locked(now) ||
            !tenant_capacity_available_locked(borrow_opts) ||
            pin_token_active_locked(borrow_opts.pin_token) ||
            pin_token_owned_locked(borrow_opts.pin_token)) {
            return false;
        }
        std::vector<endpoint_config> candidates;
        collect_create_candidates_locked(candidates, borrow_opts, now);
        filter_create_candidates_by_tags(candidates, borrow_opts);
        return !candidates.empty();
    }

    void prune_create_timestamps_locked(clock::time_point now) {
        const auto window = std::chrono::seconds(1);
        while (!create_timestamps_.empty() && now - create_timestamps_.front() >= window) {
            create_timestamps_.pop_front();
        }
    }

    bool create_rate_available_locked(clock::time_point now) {
        if (options_.create_rate_limit_per_second == 0) {
            return true;
        }
        prune_create_timestamps_locked(now);
        return create_timestamps_.size() < options_.create_rate_limit_per_second;
    }

    clock::time_point next_create_rate_time_locked(clock::time_point now) {
        if (options_.create_rate_limit_per_second == 0) {
            return clock::time_point{};
        }
        prune_create_timestamps_locked(now);
        if (create_timestamps_.size() < options_.create_rate_limit_per_second) {
            return clock::time_point{};
        }
        return create_timestamps_.front() + std::chrono::seconds(1);
    }

    void note_create_attempt_locked(clock::time_point now) {
        if (options_.create_rate_limit_per_second == 0) {
            return;
        }
        prune_create_timestamps_locked(now);
        create_timestamps_.push_back(now);
    }

    void begin_creating_locked(const std::string& endpoint_id, clock::time_point now) {
        auto& runtime = endpoint_runtime_locked(endpoint_id);
        note_create_attempt_locked(now);
        ++creating_connections_;
        ++runtime.creating_connections;
    }

    void prune_retry_budget_locked(clock::time_point now) {
        const auto& budget = options_.resilience.retry;
        while (!retry_budget_timestamps_.empty() &&
               now - retry_budget_timestamps_.front() >= budget.window) {
            retry_budget_timestamps_.pop_front();
        }
    }

    bool consume_retry_budget_locked(clock::time_point now, bool* consumed = nullptr) {
        if (consumed) {
            *consumed = false;
        }
        const auto& budget = options_.resilience.retry;
        if (!budget.enabled || budget.max_retries_per_window == 0) {
            return true;
        }
        prune_retry_budget_locked(now);
        if (retry_budget_timestamps_.size() >= budget.max_retries_per_window) {
            increment_stat_locked(&pool_stats::retry_budget_exhausted_total);
            return false;
        }
        retry_budget_timestamps_.push_back(now);
        if (consumed) {
            *consumed = true;
        }
        return true;
    }

    void rollback_retry_budget_locked(bool consumed) noexcept {
        if (consumed && !retry_budget_timestamps_.empty()) {
            retry_budget_timestamps_.pop_back();
        }
    }

    bool reserve_retry_create_attempt_locked(clock::time_point now) {
        bool retry_consumed = false;
        if (!consume_retry_budget_locked(now, &retry_consumed)) {
            return false;
        }
        try {
            note_create_attempt_locked(now);
        } catch (...) {
            rollback_retry_budget_locked(retry_consumed);
            throw;
        }
        return true;
    }

    void finish_creating_locked(const std::string& endpoint_id) {
        if (creating_connections_ > 0) {
            --creating_connections_;
        }
        auto& runtime = endpoint_runtime_locked(endpoint_id);
        if (runtime.creating_connections > 0) {
            --runtime.creating_connections;
        }
    }

    bool orphan_create_limit_reached_locked() const noexcept {
        return options_.max_orphaned_creates > 0 &&
            orphan_create_budget_used_ >= options_.max_orphaned_creates;
    }

    std::uint64_t orphaned_creates_for_endpoint_locked(
        const std::string& endpoint_id) const noexcept {
        const auto found = orphaned_creates_by_endpoint_.find(endpoint_id);
        return found == orphaned_creates_by_endpoint_.end() ? 0 : found->second;
    }

    void reserve_orphan_create_budget() {
        std::lock_guard<std::mutex> lock(mutex_);
        if (orphan_create_limit_reached_locked()) {
            throw connection_create_error("orphaned create limit reached");
        }
        if (options_.max_orphaned_creates > 0) {
            ++orphan_create_budget_used_;
        }
    }

    void release_orphan_create_budget_locked() noexcept {
        if (orphan_create_budget_used_ > 0) {
            --orphan_create_budget_used_;
        }
    }

    void release_orphan_create_budget() noexcept {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            release_orphan_create_budget_locked();
        }
        cv_.notify_all();
    }

    void note_orphaned_create(const std::string& endpoint_id) noexcept {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            ++orphaned_creates_;
            auto found = orphaned_creates_by_endpoint_.find(endpoint_id);
            if (found != orphaned_creates_by_endpoint_.end()) {
                ++found->second;
            } else {
                try {
                    orphaned_creates_by_endpoint_.emplace(endpoint_id, 1);
                } catch (...) {
                }
            }
        }
        cv_.notify_all();
    }

    void finish_orphaned_create(const std::string& endpoint_id) noexcept {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (orphaned_creates_ > 0) {
                --orphaned_creates_;
            }
            auto found = orphaned_creates_by_endpoint_.find(endpoint_id);
            if (found != orphaned_creates_by_endpoint_.end()) {
                if (found->second > 0) {
                    --found->second;
                }
                if (found->second == 0) {
                    orphaned_creates_by_endpoint_.erase(found);
                }
            }
            release_orphan_create_budget_locked();
        }
        cv_.notify_all();
    }

    void begin_background_work() noexcept {
        std::lock_guard<std::mutex> lock(mutex_);
        ++background_work_;
    }

    void finish_background_work() noexcept {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (background_work_ > 0) {
                --background_work_;
            }
        }
        cv_.notify_all();
    }

    background_work_guard make_background_work_guard() {
        auto self = this->shared_from_this();
        self->begin_background_work();
        return background_work_guard(std::move(self));
    }

    static void replace_background_work_stack_guard(
        background_work_guard* from,
        background_work_guard* to) noexcept {
        if (!from || !to) {
            return;
        }
        if (background_work_stack_ == from) {
            background_work_stack_ = to;
            return;
        }
        for (auto* guard = background_work_stack_; guard; guard = guard->previous_thread_guard_) {
            if (guard->previous_thread_guard_ == from) {
                guard->previous_thread_guard_ = to;
                return;
            }
        }
    }

    static void remove_background_work_stack_guard(background_work_guard* target) noexcept {
        if (!target) {
            return;
        }
        if (background_work_stack_ == target) {
            background_work_stack_ = target->previous_thread_guard_;
            return;
        }
        for (auto* guard = background_work_stack_; guard; guard = guard->previous_thread_guard_) {
            if (guard->previous_thread_guard_ == target) {
                guard->previous_thread_guard_ = target->previous_thread_guard_;
                return;
            }
        }
    }

    bool current_thread_in_this_background_work() const noexcept {
        for (auto* guard = background_work_stack_; guard; guard = guard->previous_thread_guard_) {
            if (guard->state_.get() == this) {
                return true;
            }
        }
        return false;
    }

    void wait_for_background_work_if_possible() noexcept {
        if (current_thread_in_this_background_work()) {
            return;
        }
        const auto timeout = options_.resources.close_timeout;
        std::unique_lock<std::mutex> lock(mutex_);
        if (timeout.count() <= 0) {
            cv_.wait(lock, [this] { return background_work_ == 0; });
            return;
        }
        if (cv_.wait_for(lock, timeout, [this] { return background_work_ == 0; })) {
            return;
        }
        const auto pending = background_work_;
        increment_stat_locked(&pool_stats::close_timeout_total);
        lock.unlock();
        fire_sampled_log("background_work_close_timeout", {}, std::to_string(pending));
    }

    bool validate_borrowed_record(const std::shared_ptr<connection_record<T>>& record, bool may_block) {
        bool ok = true;
        if (may_block && options_.validate_on_borrow) {
            ok = check_health(*record);
        }
        return ok;
    }

    borrowed_connection<T> activate_record(
        const std::shared_ptr<connection_record<T>>& record,
        clock::time_point started,
        const borrow_options& borrow_opts) {
        bool activated = false;
        bool activation_failed = false;
        std::exception_ptr activation_error;
        std::optional<borrow_event> acquired_event;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (checking_connections_ > 0) {
                --checking_connections_;
            }
            auto& endpoint_runtime = endpoint_runtime_locked(record->endpoint.id);
            if (endpoint_runtime.checking_connections > 0) {
                --endpoint_runtime.checking_connections;
            }
            const bool obsolete_credentials = record_credentials_obsolete_locked(*record);
            const bool endpoint_obsolete = record_endpoint_metadata_obsolete_locked(*record);
            if (!closed_ && !endpoint_unavailable_locked(record->endpoint.id) &&
                !endpoint_obsolete &&
                !record_endpoint_over_capacity_locked(*record) &&
                !obsolete_credentials) {
                try {
                    mark_active_locked(record, started, borrow_opts);
                    try {
                        acquired_event = borrow_event{record->endpoint.id, borrow_opts.tag};
                    } catch (...) {
                        acquired_event.reset();
                    }
                    activated = true;
                } catch (...) {
                    record->state = connection_state::retired;
                    increment_stat_locked(&pool_stats::retired_total);
                    activation_failed = true;
                    activation_error = std::current_exception();
                }
            } else if (!closed_) {
                if (obsolete_credentials) {
                    increment_stat_locked(&pool_stats::credential_drained_total);
                }
                increment_stat_locked(&pool_stats::retired_total);
            }
        }
        if (activation_failed) {
            close_record(record);
            std::rethrow_exception(activation_error);
        }
        if (activated) {
            if (acquired_event) {
                fire_borrow_acquired(*acquired_event);
            }
            return borrowed_connection<T>(
                this->shared_from_this(), record, record->lease_generation);
        }
        close_record(record);
        if (closed_) {
            throw pool_closed();
        }
        throw borrow_timeout();
    }

    borrowed_connection<T> activate_created_record(
        const std::shared_ptr<connection_record<T>>& record,
        clock::time_point started,
        const borrow_options& borrow_opts) {
        bool activated = false;
        bool activation_failed = false;
        std::exception_ptr activation_error;
        std::optional<borrow_event> acquired_event;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            const bool obsolete_credentials = record_credentials_obsolete_locked(*record);
            const bool endpoint_obsolete = record_endpoint_metadata_obsolete_locked(*record);
            if (!closed_ && !endpoint_unavailable_locked(record->endpoint.id) &&
                !endpoint_obsolete &&
                !record_endpoint_over_capacity_locked(*record) &&
                !obsolete_credentials) {
                try {
                    mark_active_locked(record, started, borrow_opts);
                    try {
                        acquired_event = borrow_event{record->endpoint.id, borrow_opts.tag};
                    } catch (...) {
                        acquired_event.reset();
                    }
                    activated = true;
                } catch (...) {
                    record->state = connection_state::retired;
                    increment_stat_locked(&pool_stats::retired_total);
                    activation_failed = true;
                    activation_error = std::current_exception();
                }
            } else if (!closed_) {
                if (obsolete_credentials) {
                    increment_stat_locked(&pool_stats::credential_drained_total);
                }
                increment_stat_locked(&pool_stats::retired_total);
            }
        }
        if (activation_failed) {
            close_record(record);
            std::rethrow_exception(activation_error);
        }
        if (activated) {
            if (acquired_event) {
                fire_borrow_acquired(*acquired_event);
            }
            return borrowed_connection<T>(
                this->shared_from_this(), record, record->lease_generation);
        }
        close_record(record);
        if (closed_) {
            throw pool_closed();
        }
        throw borrow_timeout();
    }

    void mark_active_locked(const std::shared_ptr<connection_record<T>>& record,
                            clock::time_point started,
                            const borrow_options& borrow_opts) {
        const auto borrowed_at = clock::now();
        std::vector<std::string> runtime_tags;
        append_unique(runtime_tags, borrow_opts.attach_tags);
        std::string pin_token = record->pin_token;
        if (!borrow_opts.pin_token.empty()) {
            pin_token = borrow_opts.pin_token;
        }
        std::string tenant_id = borrow_opts.tenant_id;
        auto locality_plan = make_locality_update_plan_locked(*record, borrow_opts, borrowed_at);
        auto& endpoint_runtime = endpoint_runtime_locked(record->endpoint.id);
        prepare_active_tenant_locked(tenant_id);
        auto [active_it, inserted] = active_records_.emplace(record->id, record);
        if (!inserted) {
            active_it->second = record;
        }

        record->state = connection_state::active;
        record->lease_generation = saturating_u64_add(record->lease_generation, 1);
        record->borrowed_at = borrowed_at;
        record->leak_reported = false;
        record->protocol_state = options_.protocol.default_state;
        record->runtime_tags.swap(runtime_tags);
        record->pin_token.swap(pin_token);
        retain_active_tenant_prepared_locked(*record, tenant_id);
        record->reuse_count = saturating_size_add(record->reuse_count, 1);
        increment_u64_saturated(active_connections_);
        increment_u64_saturated(endpoint_runtime.active_connections);
        record_endpoint_success_locked(record->endpoint.id);
        apply_locality_update_plan_locked(*record, locality_plan, record->borrowed_at);
        increment_stat_locked(&pool_stats::borrowed_total);
        const auto wait_ns = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(record->borrowed_at - started).count());
        record_wait_time_locked(wait_ns);
    }

    void update_record_locality_locked(connection_record<T>& record,
                                       const borrow_options& borrow_opts,
                                       clock::time_point now) {
        auto plan = make_locality_update_plan_locked(record, borrow_opts, now);
        apply_locality_update_plan_locked(record, plan, now);
    }

    static int cleanliness_rank(resource_cleanliness state) noexcept {
        switch (state) {
            case resource_cleanliness::dirty_resettable:
                return 2;
            case resource_cleanliness::dirty_unresettable:
                return 3;
            case resource_cleanliness::quarantined:
                return 4;
            case resource_cleanliness::pinned:
                return 1;
            case resource_cleanliness::clean:
            default:
                return 0;
        }
    }

    static resource_cleanliness combine_cleanliness(resource_cleanliness left,
                                                     resource_cleanliness right) noexcept {
        return cleanliness_rank(right) > cleanliness_rank(left) ? right : left;
    }

    bool reset_protocol_record(connection_record<T>& record, bool required) noexcept {
        if (!factory_.has_reset() && !required) {
            record.protocol_state = resource_cleanliness::clean;
            return true;
        }
        try {
            const auto result = factory_.reset_protocol(record.connection);
            if (result == reset_result::success) {
                {
                    std::lock_guard<std::mutex> lock(mutex_);
                    increment_stat_locked(&pool_stats::protocol_reset_total);
                }
                record.protocol_state = resource_cleanliness::clean;
                return true;
            }
        } catch (...) {
        }
        {
            std::lock_guard<std::mutex> lock(mutex_);
            increment_stat_locked(&pool_stats::reset_failure_total);
            increment_stat_locked(&pool_stats::protocol_close_total);
        }
        return false;
    }

    bool protocol_return_allows_reuse(connection_record<T>& record) noexcept {
        return_decision decision;
        try {
            decision = factory_.inspect_return_state(record.connection);
        } catch (...) {
            decision.state = resource_cleanliness::quarantined;
            decision.policy = return_policy::quarantine;
        }

        auto state = combine_cleanliness(record.protocol_state, decision.state);
        auto policy = decision.close_instead_of_reuse ? return_policy::close : decision.policy;
        if (!options_.protocol.reusable) {
            policy = return_policy::close;
        }
        if (!options_.protocol.allow_cross_tenant_reuse &&
            (!record.tenant_id.empty() || !record.stream_reuse_tenant_id.empty())) {
            policy = return_policy::close;
        }
        if (state == resource_cleanliness::dirty_unresettable &&
            policy == return_policy::reuse) {
            policy = options_.protocol.dirty_unresettable_policy;
        }
        if (state == resource_cleanliness::quarantined &&
            policy == return_policy::reuse) {
            policy = options_.protocol.quarantined_policy;
        }

        if (policy == return_policy::quarantine ||
            state == resource_cleanliness::quarantined) {
            std::lock_guard<std::mutex> lock(mutex_);
            increment_stat_locked(&pool_stats::protocol_quarantine_total);
            increment_stat_locked(&pool_stats::protocol_close_total);
            record.protocol_state = resource_cleanliness::quarantined;
            return false;
        }

        if (policy == return_policy::close ||
            state == resource_cleanliness::dirty_unresettable ||
            !options_.protocol.reusable) {
            std::lock_guard<std::mutex> lock(mutex_);
            increment_stat_locked(&pool_stats::protocol_close_total);
            record.protocol_state = state;
            return false;
        }

        const bool needs_reset =
            policy == return_policy::reset_then_reuse ||
            state == resource_cleanliness::dirty_resettable ||
            (options_.reset_on_return && state != resource_cleanliness::pinned);
        if (needs_reset) {
            const bool reset_required =
                policy == return_policy::reset_then_reuse ||
                state == resource_cleanliness::dirty_resettable;
            if (!options_.protocol.resettable) {
                std::lock_guard<std::mutex> lock(mutex_);
                increment_stat_locked(&pool_stats::protocol_close_total);
                record.protocol_state = state == resource_cleanliness::clean
                    ? resource_cleanliness::dirty_unresettable
                    : state;
                return false;
            }
            return reset_protocol_record(record, reset_required);
        }

        if (state == resource_cleanliness::pinned) {
            if (record.pin_token.empty()) {
                std::lock_guard<std::mutex> lock(mutex_);
                increment_stat_locked(&pool_stats::protocol_close_total);
                return false;
            }
            record.protocol_state = resource_cleanliness::pinned;
            return true;
        }

        record.protocol_state = resource_cleanliness::clean;
        return true;
    }

    bool prepare_returned_record(connection_record<T>& record) noexcept {
        if (!protocol_return_allows_reuse(record)) {
            return false;
        }
        if (options_.validate_on_return && !check_health(record)) {
            return false;
        }
        return true;
    }

    bool check_health(connection_record<T>& record) noexcept {
        if (!checker_.check) {
            return true;
        }
        std::optional<health_event> event;
        bool ok = false;
        bool failed = false;
        const auto make_event = [&](std::string_view reason) noexcept {
            try {
                event = health_event{record.id, record.endpoint.id, std::string(reason)};
            } catch (...) {
                event.reset();
            }
        };
        try {
            const auto result = checker_.check(record.connection);
            ok = result.ok();
            if (!ok) {
                failed = true;
                make_event(result.reason());
            }
        } catch (const std::exception& ex) {
            failed = true;
            make_event(ex.what());
        } catch (...) {
            failed = true;
            make_event("unknown error");
        }

        if (failed) {
            std::lock_guard<std::mutex> lock(mutex_);
            record_health_failure_locked(record.endpoint.id);
        } else if (ok) {
            std::lock_guard<std::mutex> lock(mutex_);
            record_endpoint_success_locked(record.endpoint.id);
        }
        if (event) {
            fire_health_failed(*event);
        }
        return ok;
    }

    void retire_checked_record(const std::shared_ptr<connection_record<T>>& record) {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (checking_connections_ > 0) {
                --checking_connections_;
            }
            auto& endpoint_runtime = endpoint_runtime_locked(record->endpoint.id);
            if (endpoint_runtime.checking_connections > 0) {
                --endpoint_runtime.checking_connections;
            }
            increment_stat_locked(&pool_stats::retired_total);
            record->state = connection_state::broken;
        }
        close_record(record);
    }

    void close_record(const std::shared_ptr<connection_record<T>>& record) noexcept {
        if (!record) {
            return;
        }
        record->state = connection_state::closing;
        if (record->endpoint.close == close_order::affinity_executor &&
            options_.resources.close_executor) {
            close_record_on_affinity_executor(record);
        } else {
            factory_.close_connection(record->connection);
        }
        record->state = connection_state::retired;
    }

    void close_record_on_affinity_executor(
        const std::shared_ptr<connection_record<T>>& record) noexcept {
        std::shared_ptr<std::promise<void>> done;
        std::future<void> future;
        std::shared_ptr<background_work_guard> background;
        std::shared_ptr<std::atomic_bool> close_started;
        try {
            done = std::make_shared<std::promise<void>>();
            future = done->get_future();
            auto factory = factory_;
            background = std::make_shared<background_work_guard>(make_background_work_guard());
            close_started = std::make_shared<std::atomic_bool>(false);
            options_.resources.close_executor(
                [factory = std::move(factory),
                 record,
                 done,
                 background,
                 close_started]() mutable {
                background->mark_current_thread();
                if (!close_started->exchange(true, std::memory_order_acq_rel)) {
                    factory.close_connection(record->connection);
                }
                try {
                    done->set_value();
                } catch (...) {
                }
                background->release();
            });
        } catch (...) {
            bool should_close = true;
            if (close_started) {
                should_close = !close_started->exchange(true, std::memory_order_acq_rel);
            }
            if (should_close) {
                factory_.close_connection(record->connection);
            }
            if (background) {
                background->release();
            }
            return;
        }

        const auto timeout = options_.resources.close_timeout;
        if (timeout.count() <= 0) {
            future.wait();
            return;
        }
        if (future.wait_for(timeout) != std::future_status::ready) {
            try {
                std::lock_guard<std::mutex> lock(mutex_);
                increment_stat_locked(&pool_stats::close_timeout_total);
            } catch (...) {
            }
            fire_sampled_log("close_timeout", record->endpoint.id, {});
            switch (options_.resources.timeout_policy) {
                case close_timeout_policy::detach_after_timeout:
                    background->release();
                    break;
                case close_timeout_policy::fallback_sync_after_timeout:
                    if (!close_started->exchange(true, std::memory_order_acq_rel)) {
                        factory_.close_connection(record->connection);
                        try {
                            done->set_value();
                        } catch (...) {
                        }
                    }
                    background->release();
                    break;
                case close_timeout_policy::wait_for_background:
                default:
                    future.wait();
                    break;
            }
        }
    }

    void join_reaper_if_possible() noexcept {
        if (!reaper_thread_.joinable()) {
            return;
        }
        if (reaper_thread_.get_id() == std::this_thread::get_id()) {
            return;
        }
        reaper_thread_.join();
    }

    void reaper_loop() {
        while (true) {
            {
                std::unique_lock<std::mutex> lock(mutex_);
                const auto interval = options_.reaper_interval;
                cv_.wait_for(lock, interval, [this] { return stop_reaper_; });
                if (stop_reaper_) {
                    break;
                }
            }
            enforce_credential_deadlines();
            run_idle_health_checks();
            if (options_.purge != purge_policy::manual) {
                reap_idle();
            }
            detect_leaks();
        }
    }

    void run_idle_health_checks() {
        if (!checker_.check || options_.health_check_interval.count() <= 0) {
            return;
        }
        std::vector<std::shared_ptr<connection_record<T>>> records;
        const auto now = clock::now();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (closed_) {
                return;
            }
            if (last_health_check_ != clock::time_point{} &&
                now - last_health_check_ < options_.health_check_interval) {
                return;
            }
            last_health_check_ = now;
            const auto reserve_idle = std::max<std::size_t>(
                options_.min_size, idle_.size() > 1 ? std::size_t{1} : std::size_t{0});
            const auto checkable = idle_.size() > reserve_idle ? idle_.size() - reserve_idle : std::size_t{0};
            const auto batch_limit = std::max<std::size_t>(std::size_t{1}, options_.max_size / 4);
            const auto target = std::min(checkable, batch_limit);
            while (records.size() < target && !idle_.empty()) {
                auto record = idle_.front();
                pop_front_idle_locked();
                auto& runtime = endpoint_runtime_locked(record->endpoint.id);
                if (runtime.idle_connections > 0) {
                    --runtime.idle_connections;
                }
                ++runtime.checking_connections;
                record->state = connection_state::checking;
                ++checking_connections_;
                records.push_back(record);
            }
        }

        std::vector<std::pair<std::shared_ptr<connection_record<T>>, bool>> results;
        results.reserve(records.size());
        for (auto& record : records) {
            results.emplace_back(record, check_health(*record));
        }

        std::vector<std::shared_ptr<connection_record<T>>> to_close;
        {
            std::lock_guard<std::mutex> lock(mutex_);
            for (auto& [record, healthy] : results) {
                if (checking_connections_ > 0) {
                    --checking_connections_;
                }
                auto& runtime = endpoint_runtime_locked(record->endpoint.id);
                if (runtime.checking_connections > 0) {
                    --runtime.checking_connections;
                }
                const bool obsolete_credentials = record_credentials_obsolete_locked(*record);
                if (closed_ || !healthy || endpoint_unavailable_locked(record->endpoint.id) ||
                    record_endpoint_metadata_obsolete_locked(*record) ||
                    record_endpoint_over_capacity_locked(*record) ||
                    obsolete_credentials || should_retire_locked(*record, now)) {
                    record->state = healthy ? connection_state::retired : connection_state::broken;
                    if (obsolete_credentials) {
                        increment_stat_locked(&pool_stats::credential_drained_total);
                    }
                    increment_stat_locked(&pool_stats::retired_total);
                    to_close.push_back(record);
                } else {
                    record->state = connection_state::idle;
                    record->last_used_at = now;
                    push_idle_record_locked(record);
                    ++endpoint_runtime_locked(record->endpoint.id).idle_connections;
                }
            }
        }
        for (auto& record : to_close) {
            close_record(record);
        }
        cv_.notify_all();
    }

    void reap_idle() {
        std::vector<std::shared_ptr<connection_record<T>>> to_close;
        const auto now = clock::now();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            auto it = idle_.begin();
            while (it != idle_.end()) {
                auto& record = *it;
                const auto total = total_connections_locked();
                const bool can_drop = total > options_.min_size;
                const bool over_capacity = total > options_.max_size;
                const bool obsolete_credentials = record_credentials_obsolete_locked(*record);
                const bool endpoint_obsolete = record_endpoint_metadata_obsolete_locked(*record);
                if (endpoint_unavailable_locked(record->endpoint.id) ||
                    endpoint_obsolete ||
                    obsolete_credentials ||
                    (can_drop && (over_capacity || should_retire_locked(*record, now)))) {
                    record->state = connection_state::retired;
                    to_close.push_back(record);
                    it = erase_idle_at_locked(it);
                    auto& runtime = endpoint_runtime_locked(record->endpoint.id);
                    if (runtime.idle_connections > 0) {
                        --runtime.idle_connections;
                    }
                    if (obsolete_credentials) {
                        increment_stat_locked(&pool_stats::credential_drained_total);
                    }
                    increment_stat_locked(&pool_stats::retired_total);
                } else {
                    ++it;
                }
            }
        }
        for (auto& record : to_close) {
            close_record(record);
        }
    }

    void detect_leaks() {
        if (!options_.enable_leak_detection ||
            !options_.hooks.on_leak_detected ||
            options_.leak_detection_threshold.count() <= 0) {
            return;
        }
        std::vector<leak_event> events;
        const auto now = clock::now();
        {
            std::lock_guard<std::mutex> lock(mutex_);
            for (auto& [id, record] : active_records_) {
                const auto held_for = std::chrono::duration_cast<std::chrono::milliseconds>(
                    now - record->borrowed_at);
                if (!record->leak_reported &&
                    held_for >= options_.leak_detection_threshold) {
                    record->leak_reported = true;
                    increment_stat_locked(&pool_stats::leak_detected_total);
                    events.push_back(leak_event{
                        id,
                        record->endpoint.id,
                        record->tenant_id,
                        record->pin_token,
                        combined_record_tags_locked(*record),
                        held_for});
                }
            }
        }
        for (const auto& event : events) {
            fire_leak_detected(event);
        }
    }

    bool should_retire_locked(const connection_record<T>& record, clock::time_point now) const {
        if (options_.max_reuse_count > 0 && record.reuse_count >= options_.max_reuse_count) {
            return true;
        }
        if (options_.max_lifetime.count() > 0 &&
            now - record.created_at >= options_.max_lifetime) {
            return true;
        }
        if (options_.idle_timeout.count() > 0 &&
            record.state == connection_state::idle &&
            now - record.last_used_at >= options_.idle_timeout) {
            return true;
        }
        if (record.credential_expires_at != std::chrono::system_clock::time_point{} &&
            options_.credentials.pre_expire_drain.count() >= 0 &&
            ::ucp::detail::saturated_time_add<std::chrono::system_clock>(
                std::chrono::system_clock::now(), options_.credentials.pre_expire_drain) >=
                    record.credential_expires_at) {
            return true;
        }
        return false;
    }

    bool can_create_locked() const noexcept {
        const auto total = total_connections_with_orphans_locked();
        return total < options_.max_size;
    }

    std::uint64_t total_connections_locked() const noexcept {
        auto total = size_to_u64_saturated(idle_.size());
        total = saturating_u64_add(total, active_connections_);
        total = saturating_u64_add(total, creating_connections_);
        total = saturating_u64_add(total, checking_connections_);
        return total;
    }

    std::uint64_t total_connections_with_orphans_locked() const noexcept {
        return saturating_u64_add(total_connections_locked(), orphaned_creates_);
    }

    static std::uint64_t endpoint_total_connections_locked(
        const endpoint_runtime& runtime) noexcept {
        auto total = runtime.idle_connections;
        total = saturating_u64_add(total, runtime.active_connections);
        total = saturating_u64_add(total, runtime.creating_connections);
        total = saturating_u64_add(total, runtime.checking_connections);
        return total;
    }

    void throw_if_closed_locked() const {
        if (closed_) {
            throw pool_closed();
        }
    }

    void fire_borrow_queued(const borrow_event& event) const noexcept {
        fire_sampled_log("borrow_queued", event.endpoint_id, event.tag);
        try {
            if (options_.hooks.on_borrow_queued) {
                options_.hooks.on_borrow_queued(event);
            }
        } catch (...) {
        }
    }

    void fire_borrow_acquired(const borrow_event& event) const noexcept {
        fire_sampled_log("borrow_acquired", event.endpoint_id, event.tag);
        try {
            if (options_.hooks.on_borrow_acquired) {
                options_.hooks.on_borrow_acquired(event);
            }
        } catch (...) {
        }
    }

    void fire_connection_returned(const connection_event& event) const noexcept {
        fire_sampled_log("connection_returned", event.endpoint_id, {});
        try {
            if (options_.hooks.on_connection_returned) {
                options_.hooks.on_connection_returned(event);
            }
        } catch (...) {
        }
    }

    void fire_connection_invalidated(const connection_event& event) const noexcept {
        fire_sampled_log("connection_invalidated", event.endpoint_id, {});
        try {
            if (options_.hooks.on_connection_invalidated) {
                options_.hooks.on_connection_invalidated(event);
            }
        } catch (...) {
        }
    }

    void fire_health_failed(const health_event& event) const noexcept {
        fire_sampled_log("health_failed", event.endpoint_id, event.reason);
        try {
            if (options_.hooks.on_health_failed) {
                options_.hooks.on_health_failed(event);
            }
        } catch (...) {
        }
    }

    void fire_leak_detected(const leak_event& event) const noexcept {
        fire_sampled_log("leak_detected", event.endpoint_id, event.pin_token);
        try {
            if (options_.hooks.on_leak_detected) {
                options_.hooks.on_leak_detected(event);
            }
        } catch (...) {
        }
    }

    void fire_sampled_log(std::string_view event,
                          std::string_view endpoint_id,
                          std::string_view detail) const noexcept {
        if (!options_.hooks.on_sampled_log || options_.sampled_log_every_n == 0) {
            return;
        }
        const auto sequence = sampled_log_counter_.fetch_add(1, std::memory_order_relaxed) + 1;
        if (sequence % options_.sampled_log_every_n != 0) {
            return;
        }
        try {
            std::ostringstream out;
            out << "event=" << event
                << " endpoint=" << endpoint_id
                << " detail=" << detail
                << " sequence=" << sequence;
            options_.hooks.on_sampled_log(out.str());
        } catch (...) {
        }
    }

    connection_factory<T> factory_;
    health_checker<T> checker_;
    pool_options options_;
    std::string topology_version_;
    security_context current_security_context_;
    endpoint_router router_;

    mutable std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<std::shared_ptr<connection_record<T>>> idle_;
    std::unordered_map<std::string,
                       std::unordered_map<std::uint64_t, std::shared_ptr<connection_record<T>>>>
        idle_by_endpoint_;
    std::deque<std::shared_ptr<waiter_node>> waiters_;
    std::deque<clock::time_point> create_timestamps_;
    std::deque<clock::time_point> retry_budget_timestamps_;
    std::unordered_map<std::uint64_t, std::shared_ptr<connection_record<T>>> active_records_;
    std::unordered_map<std::string, endpoint_runtime> endpoint_runtime_;
    std::unordered_map<std::string, tenant_runtime> tenant_runtime_;
    std::unordered_map<std::string, std::uint64_t> tenant_active_counts_;
    std::unordered_map<std::string, std::uint64_t> orphaned_creates_by_endpoint_;
    std::uint64_t active_connections_ = 0;
    std::uint64_t active_streams_ = 0;
    std::uint64_t creating_connections_ = 0;
    std::uint64_t checking_connections_ = 0;
    std::uint64_t waiting_requests_ = 0;
    std::uint64_t orphan_create_budget_used_ = 0;
    std::uint64_t orphaned_creates_ = 0;
    std::uint64_t background_work_ = 0;
    bool closed_ = false;
    bool stop_reaper_ = false;
    pool_stats stats_;
    std::atomic<std::uint64_t> next_id_{1};
    mutable std::atomic<std::uint64_t> sampled_log_counter_{0};
    std::uint64_t next_waiter_sequence_ = 1;
    std::uint64_t wait_histogram_sample_sequence_ = 0;
    clock::time_point last_health_check_{};
    std::thread reaper_thread_;

    inline static thread_local background_work_guard* background_work_stack_ = nullptr;
};

} // namespace detail

template <class T>
borrowed_connection<T>::borrowed_connection(
    std::shared_ptr<detail::pool_state<T>> state,
    std::shared_ptr<detail::connection_record<T>> record,
    std::uint64_t lease_generation) noexcept
    : state_(std::move(state)),
      record_(std::move(record)),
      lease_generation_(lease_generation) {}

template <class T>
borrowed_connection<T>::borrowed_connection(borrowed_connection&& other) noexcept
    : state_(std::move(other.state_)),
      record_(std::move(other.record_)),
      lease_generation_(other.lease_generation_),
      invalidated_(other.invalidated_) {
    other.lease_generation_ = 0;
    other.invalidated_ = false;
}

template <class T>
borrowed_connection<T>& borrowed_connection<T>::operator=(borrowed_connection&& other) noexcept {
    if (this != &other) {
        reset();
        state_ = std::move(other.state_);
        record_ = std::move(other.record_);
        lease_generation_ = other.lease_generation_;
        invalidated_ = other.invalidated_;
        other.lease_generation_ = 0;
        other.invalidated_ = false;
    }
    return *this;
}

template <class T>
borrowed_connection<T>::~borrowed_connection() {
    reset();
}

template <class T>
T& borrowed_connection<T>::get() noexcept {
    return record_->connection;
}

template <class T>
const T& borrowed_connection<T>::get() const noexcept {
    return record_->connection;
}

template <class T>
T* borrowed_connection<T>::operator->() noexcept {
    return &record_->connection;
}

template <class T>
const T* borrowed_connection<T>::operator->() const noexcept {
    return &record_->connection;
}

template <class T>
T& borrowed_connection<T>::operator*() noexcept {
    return record_->connection;
}

template <class T>
const T& borrowed_connection<T>::operator*() const noexcept {
    return record_->connection;
}

template <class T>
void borrowed_connection<T>::invalidate() noexcept {
    invalidated_ = true;
}

template <class T>
void borrowed_connection<T>::mark_protocol_state(resource_cleanliness state) noexcept {
    if (state_ && record_) {
        state_->set_protocol_state(record_, lease_generation_, state);
    }
}

template <class T>
void borrowed_connection<T>::mark_clean() noexcept {
    mark_protocol_state(resource_cleanliness::clean);
}

template <class T>
void borrowed_connection<T>::mark_dirty_resettable() noexcept {
    mark_protocol_state(resource_cleanliness::dirty_resettable);
}

template <class T>
void borrowed_connection<T>::mark_dirty_unresettable() noexcept {
    mark_protocol_state(resource_cleanliness::dirty_unresettable);
}

template <class T>
void borrowed_connection<T>::quarantine() noexcept {
    mark_protocol_state(resource_cleanliness::quarantined);
}

template <class T>
void borrowed_connection<T>::pin(std::string pin_token) noexcept {
    if (state_ && record_) {
        state_->pin_record(record_, lease_generation_, std::move(pin_token));
    }
}

template <class T>
void borrowed_connection<T>::unpin() noexcept {
    if (state_ && record_) {
        state_->unpin_record(record_, lease_generation_);
    }
}

template <class T>
resource_cleanliness borrowed_connection<T>::protocol_state() const noexcept {
    if (state_ && record_) {
        return state_->protocol_state_of(record_, lease_generation_);
    }
    return resource_cleanliness::quarantined;
}

template <class T>
transaction_scope<T> borrowed_connection<T>::begin_transaction() noexcept {
    return transaction_scope<T>(state_, record_, lease_generation_);
}

template <class T>
session_guard<T> borrowed_connection<T>::pin_session(std::string pin_token) noexcept {
    return session_guard<T>(state_, record_, lease_generation_, std::move(pin_token));
}

template <class T>
void borrowed_connection<T>::reset() noexcept {
    if (state_ && record_) {
        state_->return_record(std::move(record_), invalidated_);
    }
    state_.reset();
    record_.reset();
    lease_generation_ = 0;
    invalidated_ = false;
}

template <class T>
bool borrowed_connection<T>::is_valid() const noexcept {
    return record_ &&
        !record_->force_invalidated.load(std::memory_order_acquire);
}

template <class T>
bool borrowed_connection<T>::valid() const noexcept {
    return is_valid();
}

template <class T>
borrowed_connection<T>::operator bool() const noexcept {
    return valid();
}

template <class T>
transaction_scope<T>::transaction_scope(
    std::shared_ptr<detail::pool_state<T>> state,
    std::shared_ptr<detail::connection_record<T>> record,
    std::uint64_t lease_generation) noexcept
    : state_(std::move(state)),
      record_(std::move(record)),
      lease_generation_(lease_generation),
      active_(state_ && record_) {
    if (active_) {
        state_->set_protocol_state(
            record_, lease_generation_, resource_cleanliness::dirty_resettable);
    }
}

template <class T>
transaction_scope<T>::transaction_scope(transaction_scope&& other) noexcept
    : state_(std::move(other.state_)),
      record_(std::move(other.record_)),
      lease_generation_(other.lease_generation_),
      active_(other.active_) {
    other.lease_generation_ = 0;
    other.active_ = false;
}

template <class T>
transaction_scope<T>& transaction_scope<T>::operator=(transaction_scope&& other) noexcept {
    if (this != &other) {
        reset();
        state_ = std::move(other.state_);
        record_ = std::move(other.record_);
        lease_generation_ = other.lease_generation_;
        active_ = other.active_;
        other.lease_generation_ = 0;
        other.active_ = false;
    }
    return *this;
}

template <class T>
transaction_scope<T>::~transaction_scope() {
    reset();
}

template <class T>
void transaction_scope<T>::commit() noexcept {
    if (state_ && record_) {
        state_->set_protocol_state(record_, lease_generation_, resource_cleanliness::clean);
    }
    state_.reset();
    record_.reset();
    lease_generation_ = 0;
    active_ = false;
}

template <class T>
void transaction_scope<T>::rollback() noexcept {
    if (state_ && record_) {
        state_->set_protocol_state(record_, lease_generation_, resource_cleanliness::clean);
    }
    state_.reset();
    record_.reset();
    lease_generation_ = 0;
    active_ = false;
}

template <class T>
void transaction_scope<T>::reset() noexcept {
    state_.reset();
    record_.reset();
    lease_generation_ = 0;
    active_ = false;
}

template <class T>
bool transaction_scope<T>::active() const noexcept {
    return active_;
}

template <class T>
session_guard<T>::session_guard(
    std::shared_ptr<detail::pool_state<T>> state,
    std::shared_ptr<detail::connection_record<T>> record,
    std::uint64_t lease_generation,
    std::string pin_token) noexcept
    : state_(std::move(state)),
      record_(std::move(record)),
      lease_generation_(lease_generation),
      pin_token_(std::move(pin_token)),
      active_(state_ && record_) {
    if (active_) {
        state_->pin_record(record_, lease_generation_, pin_token_);
    }
}

template <class T>
session_guard<T>::session_guard(session_guard&& other) noexcept
    : state_(std::move(other.state_)),
      record_(std::move(other.record_)),
      lease_generation_(other.lease_generation_),
      pin_token_(std::move(other.pin_token_)),
      active_(other.active_) {
    other.lease_generation_ = 0;
    other.active_ = false;
}

template <class T>
session_guard<T>& session_guard<T>::operator=(session_guard&& other) noexcept {
    if (this != &other) {
        release();
        state_ = std::move(other.state_);
        record_ = std::move(other.record_);
        lease_generation_ = other.lease_generation_;
        pin_token_ = std::move(other.pin_token_);
        active_ = other.active_;
        other.lease_generation_ = 0;
        other.active_ = false;
    }
    return *this;
}

template <class T>
session_guard<T>::~session_guard() {
    release();
}

template <class T>
void session_guard<T>::release() noexcept {
    if (state_ && record_) {
        state_->unpin_record(record_, lease_generation_, pin_token_);
    }
    state_.reset();
    record_.reset();
    lease_generation_ = 0;
    pin_token_.clear();
    active_ = false;
}

template <class T>
bool session_guard<T>::active() const noexcept {
    return active_;
}

template <class T>
stream_lease<T>::stream_lease(
    std::shared_ptr<detail::pool_state<T>> state,
    std::shared_ptr<detail::connection_record<T>> record,
    std::string tenant_id) noexcept
    : state_(std::move(state)),
      record_(std::move(record)),
      tenant_id_(std::move(tenant_id)) {}

template <class T>
stream_lease<T>::stream_lease(stream_lease&& other) noexcept
    : state_(std::move(other.state_)),
      record_(std::move(other.record_)),
      tenant_id_(std::move(other.tenant_id_)),
      invalidated_(other.invalidated_) {
    other.invalidated_ = false;
}

template <class T>
stream_lease<T>& stream_lease<T>::operator=(stream_lease&& other) noexcept {
    if (this != &other) {
        reset();
        state_ = std::move(other.state_);
        record_ = std::move(other.record_);
        tenant_id_ = std::move(other.tenant_id_);
        invalidated_ = other.invalidated_;
        other.invalidated_ = false;
    }
    return *this;
}

template <class T>
stream_lease<T>::~stream_lease() {
    reset();
}

template <class T>
T& stream_lease<T>::get() noexcept {
    return record_->connection;
}

template <class T>
const T& stream_lease<T>::get() const noexcept {
    return record_->connection;
}

template <class T>
T* stream_lease<T>::operator->() noexcept {
    return &record_->connection;
}

template <class T>
const T* stream_lease<T>::operator->() const noexcept {
    return &record_->connection;
}

template <class T>
T& stream_lease<T>::operator*() noexcept {
    return record_->connection;
}

template <class T>
const T& stream_lease<T>::operator*() const noexcept {
    return record_->connection;
}

template <class T>
void stream_lease<T>::invalidate() noexcept {
    invalidated_ = true;
}

template <class T>
void stream_lease<T>::drain_connection() noexcept {
    if (state_ && record_) {
        state_->drain_stream_record(record_);
    }
}

template <class T>
void stream_lease<T>::reset() noexcept {
    if (state_ && record_) {
        state_->return_stream_record(std::move(record_), invalidated_, std::move(tenant_id_));
    }
    state_.reset();
    record_.reset();
    tenant_id_.clear();
    invalidated_ = false;
}

template <class T>
bool stream_lease<T>::is_valid() const noexcept {
    return record_ &&
        !record_->force_invalidated.load(std::memory_order_acquire);
}

template <class T>
bool stream_lease<T>::valid() const noexcept {
    return is_valid();
}

template <class T>
stream_lease<T>::operator bool() const noexcept {
    return valid();
}

template <class T>
class connection_pool {
public:
    explicit connection_pool(connection_factory<T> factory,
                             pool_options options = {})
        : state_(std::make_shared<detail::pool_state<T>>(
              std::move(factory), health_checker<T>{}, std::move(options))) {
        state_->warmup();
    }

    connection_pool(connection_factory<T> factory,
                    health_checker<T> checker,
                    pool_options options = {})
        : state_(std::make_shared<detail::pool_state<T>>(
              std::move(factory), std::move(checker), std::move(options))) {
        state_->warmup();
    }

    connection_pool(const connection_pool&) = delete;
    connection_pool& operator=(const connection_pool&) = delete;
    connection_pool(connection_pool&&) noexcept = default;
    connection_pool& operator=(connection_pool&&) noexcept = default;

    ~connection_pool() {
        close();
    }

    borrowed_connection<T> borrow(const borrow_options& options = {}) {
        return state_->borrow(options);
    }

    borrowed_connection<T> borrow(borrow_options_view options) {
        return state_->borrow(options);
    }

    borrowed_connection<T> borrow_fast(borrow_options_view options) {
        return state_->borrow_fast(options);
    }

    std::optional<borrowed_connection<T>> try_borrow(const borrow_options& options = {}) {
        return state_->try_borrow(options);
    }

    std::optional<borrowed_connection<T>> try_borrow(borrow_options_view options) {
        return state_->try_borrow(options);
    }

    std::optional<borrowed_connection<T>> try_borrow_fast(borrow_options_view options) {
        return state_->try_borrow_fast(options);
    }

    std::optional<borrowed_connection<T>> borrow_for(std::chrono::milliseconds timeout,
                                                     const borrow_options& options = {}) {
        return state_->borrow_for(timeout, options);
    }

    std::optional<borrowed_connection<T>> borrow_for(std::chrono::milliseconds timeout,
                                                     borrow_options_view options) {
        return state_->borrow_for(timeout, options);
    }

    std::optional<borrowed_connection<T>> borrow_for(std::chrono::milliseconds timeout,
                                                     std::stop_token stop_token,
                                                     const borrow_options& options = {}) {
        return state_->borrow_for(timeout, stop_token, options);
    }

    std::optional<borrowed_connection<T>> borrow_for(std::chrono::milliseconds timeout,
                                                     std::stop_token stop_token,
                                                     borrow_options_view options) {
        return state_->borrow_for(timeout, stop_token, options);
    }

    std::optional<borrowed_connection<T>> borrow_until(
        std::chrono::steady_clock::time_point deadline,
        std::stop_token stop_token,
        const borrow_options& options = {}) {
        return state_->borrow_until(deadline, stop_token, options);
    }

    std::optional<borrowed_connection<T>> borrow_until(
        std::chrono::steady_clock::time_point deadline,
        std::stop_token stop_token,
        borrow_options_view options) {
        return state_->borrow_until(deadline, stop_token, options);
    }

    std::future<borrowed_connection<T>> borrow_async(const borrow_options& options = {}) {
        return state_->borrow_async(options);
    }

    std::future<borrowed_connection<T>> borrow_async(borrow_options_view options) {
        return state_->borrow_async(options);
    }

    shadow_connection<T> shadow_borrow(const borrow_options& primary_options,
                                       borrow_options shadow_options = {}) {
        return state_->shadow_borrow(primary_options, std::move(shadow_options));
    }

    stream_lease<T> borrow_stream(const borrow_options& options = {}) {
        return state_->borrow_stream(options);
    }

    std::optional<stream_lease<T>> try_borrow_stream(const borrow_options& options = {}) {
        return state_->try_borrow_stream(options);
    }

    std::optional<stream_lease<T>> borrow_stream_for(std::chrono::milliseconds timeout,
                                                     const borrow_options& options = {}) {
        return state_->borrow_stream_for(timeout, options);
    }

    std::optional<stream_lease<T>> borrow_stream_for(std::chrono::milliseconds timeout,
                                                     std::stop_token stop_token,
                                                     const borrow_options& options = {}) {
        return state_->borrow_stream_for(timeout, stop_token, options);
    }

    std::optional<stream_lease<T>> borrow_stream_until(
        std::chrono::steady_clock::time_point deadline,
        std::stop_token stop_token,
        const borrow_options& options = {}) {
        return state_->borrow_stream_until(deadline, stop_token, options);
    }

    std::future<stream_lease<T>> borrow_stream_async(const borrow_options& options = {}) {
        return state_->borrow_stream_async(options);
    }

    void warmup() {
        state_->warmup();
    }

    void resize(pool_resize_options options) {
        state_->resize(options);
    }

    void update_endpoints(endpoint_update update) {
        state_->update_endpoints(std::move(update));
    }

    void update_endpoints(std::vector<endpoint_config> endpoints) {
        state_->update_endpoints(std::move(endpoints));
    }

    void update_from_provider() {
        state_->update_from_provider();
    }

    void update_from_provider(endpoint_provider& provider) {
        state_->update_from_provider(provider);
    }

    void apply_policy_update(policy_snapshot snapshot) {
        state_->apply_policy_update(std::move(snapshot));
    }

    void update_policy_from_provider() {
        state_->update_policy_from_provider();
    }

    void update_policy_from_provider(policy_provider& provider) {
        state_->update_policy_from_provider(provider);
    }

    void drain_endpoint(std::string endpoint_id) {
        state_->drain_endpoint(std::move(endpoint_id));
    }

    bool drain_endpoint_until(std::string endpoint_id,
                              std::chrono::steady_clock::time_point deadline) {
        return state_->drain_endpoint_until(std::move(endpoint_id), deadline);
    }

    bool drain_endpoint(std::string endpoint_id,
                        std::chrono::steady_clock::time_point deadline) {
        return state_->drain_endpoint(std::move(endpoint_id), deadline);
    }

    bool drain_endpoint_for(std::string endpoint_id, std::chrono::milliseconds timeout) {
        return state_->drain_endpoint_for(std::move(endpoint_id), timeout);
    }

    void record_endpoint_latency(const std::string& endpoint_id,
                                 std::chrono::milliseconds latency,
                                 bool success = true) {
        state_->record_endpoint_latency(endpoint_id, latency, success);
    }

    void observe_endpoint_latency(const std::string& endpoint_id,
                                  std::chrono::milliseconds latency) {
        state_->observe_endpoint_latency(endpoint_id, latency);
    }

    void record_tenant_result(const std::string& tenant_id, bool success = true) {
        state_->record_tenant_result(tenant_id, success);
    }

    void rotate_credentials() {
        state_->rotate_credentials();
    }

    void rotate_credentials(credential_snapshot snapshot) {
        state_->rotate_credentials(std::move(snapshot));
    }

    void close() noexcept {
        if (state_) {
            state_->close();
        }
    }

    [[nodiscard]] pool_stats stats() const {
        return state_->snapshot();
    }

    [[nodiscard]] std::string dump_json() const {
        return state_->dump_json();
    }

    [[nodiscard]] std::string dump_diagnostics_json() const {
        return state_->dump_diagnostics_json();
    }

    [[nodiscard]] std::string to_prometheus(std::string_view pool_name = {}) const {
        return state_->to_prometheus(pool_name);
    }

private:
    std::shared_ptr<detail::pool_state<T>> state_;
};

} // namespace ucp
