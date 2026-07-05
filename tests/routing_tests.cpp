#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {

struct routed_connection {
    int id = 0;
    std::string endpoint_id;
};

ucp::connection_factory<routed_connection> make_routed_factory(std::atomic<int>& created) {
    ucp::connection_factory<routed_connection> factory;
    factory.create_for_endpoint = [&](const ucp::endpoint_config& endpoint) {
        return routed_connection{++created, endpoint.id};
    };
    return factory;
}

struct vector_endpoint_provider final : ucp::endpoint_provider {
    ucp::endpoint_update update;

    ucp::endpoint_update snapshot() override {
        return update;
    }
};

struct fixed_tenant_provider final : ucp::tenant_policy_provider {
    ucp::tenant_quota quota;

    std::optional<ucp::tenant_quota> lookup(std::string_view tenant_id) override {
        if (tenant_id == quota.tenant_id) {
            return quota;
        }
        return std::nullopt;
    }
};

struct throwing_tenant_provider final : ucp::tenant_policy_provider {
    std::optional<ucp::tenant_quota> lookup(std::string_view) override {
        throw std::runtime_error("tenant policy unavailable");
    }
};

} // namespace

UCP_TEST(EndpointRouting_GroupRegionAndRoleFiltersEndpoint) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 4;
    options.routing = ucp::routing_policy::read_write_split;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{
            .id = "writer-us",
            .group = "primary",
            .region = "us",
            .role = ucp::endpoint_role::write,
            .weight = 1},
        ucp::endpoint_config{
            .id = "reader-us",
            .group = "replica",
            .region = "us",
            .role = ucp::endpoint_role::read,
            .weight = 1},
        ucp::endpoint_config{
            .id = "reader-eu",
            .group = "replica",
            .region = "eu",
            .role = ucp::endpoint_role::read,
            .weight = 1},
    };

    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options write_options;
    write_options.intent = ucp::borrow_intent::write;
    write_options.group_hint = "primary";
    auto writer = pool.borrow(write_options);

    ucp::borrow_options read_options;
    read_options.intent = ucp::borrow_intent::read;
    read_options.group_hint = "replica";
    read_options.region_hint = "eu";
    auto reader = pool.borrow(read_options);

    UCP_EXPECT_EQ(writer->endpoint_id, std::string("writer-us"));
    UCP_EXPECT_EQ(reader->endpoint_id, std::string("reader-eu"));
}

UCP_TEST(EndpointRouter_PublicSelectHonorsBorrowConstraints) {
    ucp::endpoint_router router;
    std::vector<ucp::endpoint_config> endpoints = {
        ucp::endpoint_config{
            .id = "plain",
            .group = "edge",
            .region = "us",
            .role = ucp::endpoint_role::write,
            .weight = 1},
        ucp::endpoint_config{
            .id = "gpu",
            .group = "edge",
            .region = "us",
            .role = ucp::endpoint_role::read,
            .weight = 1,
            .tags = {"fast"},
            .device = ucp::device_topology{
                .device_id = "gpu-0",
                .numa_node = 1,
                .workload_tags = {"render"},
                .online = true},
            .resource_class = "gpu",
            .capability_tags = {"cuda"}},
    };

    ucp::borrow_options options;
    options.intent = ucp::borrow_intent::read;
    options.group_hint = "edge";
    options.region_hint = "us";
    options.required_tags = {"fast"};
    options.resource_class = "gpu";
    options.required_capabilities = {"cuda"};
    options.device_id = "gpu-0";
    options.numa_node = 1;
    options.workload_tag = "render";
    options.excluded_endpoint_ids = {"plain"};

    const auto selected = router.select(endpoints, ucp::routing_policy::latency_aware, options);

    UCP_EXPECT_EQ(selected.id, std::string("gpu"));
}

UCP_TEST(EndpointRouter_OverflowingWeightsFallbackWithoutModuloZero) {
    ucp::endpoint_router router;
    std::vector<ucp::endpoint_config> endpoints = {
        ucp::endpoint_config{.id = "a", .weight = std::numeric_limits<std::size_t>::max()},
        ucp::endpoint_config{.id = "b", .weight = std::numeric_limits<std::size_t>::max()},
    };

    const auto selected = router.select(endpoints, ucp::routing_policy::weighted, {});

    UCP_EXPECT_TRUE(selected.id == "a" || selected.id == "b");
}

UCP_TEST(EndpointRouting_RejectsEndpointWeightOverflowAtConfigurationTime) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "a", .weight = std::numeric_limits<std::size_t>::max()},
        ucp::endpoint_config{.id = "b", .weight = std::numeric_limits<std::size_t>::max()},
    };

    bool rejected = false;
    try {
        ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);
        (void)pool;
    } catch (const ucp::invalid_pool_options&) {
        rejected = true;
    }

    UCP_EXPECT_TRUE(rejected);
}

UCP_TEST(ConsistentHashRouting_SameShardKeyReusesSameEndpoint) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 4;
    options.routing = ucp::routing_policy::consistent_hash;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "shard-a", .group = "orders", .weight = 1},
        ucp::endpoint_config{.id = "shard-b", .group = "orders", .weight = 1},
        ucp::endpoint_config{.id = "shard-c", .group = "orders", .weight = 1},
    };

    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options first_options;
    first_options.group_hint = "orders";
    first_options.shard_key = "tenant-a:user-42";
    std::string first_endpoint;
    {
        auto first = pool.borrow(first_options);
        first_endpoint = first->endpoint_id;
    }

    ucp::borrow_options second_options;
    second_options.group_hint = "orders";
    second_options.shard_key = "tenant-a:user-42";
    auto second = pool.borrow(second_options);

    UCP_EXPECT_EQ(second->endpoint_id, first_endpoint);
}

UCP_TEST(TenantQuota_SameTenantIsBackpressuredWhileOtherTenantCanBorrow) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.max_active_per_tenant = 1;
    options.reaper_interval = std::chrono::milliseconds(0);

    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options tenant_a;
    tenant_a.tenant_id = "tenant-a";
    auto first = pool.borrow(tenant_a);

    auto same_tenant = pool.borrow_for(std::chrono::milliseconds(5), tenant_a);

    ucp::borrow_options tenant_b;
    tenant_b.tenant_id = "tenant-b";
    auto other_tenant = pool.borrow_for(std::chrono::milliseconds(50), tenant_b);

    UCP_EXPECT_FALSE(same_tenant.has_value());
    UCP_EXPECT_TRUE(other_tenant.has_value());
    UCP_EXPECT_EQ(pool.stats().active_connections, 2u);
}

UCP_TEST(TenantRouting_UsesEndpointAllowedForTenant) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.routing = ucp::routing_policy::weighted;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{
            .id = "tenant-a-db",
            .weight = 1,
            .tenant_ids = {"tenant-a"}},
        ucp::endpoint_config{
            .id = "tenant-b-db",
            .weight = 1,
            .tenant_ids = {"tenant-b"}},
    };

    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options tenant_b;
    tenant_b.tenant_id = "tenant-b";
    auto connection = pool.borrow(tenant_b);

    UCP_EXPECT_EQ(connection->endpoint_id, std::string("tenant-b-db"));
}


UCP_TEST(ConnectionTags_RequiredTagsSelectTaggedEndpoint) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.routing = ucp::routing_policy::weighted;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{
            .id = "plain",
            .weight = 1},
        ucp::endpoint_config{
            .id = "gpu",
            .weight = 1,
            .tags = {"gpu", "fast"}},
    };

    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options gpu_options;
    gpu_options.required_tags = {"gpu"};
    auto gpu = pool.borrow(gpu_options);

    UCP_EXPECT_EQ(gpu->endpoint_id, std::string("gpu"));
}

UCP_TEST(ConnectionTags_MissingRequiredTagsDoNotFallbackToPlainEndpoint) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.routing = ucp::routing_policy::weighted;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{
            .id = "plain",
            .weight = 1},
    };

    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options gpu_options;
    gpu_options.required_tags = {"gpu"};
    auto missing = pool.borrow_for(std::chrono::milliseconds(5), gpu_options);

    UCP_EXPECT_FALSE(missing.has_value());
    UCP_EXPECT_EQ(created.load(), 0);
}

UCP_TEST(ConnectionTags_AttachTagsDoNotSatisfyFutureRequiredTags) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.routing = ucp::routing_policy::weighted;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{
            .id = "plain",
            .weight = 1},
    };

    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options tagged_borrow;
    tagged_borrow.attach_tags = {"gpu"};
    {
        auto plain = pool.borrow(tagged_borrow);
        UCP_EXPECT_EQ(plain->endpoint_id, std::string("plain"));
    }

    ucp::borrow_options gpu_options;
    gpu_options.required_tags = {"gpu"};
    auto missing = pool.borrow_for(std::chrono::milliseconds(5), gpu_options);

    UCP_EXPECT_FALSE(missing.has_value());
    UCP_EXPECT_EQ(created.load(), 1);
}

UCP_TEST(SessionPinning_ReusesPinnedConnectionAndHidesItFromUnpinnedBorrowers) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options pinned_options;
    pinned_options.pin_token = "tx-1";

    int pinned_id = 0;
    {
        auto pinned = pool.borrow(pinned_options);
        pinned_id = pinned->id;
    }

    auto unpinned = pool.borrow();
    UCP_EXPECT_TRUE(unpinned->id != pinned_id);
    unpinned.reset();

    {
        auto pinned_again = pool.borrow(pinned_options);
        UCP_EXPECT_EQ(pinned_again->id, pinned_id);
        pinned_again.unpin();
    }

    auto after_unpin_first = pool.borrow();
    auto after_unpin_second = pool.borrow();
    const bool one_borrow_reused_unpinned_connection =
        after_unpin_first->id == pinned_id || after_unpin_second->id == pinned_id;
    UCP_EXPECT_TRUE(one_borrow_reused_unpinned_connection);
}

UCP_TEST(SessionGuard_ReleaseAfterBorrowedConnectionMoveUnpinsOriginalRecord) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    auto borrowed = pool.borrow();
    const auto pinned_id = borrowed->id;
    auto guard = borrowed.pin_session("session-1");
    auto moved = std::move(borrowed);
    moved.reset();
    guard.release();

    auto unpinned = pool.borrow_for(std::chrono::milliseconds(50));
    UCP_EXPECT_TRUE(unpinned.has_value());
    UCP_EXPECT_EQ(unpinned->get().id, pinned_id);
}

UCP_TEST(SessionGuard_StaleReleaseDoesNotUnpinNewBorrowGeneration) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    auto first = pool.borrow();
    auto stale_guard = first.pin_session("session-1");
    first.reset();

    ucp::borrow_options pinned_options;
    pinned_options.pin_token = "session-1";
    auto second = pool.borrow(pinned_options);
    stale_guard.release();
    second.reset();

    auto unpinned = pool.borrow_for(std::chrono::milliseconds(5));
    UCP_EXPECT_FALSE(unpinned.has_value());

    auto pinned_again = pool.borrow_for(std::chrono::milliseconds(50), pinned_options);
    UCP_EXPECT_TRUE(pinned_again.has_value());
}

UCP_TEST(DynamicEndpointUpdate_AddsEndpointAndRoutesNewBorrows) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "blue", .weight = 1},
    };
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::endpoint_update update;
    update.version = "rollout-2";
    update.endpoints = {
        ucp::endpoint_config{.id = "blue", .weight = 1},
        ucp::endpoint_config{.id = "green", .weight = 1},
    };
    pool.update_endpoints(update);

    ucp::borrow_options green_options;
    green_options.endpoint_hint = "green";
    auto green = pool.borrow(green_options);

    UCP_EXPECT_EQ(green->endpoint_id, std::string("green"));
    const auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.topology_version, std::string("rollout-2"));
    const bool has_green = std::any_of(stats.endpoints.begin(), stats.endpoints.end(), [](const auto& endpoint) {
        return endpoint.id == "green" && endpoint.available && !endpoint.draining;
    });
    UCP_EXPECT_TRUE(has_green);
}

UCP_TEST(DynamicEndpointProvider_AppliesSnapshotOnDemand) {
    std::atomic<int> created{0};
    vector_endpoint_provider provider;
    provider.update.version = "provider-v1";
    provider.update.endpoints = {
        ucp::endpoint_config{.id = "from-provider", .weight = 1},
    };

    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoint_provider_source = std::shared_ptr<ucp::endpoint_provider>(
        &provider,
        [](ucp::endpoint_provider*) {});
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options first_options;
    first_options.endpoint_hint = "from-provider";
    auto first = pool.borrow(first_options);
    UCP_EXPECT_EQ(first->endpoint_id, std::string("from-provider"));
    first.reset();

    provider.update.version = "provider-v2";
    provider.update.endpoints = {
        ucp::endpoint_config{.id = "replacement", .weight = 1},
    };
    pool.update_from_provider();

    ucp::borrow_options replacement_options;
    replacement_options.endpoint_hint = "replacement";
    auto replacement = pool.borrow(replacement_options);
    UCP_EXPECT_EQ(replacement->endpoint_id, std::string("replacement"));
    UCP_EXPECT_EQ(pool.stats().topology_version, std::string("provider-v2"));
}

UCP_TEST(DynamicEndpointUpdate_RemovesIdleEndpointAndPreventsNewBorrows) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto factory = make_routed_factory(created);
    factory.close = [&](routed_connection&) {
        ++closed;
    };

    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "old", .weight = 1},
        ucp::endpoint_config{.id = "new", .weight = 1},
    };
    ucp::connection_pool<routed_connection> pool(factory, options);

    ucp::borrow_options old_options;
    old_options.endpoint_hint = "old";
    {
        auto old = pool.borrow(old_options);
        UCP_EXPECT_EQ(old->endpoint_id, std::string("old"));
    }

    pool.update_endpoints(std::vector<ucp::endpoint_config>{
        ucp::endpoint_config{.id = "new", .weight = 1},
    });

    auto old_again = pool.borrow_for(std::chrono::milliseconds(5), old_options);
    UCP_EXPECT_FALSE(old_again.has_value());
    UCP_EXPECT_EQ(closed.load(), 1);

    const auto stats = pool.stats();
    const bool old_is_draining = std::any_of(stats.endpoints.begin(), stats.endpoints.end(), [](const auto& endpoint) {
        return endpoint.id == "old" && !endpoint.available && endpoint.draining;
    });
    UCP_EXPECT_TRUE(old_is_draining);
}

UCP_TEST(DynamicEndpointUpdate_RemoveThenReaddSameIdDoesNotReuseOldActiveRecord) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto factory = make_routed_factory(created);
    factory.close = [&](routed_connection&) {
        ++closed;
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "old", .weight = 1},
    };
    ucp::connection_pool<routed_connection> pool(factory, options);

    ucp::borrow_options old_options;
    old_options.endpoint_hint = "old";
    auto active = pool.borrow(old_options);
    const auto stale_id = active->id;

    pool.update_endpoints(std::vector<ucp::endpoint_config>{});
    pool.update_endpoints(std::vector<ucp::endpoint_config>{
        ucp::endpoint_config{.id = "old", .weight = 1},
    });

    active.reset();
    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_EQ(pool.stats().idle_connections, 0u);

    auto fresh = pool.borrow(old_options);
    UCP_EXPECT_EQ(fresh->endpoint_id, std::string("old"));
    UCP_EXPECT_TRUE(fresh->id != stale_id);
}

UCP_TEST(DynamicEndpointUpdate_MaxSizeShrinkRetiresExcessActiveOnReturn) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto factory = make_routed_factory(created);
    factory.close = [&](routed_connection&) {
        ++closed;
    };

    ucp::pool_options options;
    options.max_size = 3;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "shrink", .weight = 1, .max_size = 3},
    };
    ucp::connection_pool<routed_connection> pool(factory, options);

    ucp::borrow_options shrink_options;
    shrink_options.endpoint_hint = "shrink";
    auto first = pool.borrow(shrink_options);
    auto second = pool.borrow(shrink_options);
    auto third = pool.borrow(shrink_options);

    pool.update_endpoints(std::vector<ucp::endpoint_config>{
        ucp::endpoint_config{.id = "shrink", .weight = 1, .max_size = 1},
    });

    first.reset();
    second.reset();
    third.reset();

    const auto stats = pool.stats();
    UCP_EXPECT_EQ(closed.load(), 2);
    UCP_EXPECT_EQ(stats.total_connections, 1u);
    UCP_EXPECT_EQ(stats.idle_connections, 1u);
}

UCP_TEST(DynamicEndpointUpdate_RetiresIdleConnectionWhenTagsAreRevoked) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto factory = make_routed_factory(created);
    factory.close = [&](routed_connection&) {
        ++closed;
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "accelerated", .weight = 1, .tags = {"gpu"}},
    };
    ucp::connection_pool<routed_connection> pool(factory, options);

    ucp::borrow_options gpu_options;
    gpu_options.required_tags = {"gpu"};
    {
        auto gpu = pool.borrow(gpu_options);
        UCP_EXPECT_EQ(gpu->endpoint_id, std::string("accelerated"));
    }
    UCP_EXPECT_EQ(pool.stats().idle_connections, 1u);

    pool.update_endpoints(std::vector<ucp::endpoint_config>{
        ucp::endpoint_config{.id = "accelerated", .weight = 1},
    });

    auto stale = pool.borrow_for(std::chrono::milliseconds(5), gpu_options);
    UCP_EXPECT_FALSE(stale.has_value());
    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_EQ(pool.stats().idle_connections, 0u);
}

UCP_TEST(DynamicEndpointUpdate_DrainsActiveConnectionWhenTenantScopeChanges) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto factory = make_routed_factory(created);
    factory.close = [&](routed_connection&) {
        ++closed;
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "tenant-db", .weight = 1, .tenant_ids = {"tenant-a"}},
    };
    ucp::connection_pool<routed_connection> pool(factory, options);

    ucp::borrow_options tenant_a;
    tenant_a.tenant_id = "tenant-a";
    auto active = pool.borrow(tenant_a);

    pool.update_endpoints(std::vector<ucp::endpoint_config>{
        ucp::endpoint_config{.id = "tenant-db", .weight = 1, .tenant_ids = {"tenant-b"}},
    });

    active.reset();
    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_EQ(pool.stats().idle_connections, 0u);
}

UCP_TEST(DynamicEndpointDrain_ActiveConnectionClosesOnReturnAndDoesNotReenterIdle) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto factory = make_routed_factory(created);
    factory.close = [&](routed_connection&) {
        ++closed;
    };

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "drain-me", .weight = 1},
    };
    ucp::connection_pool<routed_connection> pool(factory, options);

    ucp::borrow_options drain_options;
    drain_options.endpoint_hint = "drain-me";
    auto active = pool.borrow(drain_options);
    UCP_EXPECT_EQ(active->endpoint_id, std::string("drain-me"));

    pool.drain_endpoint("drain-me");
    auto blocked = pool.borrow_for(std::chrono::milliseconds(5), drain_options);
    UCP_EXPECT_FALSE(blocked.has_value());

    active.reset();
    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_EQ(pool.stats().total_connections, 0u);
    UCP_EXPECT_TRUE(pool.drain_endpoint_for("drain-me", std::chrono::milliseconds(5)));
}

UCP_TEST(LatencyAwareRouting_ChoosesLowerScoredEndpointForNewConnection) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.routing = ucp::routing_policy::latency_aware;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "slow", .weight = 1},
        ucp::endpoint_config{.id = "fast", .weight = 1},
    };
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    pool.record_endpoint_latency("slow", std::chrono::milliseconds(200));
    pool.record_endpoint_latency("fast", std::chrono::milliseconds(5));
    auto connection = pool.borrow();

    UCP_EXPECT_EQ(connection->endpoint_id, std::string("fast"));
    const auto prometheus = pool.to_prometheus("latency");
    UCP_EXPECT_TRUE(prometheus.find("ucp_endpoint_latency_score") != std::string::npos);
}

UCP_TEST(LatencyAwareRouting_ChoosesLowerScoredIdleConnection) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.routing = ucp::routing_policy::latency_aware;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "slow", .weight = 1},
        ucp::endpoint_config{.id = "fast", .weight = 1},
    };
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options slow_options;
    slow_options.endpoint_hint = "slow";
    {
        auto slow = pool.borrow(slow_options);
        UCP_EXPECT_EQ(slow->endpoint_id, std::string("slow"));
    }
    ucp::borrow_options fast_options;
    fast_options.endpoint_hint = "fast";
    {
        auto fast = pool.borrow(fast_options);
        UCP_EXPECT_EQ(fast->endpoint_id, std::string("fast"));
    }

    pool.record_endpoint_latency("slow", std::chrono::milliseconds(200));
    pool.record_endpoint_latency("fast", std::chrono::milliseconds(5));
    auto connection = pool.borrow();

    UCP_EXPECT_EQ(connection->endpoint_id, std::string("fast"));
}

UCP_TEST(LatencyAwareRouting_FallbacksWithinGroupWhenPreferredRegionIsOpenCircuit) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.routing = ucp::routing_policy::latency_aware;
    options.latency_routing.fallback = ucp::fallback_mode::same_group;
    options.circuit_breaker_failure_threshold = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{
            .id = "reader-us",
            .group = "replica",
            .region = "us",
            .role = ucp::endpoint_role::read,
            .weight = 1},
        ucp::endpoint_config{
            .id = "reader-eu",
            .group = "replica",
            .region = "eu",
            .role = ucp::endpoint_role::read,
            .weight = 1},
    };
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    pool.record_endpoint_latency("reader-us", std::chrono::milliseconds(1), false);
    ucp::borrow_options read_us;
    read_us.intent = ucp::borrow_intent::read;
    read_us.group_hint = "replica";
    read_us.region_hint = "us";
    auto connection = pool.borrow(read_us);

    UCP_EXPECT_EQ(connection->endpoint_id, std::string("reader-eu"));
}

UCP_TEST(LatencyAwareRouting_DoesNotFallbackReadTrafficToWriter) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.routing = ucp::routing_policy::latency_aware;
    options.latency_routing.fallback = ucp::fallback_mode::any_healthy;
    options.circuit_breaker_failure_threshold = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{
            .id = "reader-us",
            .group = "replica",
            .region = "us",
            .role = ucp::endpoint_role::read,
            .weight = 1},
        ucp::endpoint_config{
            .id = "writer-eu",
            .group = "primary",
            .region = "eu",
            .role = ucp::endpoint_role::write,
            .weight = 1},
    };
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    pool.record_endpoint_latency("reader-us", std::chrono::milliseconds(1), false);
    ucp::borrow_options read_us;
    read_us.intent = ucp::borrow_intent::read;
    read_us.region_hint = "us";
    auto connection = pool.borrow_for(std::chrono::milliseconds(5), read_us);

    UCP_EXPECT_FALSE(connection.has_value());
    UCP_EXPECT_EQ(created.load(), 0);
}

UCP_TEST(TenantQoS_RejectsTenantAtQuotaAndExposesStats) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.tenant_quotas = {
        ucp::tenant_quota{
            .tenant_id = "tenant-a",
            .max_active = 1,
            .overflow = ucp::quota_overflow_policy::reject},
    };
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options tenant_a;
    tenant_a.tenant_id = "tenant-a";
    auto first = pool.borrow(tenant_a);
    auto rejected = pool.borrow_for(std::chrono::milliseconds(5), tenant_a);

    ucp::borrow_options tenant_b;
    tenant_b.tenant_id = "tenant-b";
    auto other_tenant = pool.borrow_for(std::chrono::milliseconds(50), tenant_b);

    UCP_EXPECT_FALSE(rejected.has_value());
    UCP_EXPECT_TRUE(other_tenant.has_value());
    const auto stats = pool.stats();
    const auto tenant = std::find_if(stats.tenants.begin(), stats.tenants.end(), [](const auto& item) {
        return item.tenant_id == "tenant-a";
    });
    UCP_EXPECT_TRUE(tenant != stats.tenants.end());
    UCP_EXPECT_EQ(tenant->active_connections, 1u);
    UCP_EXPECT_EQ(tenant->rejected_total, 1u);
    UCP_EXPECT_EQ(stats.borrow_timeout_total, 0u);
    UCP_EXPECT_EQ(stats.tenant_quota_reject_total, 1u);
    const auto prometheus = pool.to_prometheus("tenant");
    UCP_EXPECT_TRUE(prometheus.find("ucp_tenant_rejected_total") != std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("ucp_tenant_quota_reject_total") != std::string::npos);
}

UCP_TEST(TenantQoS_UsesTenantPolicyProviderForDynamicTenant) {
    std::atomic<int> created{0};
    fixed_tenant_provider provider;
    provider.quota = ucp::tenant_quota{
        .tenant_id = "tenant-from-provider",
        .max_active = 1,
        .overflow = ucp::quota_overflow_policy::reject};

    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.tenant_policy_source = std::shared_ptr<ucp::tenant_policy_provider>(
        &provider,
        [](ucp::tenant_policy_provider*) {});
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options tenant_options;
    tenant_options.tenant_id = "tenant-from-provider";
    auto first = pool.borrow(tenant_options);
    auto rejected = pool.borrow_for(std::chrono::milliseconds(5), tenant_options);

    UCP_EXPECT_FALSE(rejected.has_value());
    const auto stats = pool.stats();
    const auto tenant = std::find_if(stats.tenants.begin(), stats.tenants.end(), [](const auto& item) {
        return item.tenant_id == "tenant-from-provider";
    });
    UCP_EXPECT_TRUE(tenant != stats.tenants.end());
    UCP_EXPECT_EQ(tenant->rejected_total, 1u);
    UCP_EXPECT_EQ(stats.borrow_timeout_total, 0u);
    UCP_EXPECT_EQ(stats.tenant_quota_reject_total, 1u);
}

UCP_TEST(TenantQoS_PolicyProviderFailureFailsClosedWithoutCreating) {
    std::atomic<int> created{0};
    auto provider = std::make_shared<throwing_tenant_provider>();

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.tenant_policy_source = provider;
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options tenant_options;
    tenant_options.tenant_id = "tenant-provider-down";
    auto rejected = pool.borrow_for(std::chrono::milliseconds(5), tenant_options);

    UCP_EXPECT_FALSE(rejected.has_value());
    UCP_EXPECT_EQ(created.load(), 0);
    const auto stats = pool.stats();
    const auto tenant = std::find_if(stats.tenants.begin(), stats.tenants.end(), [](const auto& item) {
        return item.tenant_id == "tenant-provider-down";
    });
    UCP_EXPECT_TRUE(tenant != stats.tenants.end());
    UCP_EXPECT_EQ(tenant->rejected_total, 1u);
    UCP_EXPECT_TRUE(tenant->circuit_open);
}

UCP_TEST(TenantQoS_BorrowFromSharedAllowsBurstCapacity) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.tenant_quotas = {
        ucp::tenant_quota{
            .tenant_id = "tenant-a",
            .max_active = 1,
            .burst_active = 1,
            .overflow = ucp::quota_overflow_policy::borrow_from_shared},
    };
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    ucp::borrow_options tenant_a;
    tenant_a.tenant_id = "tenant-a";
    auto first = pool.borrow(tenant_a);
    auto burst = pool.borrow_for(std::chrono::milliseconds(50), tenant_a);
    auto over_burst = pool.borrow_for(std::chrono::milliseconds(5), tenant_a);

    UCP_EXPECT_TRUE(burst.has_value());
    UCP_EXPECT_FALSE(over_burst.has_value());
    UCP_EXPECT_EQ(pool.stats().active_connections, 2u);
}

UCP_TEST(TenantQoS_TenantCircuitRejectsUntilSuccessResetsIt) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.tenant_quotas = {
        ucp::tenant_quota{
            .tenant_id = "tenant-a",
            .max_active = 1,
            .overflow = ucp::quota_overflow_policy::queue,
            .circuit_breaker_failure_threshold = 1,
            .circuit_breaker_open_interval = std::chrono::milliseconds(500)},
    };
    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);

    pool.record_tenant_result("tenant-a", false);
    ucp::borrow_options tenant_a;
    tenant_a.tenant_id = "tenant-a";
    auto blocked = pool.borrow_for(std::chrono::milliseconds(5), tenant_a);
    UCP_EXPECT_FALSE(blocked.has_value());

    auto stats = pool.stats();
    auto tenant = std::find_if(stats.tenants.begin(), stats.tenants.end(), [](const auto& item) {
        return item.tenant_id == "tenant-a";
    });
    UCP_EXPECT_TRUE(tenant != stats.tenants.end());
    UCP_EXPECT_TRUE(tenant->circuit_open);

    pool.record_tenant_result("tenant-a", true);
    auto recovered = pool.borrow_for(std::chrono::milliseconds(50), tenant_a);
    UCP_EXPECT_TRUE(recovered.has_value());
}

UCP_TEST(TenantQoS_PriorityClassBoostsWaiterOrder) {
    std::atomic<int> created{0};
    std::mutex mutex;
    std::condition_variable queued_cv;
    int queued = 0;
    std::vector<std::string> order;

    ucp::pool_options options;
    options.max_size = 1;
    options.initial_size = 1;
    options.wait = ucp::wait_policy::priority;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.tenant_quotas = {
        ucp::tenant_quota{.tenant_id = "bronze", .priority = ucp::priority_class::low},
        ucp::tenant_quota{.tenant_id = "platinum", .priority = ucp::priority_class::critical},
    };
    options.hooks.on_borrow_queued = [&](const ucp::borrow_event&) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            ++queued;
        }
        queued_cv.notify_all();
    };

    ucp::connection_pool<routed_connection> pool(make_routed_factory(created), options);
    auto held = pool.borrow();

    auto low = std::async(std::launch::async, [&] {
        ucp::borrow_options options;
        options.tenant_id = "bronze";
        auto connection = pool.borrow_for(std::chrono::milliseconds(1000), options);
        if (connection) {
            std::lock_guard<std::mutex> lock(mutex);
            order.push_back("bronze");
        }
    });

    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 1; });
    }

    auto high = std::async(std::launch::async, [&] {
        ucp::borrow_options options;
        options.tenant_id = "platinum";
        auto connection = pool.borrow_for(std::chrono::milliseconds(1000), options);
        if (connection) {
            std::lock_guard<std::mutex> lock(mutex);
            order.push_back("platinum");
        }
    });

    {
        std::unique_lock<std::mutex> lock(mutex);
        queued_cv.wait_for(lock, std::chrono::seconds(1), [&] { return queued >= 2; });
    }

    held.reset();
    high.get();
    low.get();

    UCP_EXPECT_EQ(order.size(), 2u);
    UCP_EXPECT_EQ(order[0], std::string("platinum"));
    UCP_EXPECT_EQ(order[1], std::string("bronze"));
}
