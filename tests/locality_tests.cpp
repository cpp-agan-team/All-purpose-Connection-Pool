#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <chrono>
#include <functional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace {

struct locality_connection {
    int id = 0;
    std::string endpoint_id;
};

ucp::connection_factory<locality_connection> make_locality_factory(
    std::atomic<int>& created) {
    ucp::connection_factory<locality_connection> factory;
    factory.create_for_endpoint = [&](const ucp::endpoint_config& endpoint) {
        return locality_connection{++created, endpoint.id};
    };
    return factory;
}

ucp::pool_options make_locality_options(std::size_t max_size) {
    ucp::pool_options options;
    options.max_size = max_size;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.locality.policy = ucp::locality_policy::prefer_warm;
    options.locality.prefer_warm_connection = true;
    options.endpoints = {
        ucp::endpoint_config{.id = "local-a", .weight = 1},
        ucp::endpoint_config{.id = "local-b", .weight = 1},
    };
    return options;
}

ucp::borrow_options affinity(std::string key) {
    ucp::borrow_options options;
    options.affinity_key = std::move(key);
    return options;
}

const ucp::endpoint_stats* find_endpoint(const ucp::pool_stats& stats,
                                         const std::string& id) {
    for (const auto& endpoint : stats.endpoints) {
        if (endpoint.id == id) {
            return &endpoint;
        }
    }
    return nullptr;
}

} // namespace

UCP_TEST(LocalityAffinity_SameAffinityKeyPrefersWarmIdleConnection) {
    std::atomic<int> created{0};
    auto options = make_locality_options(2);
    ucp::connection_pool<locality_connection> pool(
        make_locality_factory(created),
        options);

    const auto key_a = affinity("tenant-a:shard-1");
    const auto key_b = affinity("tenant-b:shard-9");

    int id_a = 0;
    int id_b = 0;
    {
        auto first_a = pool.borrow(key_a);
        auto first_b = pool.borrow(key_b);
        id_a = first_a->id;
        id_b = first_b->id;
        UCP_EXPECT_TRUE(id_a != id_b);
    }

    {
        auto warm_a = pool.borrow(key_a);
        UCP_EXPECT_EQ(warm_a->id, id_a);
    }

    {
        auto warm_b = pool.borrow(key_b);
        UCP_EXPECT_EQ(warm_b->id, id_b);
    }

    const auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.warm_reuse_total, 2u);
    UCP_EXPECT_EQ(stats.affinity_migration_total, 0u);
    UCP_EXPECT_EQ(stats.locality_rejected_total, 0u);
    UCP_EXPECT_EQ(stats.endpoints.size(), 2u);

    std::uint64_t warm_connections = 0;
    double warm_score = 0.0;
    for (const auto& endpoint : stats.endpoints) {
        warm_connections += endpoint.warm_connections;
        warm_score += endpoint.warm_score;
    }
    UCP_EXPECT_EQ(warm_connections, 2u);
    UCP_EXPECT_TRUE(warm_score >= 4.0);
}

UCP_TEST(LocalityAffinity_StrictAffinityRejectsCrossKeyReuseWhenCapacityFull) {
    std::atomic<int> created{0};
    auto options = make_locality_options(1);
    options.locality.policy = ucp::locality_policy::strict_affinity;
    options.locality.migration = ucp::migration_policy::reject_cross_locality;
    ucp::connection_pool<locality_connection> pool(
        make_locality_factory(created),
        options);

    {
        auto first = pool.borrow(affinity("tenant-a"));
        UCP_EXPECT_EQ(first->id, 1);
    }

    auto blocked = pool.borrow_for(
        std::chrono::milliseconds(5),
        affinity("tenant-b"));

    UCP_EXPECT_FALSE(blocked.has_value());
    UCP_EXPECT_EQ(created.load(), 1);
    UCP_EXPECT_TRUE(pool.stats().locality_rejected_total > 0);
}

UCP_TEST(LocalityMigration_AllowPolicyRekeysConnectionAndThenWarmsNewKey) {
    std::atomic<int> created{0};
    auto options = make_locality_options(1);
    options.locality.policy = ucp::locality_policy::prefer_warm;
    options.locality.migration = ucp::migration_policy::allow;
    ucp::connection_pool<locality_connection> pool(
        make_locality_factory(created),
        options);

    {
        auto first = pool.borrow(affinity("tenant-a"));
        UCP_EXPECT_EQ(first->id, 1);
    }

    {
        auto migrated = pool.borrow(affinity("tenant-b"));
        UCP_EXPECT_EQ(migrated->id, 1);
        UCP_EXPECT_EQ(pool.stats().affinity_migration_total, 1u);
    }

    {
        auto warm_b = pool.borrow(affinity("tenant-b"));
        UCP_EXPECT_EQ(warm_b->id, 1);
    }

    const auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.affinity_migration_total, 1u);
    UCP_EXPECT_EQ(stats.warm_reuse_total, 1u);

    const auto json = pool.dump_json();
    UCP_EXPECT_TRUE(json.find("\"warm_reuse_total\":1") != std::string::npos);
    UCP_EXPECT_TRUE(json.find("\"affinity_migration_total\":1") != std::string::npos);

    const auto prometheus = pool.to_prometheus("locality");
    UCP_EXPECT_TRUE(prometheus.find("ucp_locality_warm_reuse_total") != std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("ucp_locality_affinity_migration_total") != std::string::npos);

    const auto diagnostics = pool.dump_diagnostics_json();
    UCP_EXPECT_TRUE(diagnostics.find("\"policy\":\"prefer_warm\"") != std::string::npos);
    UCP_EXPECT_TRUE(diagnostics.find("\"migration\":\"allow\"") != std::string::npos);
    UCP_EXPECT_TRUE(diagnostics.find("\"warm_score\"") != std::string::npos);
}

UCP_TEST(LocalityWarmScore_ExpiredMetadataDoesNotOutrankFreshWarmConnection) {
    std::atomic<int> created{0};
    auto options = make_locality_options(2);
    options.locality.warm_score_ttl = std::chrono::milliseconds(250);
    ucp::connection_pool<locality_connection> pool(
        make_locality_factory(created),
        options);

    const auto key = affinity("tenant-a:hot-shard");
    int expired_id = 0;
    int fresh_id = 0;

    {
        auto first = pool.borrow(key);
        expired_id = first->id;
    }

    auto expired_hot = pool.borrow(key);
    UCP_EXPECT_EQ(expired_hot->id, expired_id);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));

    auto fresh = pool.borrow(key);
    fresh_id = fresh->id;
    UCP_EXPECT_TRUE(fresh_id != expired_id);

    expired_hot.reset();
    fresh.reset();

    const auto stats = pool.stats();
    std::uint64_t warm_connections = 0;
    double warm_score = 0.0;
    for (const auto& endpoint : stats.endpoints) {
        warm_connections += endpoint.warm_connections;
        warm_score += endpoint.warm_score;
    }
    UCP_EXPECT_EQ(warm_connections, 1u);
    UCP_EXPECT_TRUE(warm_score >= 1.0);
    UCP_EXPECT_TRUE(warm_score < 2.0);

    auto selected = pool.borrow(key);
    UCP_EXPECT_EQ(selected->id, fresh_id);

    const auto diagnostics = pool.dump_diagnostics_json();
    UCP_EXPECT_TRUE(diagnostics.find("\"warm_score_ttl_ms\":250") != std::string::npos);
}

UCP_TEST(LocalityWarmScore_ExpiredStrictAffinityCanBeRekeyed) {
    std::atomic<int> created{0};
    auto options = make_locality_options(1);
    options.locality.policy = ucp::locality_policy::strict_affinity;
    options.locality.migration = ucp::migration_policy::reject_cross_locality;
    options.locality.warm_score_ttl = std::chrono::milliseconds(100);
    ucp::connection_pool<locality_connection> pool(
        make_locality_factory(created),
        options);

    {
        auto first = pool.borrow(affinity("tenant-a"));
        UCP_EXPECT_EQ(first->id, 1);
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    auto rekeyed = pool.borrow_for(
        std::chrono::milliseconds(50),
        affinity("tenant-b"));

    UCP_EXPECT_TRUE(rekeyed.has_value());
    UCP_EXPECT_EQ((*rekeyed)->id, 1);

    const auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.locality_rejected_total, 0u);
    UCP_EXPECT_EQ(stats.affinity_migration_total, 0u);
}

UCP_TEST(LocalityRouting_ConsistentHashUsesAffinityKeyWhenNoShardOrTenant) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.routing = ucp::routing_policy::consistent_hash;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        ucp::endpoint_config{.id = "hash-a", .weight = 1},
        ucp::endpoint_config{.id = "hash-b", .weight = 1},
        ucp::endpoint_config{.id = "hash-c", .weight = 1},
    };

    std::string selected_key;
    std::size_t expected_index = 0;
    for (int i = 0; i < 128; ++i) {
        const auto key = "affinity-" + std::to_string(i);
        expected_index = std::hash<std::string>{}(key) % options.endpoints.size();
        if (expected_index != 0) {
            selected_key = key;
            break;
        }
    }
    UCP_EXPECT_FALSE(selected_key.empty());

    ucp::connection_pool<locality_connection> pool(
        make_locality_factory(created),
        options);

    auto request = affinity(selected_key);
    auto connection = pool.borrow(request);

    UCP_EXPECT_EQ(connection->endpoint_id, options.endpoints[expected_index].id);
    UCP_EXPECT_TRUE(find_endpoint(pool.stats(), options.endpoints[expected_index].id) != nullptr);
}
