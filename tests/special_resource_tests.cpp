#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <chrono>
#include <string>
#include <thread>
#include <vector>

namespace {

struct special_connection {
    int id = 0;
    std::string endpoint_id;
    std::string device_id;
    int numa_node = -1;
};

ucp::endpoint_config device_endpoint(std::string id,
                                     std::string device_id,
                                     int numa_node,
                                     std::vector<std::string> workload_tags,
                                     bool online = true) {
    ucp::endpoint_config endpoint;
    endpoint.id = std::move(id);
    endpoint.weight = 1;
    endpoint.device.device_id = std::move(device_id);
    endpoint.device.numa_node = numa_node;
    endpoint.device.workload_tags = std::move(workload_tags);
    endpoint.device.online = online;
    return endpoint;
}

ucp::connection_factory<special_connection> make_special_factory(
    std::atomic<int>& created,
    std::atomic<int>* closed = nullptr) {
    ucp::connection_factory<special_connection> factory;
    factory.create_for_endpoint = [&](const ucp::endpoint_config& endpoint) {
        return special_connection{
            ++created,
            endpoint.id,
            endpoint.device.device_id,
            endpoint.device.numa_node};
    };
    if (closed) {
        factory.close = [closed](special_connection&) {
            ++(*closed);
        };
    }
    return factory;
}

} // namespace

UCP_TEST(SpecialResources_DeviceAffinityRoutesByDeviceNumaAndWorkloadTag) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.routing = ucp::routing_policy::weighted;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {
        device_endpoint("gpu-0", "cuda:0", 0, {"infer"}),
        device_endpoint("gpu-1", "cuda:1", 1, {"encode"}),
    };
    ucp::connection_pool<special_connection> pool(make_special_factory(created), options);

    ucp::borrow_options gpu_one_options;
    gpu_one_options.device_id = "cuda:1";
    auto gpu_one = pool.borrow(gpu_one_options);
    UCP_EXPECT_EQ(gpu_one->endpoint_id, std::string("gpu-1"));
    UCP_EXPECT_EQ(gpu_one->device_id, std::string("cuda:1"));
    gpu_one.reset();

    ucp::borrow_options infer_options;
    infer_options.numa_node = 0;
    infer_options.workload_tag = "infer";
    auto infer = pool.borrow(infer_options);
    UCP_EXPECT_EQ(infer->endpoint_id, std::string("gpu-0"));
    UCP_EXPECT_EQ(infer->numa_node, 0);

    const auto json = pool.dump_json();
    const auto diagnostics = pool.dump_diagnostics_json();
    const auto prometheus = pool.to_prometheus("special");
    UCP_EXPECT_TRUE(json.find("\"device_id\":\"cuda:0\"") != std::string::npos);
    UCP_EXPECT_TRUE(diagnostics.find("\"device_id\":\"cuda:1\"") != std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("ucp_endpoint_device_online") != std::string::npos);
}

UCP_TEST(SpecialResources_ExclusiveEndpointDoesNotCreateConcurrentHandle) {
    std::atomic<int> created{0};
    ucp::pool_options options;
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    auto endpoint = device_endpoint("license-a", "license:0", -1, {"sdk"});
    endpoint.exclusivity = ucp::exclusive_resource_policy::exclusive;
    options.endpoints = {endpoint};
    ucp::connection_pool<special_connection> pool(make_special_factory(created), options);

    auto first = pool.borrow();
    auto second = pool.try_borrow();

    UCP_EXPECT_FALSE(second.has_value());
    UCP_EXPECT_EQ(pool.stats().active_connections, 1u);
    UCP_EXPECT_EQ(created.load(), 1);

    const auto first_id = first->id;
    first.reset();
    auto reused = pool.borrow();
    UCP_EXPECT_EQ(reused->id, first_id);
    UCP_EXPECT_EQ(created.load(), 1);
}

UCP_TEST(SpecialResources_OfflineDeviceDrainsIdleAndActiveResources) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {device_endpoint("gpu-0", "cuda:0", 0, {"infer"})};
    ucp::connection_pool<special_connection> pool(
        make_special_factory(created, &closed),
        options);

    {
        auto idle_candidate = pool.borrow();
        UCP_EXPECT_EQ(idle_candidate->endpoint_id, std::string("gpu-0"));
    }
    UCP_EXPECT_EQ(pool.stats().idle_connections, 1u);

    pool.update_endpoints(std::vector<ucp::endpoint_config>{
        device_endpoint("gpu-0", "cuda:0", 0, {"infer"}, false),
    });

    ucp::borrow_options gpu_options;
    gpu_options.device_id = "cuda:0";
    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_EQ(pool.stats().idle_connections, 0u);
    UCP_EXPECT_FALSE(pool.borrow_for(std::chrono::milliseconds(5), gpu_options).has_value());
    UCP_EXPECT_TRUE(pool.dump_json().find("\"device_online\":false") != std::string::npos);

    pool.update_endpoints(std::vector<ucp::endpoint_config>{
        device_endpoint("gpu-0", "cuda:0", 0, {"infer"}, true),
    });
    auto active = pool.borrow(gpu_options);

    pool.update_endpoints(std::vector<ucp::endpoint_config>{
        device_endpoint("gpu-0", "cuda:0", 0, {"infer"}, false),
    });
    UCP_EXPECT_FALSE(pool.try_borrow(gpu_options).has_value());
    active.reset();

    UCP_EXPECT_EQ(closed.load(), 2);
    UCP_EXPECT_EQ(pool.stats().total_connections, 0u);
}

UCP_TEST(SpecialResources_AffinityExecutorClosesThreadAffineResource) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    std::thread::id executor_thread_id;
    std::thread::id close_thread_id;

    auto endpoint = device_endpoint("thread-affine", "device:thread", -1, {"affine"});
    endpoint.close = ucp::close_order::affinity_executor;

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {endpoint};
    options.resources.close_executor = [&](std::function<void()> task) {
        std::thread worker([&] {
            executor_thread_id = std::this_thread::get_id();
            task();
        });
        worker.join();
    };

    auto factory = make_special_factory(created);
    factory.close = [&](special_connection&) {
        close_thread_id = std::this_thread::get_id();
        ++closed;
    };

    ucp::connection_pool<special_connection> pool(factory, options);

    {
        auto connection = pool.borrow();
        connection.invalidate();
    }

    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_EQ(close_thread_id, executor_thread_id);
}

UCP_TEST(SpecialResources_AffinityExecutorCloseTimeoutIsObservable) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};

    auto endpoint = device_endpoint("thread-affine", "device:thread", -1, {"affine"});
    endpoint.close = ucp::close_order::affinity_executor;

    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {endpoint};
    options.resources.close_timeout = std::chrono::milliseconds(1);
    options.resources.timeout_policy = ucp::close_timeout_policy::detach_after_timeout;
    options.resources.close_executor = [](std::function<void()> task) {
        (void)task;
    };

    auto factory = make_special_factory(created);
    factory.close = [&](special_connection&) {
        ++closed;
    };

    ucp::connection_pool<special_connection> pool(factory, options);

    {
        auto connection = pool.borrow();
        connection.invalidate();
    }

    const auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.close_timeout_total, 1u);
    UCP_EXPECT_EQ(closed.load(), 0);
    UCP_EXPECT_TRUE(pool.dump_json().find("\"close_timeout_total\":1") != std::string::npos);
    UCP_EXPECT_TRUE(pool.to_prometheus("special").find("ucp_close_timeout_total") != std::string::npos);
}
