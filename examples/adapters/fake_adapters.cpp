#include "universal_connection_pool/adapters/fake.hpp"
#include "universal_connection_pool/connection_pool.hpp"

#include <chrono>
#include <iostream>
#include <string>

namespace {

template <class Traits>
void run_adapter_example(const std::string& endpoint_id) {
    auto options = ucp::apply_adapter_contract<Traits>(ucp::pool_options{});
    options.max_size = 2;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {ucp::endpoint_config{.id = endpoint_id}};

    auto factory = ucp::make_adapter_factory<ucp::adapters::fake::client, Traits>();
    auto checker = ucp::make_adapter_health_checker<ucp::adapters::fake::client, Traits>();
    ucp::connection_pool<ucp::adapters::fake::client> pool(factory, checker, options);
    auto client = pool.borrow();
    std::cout << client->kind << " via " << client->endpoint << "\n";
}

} // namespace

int main() {
    const auto registry = ucp::adapters::fake::registry();
    for (const auto& adapter : registry.entries()) {
        std::cout << adapter.name << " [" << ucp::to_string(adapter.maturity)
                  << "] kind=" << ucp::to_string(adapter.kind) << "\n";
    }

    run_adapter_example<ucp::adapters::fake::database_traits>("db-primary");
    run_adapter_example<ucp::adapters::fake::http_keepalive_traits>("api.example.test:443");
    run_adapter_example<ucp::adapters::fake::device_traits>("gpu-0");
}
