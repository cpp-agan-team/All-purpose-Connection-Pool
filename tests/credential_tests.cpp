#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <chrono>
#include <memory>
#include <string>

namespace {

struct credential_connection {
    int id = 0;
    std::string endpoint_id;
    std::string generation;
    std::string secret;
    bool open = true;
};

class mutable_credential_provider : public ucp::credential_provider {
public:
    explicit mutable_credential_provider(ucp::credential_snapshot snapshot)
        : snapshot_(std::move(snapshot)) {}

    ucp::credential_snapshot current() override {
        return snapshot_;
    }

    void set(ucp::credential_snapshot snapshot) {
        snapshot_ = std::move(snapshot);
    }

private:
    ucp::credential_snapshot snapshot_;
};

ucp::credential_snapshot snapshot(std::string generation, std::string secret) {
    return ucp::credential_snapshot{
        .generation = std::move(generation),
        .expires_at = std::chrono::system_clock::now() + std::chrono::hours(1),
        .secret = std::move(secret)};
}

ucp::connection_factory<credential_connection> make_credential_factory(
    std::atomic<int>& created,
    std::atomic<int>& closed) {
    ucp::connection_factory<credential_connection> factory;
    factory.create_for_endpoint_with_security =
        [&](const ucp::endpoint_config& endpoint, const ucp::security_context& security) {
            return credential_connection{
                ++created,
                endpoint.id,
                security.credential_generation,
                security.secret,
                true};
        };
    factory.close = [&](credential_connection& connection) {
        connection.open = false;
        ++closed;
    };
    return factory;
}

ucp::pool_options credential_options(
    std::shared_ptr<mutable_credential_provider> provider,
    std::size_t max_size = 2) {
    ucp::pool_options options;
    options.max_size = max_size;
    options.reaper_interval = std::chrono::milliseconds(0);
    options.endpoints = {ucp::endpoint_config{.id = "secure-endpoint"}};
    options.credential_provider_source = std::move(provider);
    return options;
}

} // namespace

UCP_TEST(CredentialRotation_NewBorrowsUseLatestGenerationAndOldIdleCloses) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto provider = std::make_shared<mutable_credential_provider>(
        snapshot("gen-1", "secret-1"));
    ucp::connection_pool<credential_connection> pool(
        make_credential_factory(created, closed),
        credential_options(provider));

    {
        auto connection = pool.borrow();
        UCP_EXPECT_EQ(connection->generation, std::string("gen-1"));
        UCP_EXPECT_EQ(connection->secret, std::string("secret-1"));
    }
    UCP_EXPECT_EQ(pool.stats().idle_connections, 1u);

    provider->set(snapshot("gen-2", "secret-2"));
    pool.rotate_credentials();

    auto after_rotation = pool.stats();
    UCP_EXPECT_EQ(after_rotation.credential_rotation_total, 1u);
    UCP_EXPECT_EQ(after_rotation.credential_drained_total, 1u);
    UCP_EXPECT_EQ(after_rotation.idle_connections, 0u);
    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_EQ(after_rotation.current_credential_generation, std::string("gen-2"));

    auto connection = pool.borrow();
    UCP_EXPECT_EQ(connection->generation, std::string("gen-2"));
    UCP_EXPECT_EQ(connection->secret, std::string("secret-2"));
}

UCP_TEST(CredentialRotation_ActiveOldGenerationDrainsAndDoesNotReturnIdle) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto provider = std::make_shared<mutable_credential_provider>(
        snapshot("gen-1", "secret-1"));
    auto options = credential_options(provider, 2);
    options.credentials.force_retire_after = std::chrono::minutes(5);
    ucp::connection_pool<credential_connection> pool(
        make_credential_factory(created, closed),
        options);

    auto old_connection = pool.borrow();
    UCP_EXPECT_EQ(old_connection->generation, std::string("gen-1"));

    provider->set(snapshot("gen-2", "secret-2"));
    pool.rotate_credentials();

    UCP_EXPECT_TRUE(old_connection.valid());
    UCP_EXPECT_EQ(pool.stats().credential_drained_total, 1u);
    old_connection.reset();

    UCP_EXPECT_EQ(pool.stats().idle_connections, 0u);
    UCP_EXPECT_EQ(closed.load(), 1);

    auto replacement = pool.borrow();
    UCP_EXPECT_EQ(replacement->generation, std::string("gen-2"));
    UCP_EXPECT_EQ(replacement->secret, std::string("secret-2"));
}

UCP_TEST(CredentialRotation_ForceDeadlineInvalidatesActiveHandle) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    std::atomic<int> invalidated_events{0};
    auto provider = std::make_shared<mutable_credential_provider>(
        snapshot("gen-1", "secret-1"));
    auto options = credential_options(provider, 1);
    options.credentials.force_retire_after = std::chrono::milliseconds(0);
    options.hooks.on_connection_invalidated = [&](const ucp::connection_event&) {
        ++invalidated_events;
    };
    ucp::connection_pool<credential_connection> pool(
        make_credential_factory(created, closed),
        options);

    auto old_connection = pool.borrow();
    UCP_EXPECT_TRUE(old_connection.valid());

    provider->set(snapshot("gen-2", "secret-2"));
    pool.rotate_credentials();

    UCP_EXPECT_FALSE(old_connection.valid());
    UCP_EXPECT_EQ(pool.stats().credential_force_invalidated_total, 1u);
    UCP_EXPECT_EQ(invalidated_events.load(), 1);
    old_connection.reset();
    UCP_EXPECT_EQ(pool.stats().invalidated_total, 1u);
    UCP_EXPECT_EQ(invalidated_events.load(), 1);
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(CredentialDiagnostics_RedactsSecretAndOptionallyGeneration) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto provider = std::make_shared<mutable_credential_provider>(
        snapshot("gen-secret", "top-secret-token"));
    auto options = credential_options(provider, 1);
    options.credentials.redact_generation_in_logs = true;
    options.credentials.redacted_generation_label = "<redacted-generation>";
    ucp::connection_pool<credential_connection> pool(
        make_credential_factory(created, closed),
        options);

    auto connection = pool.borrow();
    UCP_EXPECT_EQ(connection->secret, std::string("top-secret-token"));

    const auto diagnostics = pool.dump_diagnostics_json();
    const auto json = pool.dump_json();
    const auto prometheus = pool.to_prometheus("credential");
    const auto stats = pool.stats();

    UCP_EXPECT_EQ(stats.current_credential_generation,
                  std::string("<redacted-generation>"));
    UCP_EXPECT_TRUE(diagnostics.find("<redacted-generation>") != std::string::npos);
    UCP_EXPECT_TRUE(json.find("<redacted-generation>") != std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("<redacted-generation>") != std::string::npos);
    UCP_EXPECT_TRUE(diagnostics.find("top-secret-token") == std::string::npos);
    UCP_EXPECT_TRUE(json.find("top-secret-token") == std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("top-secret-token") == std::string::npos);
    UCP_EXPECT_TRUE(diagnostics.find("gen-secret") == std::string::npos);
    UCP_EXPECT_TRUE(json.find("gen-secret") == std::string::npos);
    UCP_EXPECT_TRUE(prometheus.find("gen-secret") == std::string::npos);
}
