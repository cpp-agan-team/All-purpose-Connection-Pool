#include "test_utils.hpp"

#include "universal_connection_pool/connection_pool.hpp"

#include <atomic>
#include <chrono>
#include <string>
#include <utility>

namespace {

struct protocol_connection {
    int id = 0;
    bool transaction_open = false;
    bool pipeline_dirty = false;
    bool open = true;
    int reset_count = 0;
};

ucp::connection_factory<protocol_connection> make_protocol_factory(std::atomic<int>& created,
                                                                    std::atomic<int>& closed) {
    ucp::connection_factory<protocol_connection> factory;
    factory.create = [&] {
        return protocol_connection{++created, false, false, true, 0};
    };
    factory.protocol_reset = [](protocol_connection& connection) {
        ++connection.reset_count;
        connection.transaction_open = false;
        connection.pipeline_dirty = false;
        return ucp::reset_result::success;
    };
    factory.close = [&](protocol_connection& connection) {
        connection.open = false;
        ++closed;
    };
    return factory;
}

ucp::pool_options protocol_options() {
    ucp::pool_options options;
    options.max_size = 1;
    options.reaper_interval = std::chrono::milliseconds(0);
    return options;
}

} // namespace

UCP_TEST(ProtocolContract_UncommittedTransactionScopeResetsBeforeReuse) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::connection_pool<protocol_connection> pool(make_protocol_factory(created, closed),
                                                   protocol_options());

    {
        auto connection = pool.borrow();
        connection->transaction_open = true;
        auto transaction = connection.begin_transaction();
        UCP_EXPECT_EQ(static_cast<int>(connection.protocol_state()),
                      static_cast<int>(ucp::resource_cleanliness::dirty_resettable));
        UCP_EXPECT_TRUE(pool.dump_diagnostics_json().find("\"protocol_state\":\"dirty_resettable\"") !=
                        std::string::npos);
    }

    auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.idle_connections, 1u);
    UCP_EXPECT_EQ(stats.protocol_reset_total, 1u);
    UCP_EXPECT_EQ(closed.load(), 0);

    auto reused = pool.borrow();
    UCP_EXPECT_EQ(reused->id, 1);
    UCP_EXPECT_FALSE(reused->transaction_open);
    UCP_EXPECT_EQ(reused->reset_count, 1);
}

UCP_TEST(ProtocolContract_CommittedTransactionDoesNotNeedProtocolResetWhenResetOnReturnDisabled) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto options = protocol_options();
    options.reset_on_return = false;
    ucp::connection_pool<protocol_connection> pool(make_protocol_factory(created, closed), options);

    {
        auto connection = pool.borrow();
        auto transaction = connection.begin_transaction();
        transaction.commit();
    }

    UCP_EXPECT_EQ(pool.stats().protocol_reset_total, 0u);
    UCP_EXPECT_EQ(pool.stats().idle_connections, 1u);
    UCP_EXPECT_EQ(closed.load(), 0);
}

UCP_TEST(ProtocolContract_TransactionScopeCommitAfterBorrowedConnectionMoveMarksOriginalRecordClean) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto options = protocol_options();
    options.reset_on_return = false;
    ucp::connection_pool<protocol_connection> pool(make_protocol_factory(created, closed), options);

    auto connection = pool.borrow();
    auto transaction = connection.begin_transaction();
    auto moved = std::move(connection);
    transaction.commit();
    moved.reset();

    UCP_EXPECT_EQ(pool.stats().protocol_reset_total, 0u);
    auto reused = pool.borrow();
    UCP_EXPECT_EQ(reused->id, 1);
    UCP_EXPECT_EQ(reused->reset_count, 0);
    UCP_EXPECT_EQ(closed.load(), 0);
}

UCP_TEST(ProtocolContract_StaleTransactionScopeCannotCleanNewBorrowGeneration) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto options = protocol_options();
    options.reset_on_return = false;
    ucp::connection_pool<protocol_connection> pool(make_protocol_factory(created, closed), options);

    auto first = pool.borrow();
    auto stale_transaction = first.begin_transaction();
    first.reset();
    UCP_EXPECT_EQ(pool.stats().protocol_reset_total, 1u);

    auto second = pool.borrow();
    second.mark_dirty_resettable();
    stale_transaction.commit();
    second.reset();

    UCP_EXPECT_EQ(pool.stats().protocol_reset_total, 2u);
    auto reused = pool.borrow();
    UCP_EXPECT_EQ(reused->id, 1);
    UCP_EXPECT_EQ(reused->reset_count, 2);
    UCP_EXPECT_EQ(closed.load(), 0);
}

UCP_TEST(ProtocolContract_DirtyUnresettableConnectionClosesInsteadOfReusing) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    ucp::connection_pool<protocol_connection> pool(make_protocol_factory(created, closed),
                                                   protocol_options());

    {
        auto connection = pool.borrow();
        connection.mark_dirty_unresettable();
    }

    auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.idle_connections, 0u);
    UCP_EXPECT_EQ(stats.protocol_close_total, 1u);
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(ProtocolContract_ResettableFalseClosesDirtyResettableConnection) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto options = protocol_options();
    options.protocol.resettable = false;
    ucp::connection_pool<protocol_connection> pool(make_protocol_factory(created, closed), options);

    {
        auto connection = pool.borrow();
        connection.mark_dirty_resettable();
    }

    auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.idle_connections, 0u);
    UCP_EXPECT_EQ(stats.protocol_close_total, 1u);
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(ProtocolContract_NonReusableProtocolClosesCleanConnectionOnReturn) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto options = protocol_options();
    options.protocol.reusable = false;
    ucp::connection_pool<protocol_connection> pool(make_protocol_factory(created, closed), options);

    {
        auto connection = pool.borrow();
        UCP_EXPECT_TRUE(connection.valid());
    }

    auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.idle_connections, 0u);
    UCP_EXPECT_EQ(stats.protocol_close_total, 1u);
    UCP_EXPECT_EQ(closed.load(), 1);
}

UCP_TEST(ProtocolContract_InspectReturnCanQuarantineDirtyPipeline) {
    std::atomic<int> created{0};
    std::atomic<int> closed{0};
    auto factory = make_protocol_factory(created, closed);
    factory.inspect_return = [](protocol_connection& connection) {
        if (connection.pipeline_dirty) {
            return ucp::return_decision{
                .state = ucp::resource_cleanliness::quarantined,
                .policy = ucp::return_policy::quarantine};
        }
        return ucp::return_decision{};
    };
    ucp::connection_pool<protocol_connection> pool(std::move(factory), protocol_options());

    {
        auto connection = pool.borrow();
        connection->pipeline_dirty = true;
    }

    const auto stats = pool.stats();
    UCP_EXPECT_EQ(stats.idle_connections, 0u);
    UCP_EXPECT_EQ(stats.protocol_quarantine_total, 1u);
    UCP_EXPECT_EQ(stats.protocol_close_total, 1u);
    UCP_EXPECT_EQ(closed.load(), 1);
    UCP_EXPECT_TRUE(pool.dump_json().find("\"protocol_quarantine_total\":1") != std::string::npos);
    UCP_EXPECT_TRUE(pool.to_prometheus("protocol").find("ucp_protocol_quarantine_total") !=
                    std::string::npos);
}
