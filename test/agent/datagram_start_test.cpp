#include "relay_agent.h"
#include "datagram_session.h"
#include "member_access.h"
#include "allocation_failure.h"
#include <array>
#include <iostream>

TEST_MEMBER(RelayAgent, datagrams_)
TEST_MEMBER(Forwarder, executor_)
TEST_MEMBER(Forwarder, start_relay)
TEST_MEMBER(Forwarder, live_sessions_)
TEST_MEMBER(Forwarder, relays_)
TEST_MEMBER(Forwarder, endpoints_)
TEST_MEMBER(DatagramForwarder, datagram_forwards_)
TEST_MEMBER(DatagramForwarder, udp_opening_)

namespace
{
void require(bool condition, const char *message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

void verify_empty(DatagramForwarder &owner)
{
    require(test_access::Forwarder_relays_(owner).empty() && test_access::Forwarder_endpoints_(owner).empty() &&
                test_access::DatagramForwarder_datagram_forwards_(owner).front().clients.empty() &&
                test_access::DatagramForwarder_udp_opening_(owner) == 0 &&
                test_access::Forwarder_live_sessions_(owner) == 0,
            "Failed UDP start retained an index, opening slot or session");
}

void exercise()
{
    asio::io_context control(1);
    asio::io_context tcp(1);
    asio::io_context udp(1);
    asio::ssl::context identity(asio::ssl::context::tls_client);
    AgentConfig config;
    config.forwards.push_back({"echo", "127.0.0.1", 0, RelayProtocol::Udp});
    RelayAgent agent(control, tcp, udp, identity, std::move(config));
    auto &owner = test_access::RelayAgent_datagrams_(agent);
    const asio::ip::udp::endpoint peer(asio::ip::address_v4::loopback(), 12345);
    const std::array<std::uint8_t, 1379> payload{};
    const auto make_session = [&] {
        AgentSession::Start start{1, {"echo", RelayProtocol::Udp}, "node", std::chrono::steady_clock::now()};
        return std::make_shared<DatagramSession>(owner, std::move(start), 0, peer, payload);
    };
    const auto launch = [&](std::shared_ptr<DatagramSession> session) {
        test_access::Forwarder_start_relay(owner, std::move(session), std::vector<std::string>{});
    };

    // Fail only the first-packet copy, after the base constructor acquired a slot.
    allocation_size_filter = payload.size();
    allocations_before_failure = 0;
    try
    {
        make_session();
        throw std::runtime_error("Did not fail the first packet copy");
    }
    catch (const std::bad_alloc &)
    {
        allocation_size_filter = 0;
    }
    verify_empty(owner);

    // The two map insertions precede coroutine creation on this idle worker.
    for (int index = 0; index < 2; ++index)
    {
        auto session = make_session();
        allocations_before_failure = index;
        try
        {
            launch(std::move(session));
            throw std::runtime_error("Did not fail UDP index insertion");
        }
        catch (const std::bad_alloc &)
        {
        }
        verify_empty(owner);
    }

    // Keep the session's I/O valid but reject co_spawn after registering the client.
    auto session = make_session();
    auto &executor = test_access::Forwarder_executor_(owner);
    executor = asio::any_io_executor{};
    try
    {
        launch(std::move(session));
        throw std::runtime_error("Empty executor accepted a UDP coroutine");
    }
    catch (const asio::execution::bad_executor &)
    {
        executor = udp.get_executor();
    }
    verify_empty(owner);

    launch(make_session());
    require(test_access::DatagramForwarder_udp_opening_(owner) == 1 &&
                test_access::DatagramForwarder_datagram_forwards_(owner).front().clients.contains(peer),
            "Retry could not reuse the same request and client");
    owner.stop();
    udp.run();
    verify_empty(owner);
}
} // namespace

int main()
{
    try
    {
        exercise();
        std::cout << "[PASS] UDP first packet, index and coroutine startup rollback\n";
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
