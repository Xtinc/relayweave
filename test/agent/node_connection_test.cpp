#include "node_address_fixture.h"
#include "tls_test_config.h"
#include "node_connection.h"
#include "relay_agent.h"
#include "xfr_channel.h"
#include "test_data.h"
#include <array>
#include <cstdint>
#include <future>
#include <iostream>
#include <iterator>
#include <set>
#include <string_view>

#include "member_access.h"
TEST_MEMBER(NodeConnection, channel_)
TEST_MEMBER(RelayAgent, connection_)
TEST_MEMBER(RelayAgent, control_)
TEST_MEMBER(RelayAgent, routing_)
TEST_MEMBER(AgentRouting, required_targets_)
TEST_MEMBER(AgentControl, registrations_)
TEST_MEMBER(AgentControl, registration_request_)
TEST_MEMBER(AgentControl, registration_timer_)
TEST_MEMBER(AgentControl, send_registration)
TEST_MEMBER(AgentControl, registration_result)
TEST_MEMBER(AgentControl, service_locations_)
TEST_MEMBER(AgentControl, next_request_id_)

namespace
{
using namespace std::chrono_literals;
using tcp = asio::ip::tcp;
using Clock = std::chrono::steady_clock;

void require(bool value, const char *reason)
{
    if (!value)
    {
        throw std::runtime_error(reason);
    }
}

template <class Predicate> asio::awaitable<void> wait_for(Predicate predicate, Clock::duration timeout = 2s)
{
    asio::steady_timer timer(co_await asio::this_coro::executor);
    const auto deadline = Clock::now() + timeout;
    while (!predicate())
    {
        require(Clock::now() < deadline, "Control connection condition timed out");
        timer.expires_after(1ms);
        co_await timer.async_wait(asio::use_awaitable);
    }
}

// Real mTLS peer. Delaying identification separates socket/TLS readiness from Node readiness.
class Peer
{
  public:
    Peer(asio::io_context &io, asio::ssl::context &context, std::string node)
        : acceptor(io, {asio::ip::address_v4::loopback(), 0}), context(context), node(std::move(node)) {}

    asio::awaitable<void> run()
    {
        while (acceptor.is_open())
        {
            auto [error, socket] = co_await acceptor.async_accept(use_nothrow_awaitable);
            if (error)
            {
                co_return;
            }
            ++accepted;
            channel = std::make_shared<TLSChannel>(std::move(socket), context, TLSChannelRole::S, test_tls::defaults);
            try
            {
                co_await channel->start({});
                const auto identify = co_await channel->async_receive();
                require(identify.type() == CtrlCommand::ServerIdentify && config::message_params(identify).empty(),
                        "Expected empty server.identify on every connection");
                ++identified;
                if (!hold_identification)
                {
                    identify_node();
                }
                while (acceptor.is_open())
                {
                    auto message = co_await channel->async_receive();
                    require(message.type() == CtrlCommand::ServiceRegister, "Producer submitted a discovery request");
                    registrations.push_back(config::message_params(message));
                }
            }
            catch (const asio::system_error &)
            {
            }
            channel->disconnect();
            channel.reset();
        }
    }

    void identify_node()
    {
        channel->send(CtrlMessage(CtrlCommand::ServerIdentified, njson{{"revocations", Revocations(std::filesystem::path{}).snapshot()}, {"node_id", node}, {"network_ports", test_node_address("127.0.0.1").to_params().at("network_ports")}}));
    }

    asio::awaitable<void> expect_batch(const std::set<std::string> &expected, Clock::duration timeout = 2s)
    {
        co_await wait_for([&] { return registrations.size() > checked; }, timeout);
        const auto &batch = registrations.at(checked);
        const auto &services = batch.at("services");
        require(registrations.size() == checked + 1 && services.is_array() && services.size() == expected.size(),
                "Producer submitted an unexpected batch");
        std::set<std::string> names;
        for (const auto &item : services)
        {
            require(item.at("protocol") == "tcp" && item.size() == 2, "Invalid registration item");
            names.insert(item.at("service").get<std::string>());
        }
        require(names == expected, "Producer omitted or repeated services");
        const auto request = config::require_unsigned(batch, "request_id", true);
        require(!checked || request != registrations[checked - 1].at("request_id"),
                "Producer reused a registration request ID");
        ++checked;
    }

    void reply(std::size_t index, njson errors = njson::array())
    {
        channel->send(CtrlMessage{CtrlCommand::ServiceResult,
                                  njson{{"request_id", registrations.at(index).at("request_id")},
                                        {"errors", std::move(errors)}}});
    }

    void stop()
    {
        acceptor.close();
        if (channel)
        {
            channel->disconnect();
        }
    }

    tcp::acceptor acceptor;
    asio::ssl::context &context;
    std::string node;
    std::shared_ptr<TLSChannel> channel;
    bool hold_identification = false;
    std::size_t accepted = 0;
    std::size_t identified = 0;
    std::size_t checked = 0;
    std::vector<njson> registrations;
};

const auto all_services = [] {
    std::set<std::string> names{"first", "second", "third", "fourth"};
    for (std::size_t i = names.size(); i < max_registration_services; ++i)
        names.insert("service-" + std::to_string(i));
    return names;
}();

njson failure(std::string name, std::string code)
{
    return njson{{"service", name}, {"protocol", "tcp"}, {"code", code}, {"reason", "rejected"}};
}

void verify_invalid_result(AgentControl &control)
{
    const auto &pending = test_access::AgentControl_registrations_(control);
    const auto original = pending;
    const auto request = test_access::AgentControl_registration_request_(control);
    const auto due = test_access::AgentControl_registration_timer_(control).expiry();
    // In traversal order, the first item would succeed and the second would start a conflict window.
    auto it = std::next(pending.begin());
    const auto conflict = failure(it->first.service, "name_conflict");
    ++it;
    for (const auto field : {"code", "reason"})
    {
        auto invalid = failure(it->first.service, "global_limit");
        invalid[field] = 42;
        const njson result{{"request_id", request}, {"errors", njson::array({conflict, invalid})}};
        try
        {
            test_access::AgentControl_registration_result(control, result, Clock::now());
            throw std::runtime_error("Non-string registration diagnostic accepted");
        }
        catch (const std::invalid_argument &)
        {
            require(pending == original && test_access::AgentControl_registration_request_(control) == request &&
                        test_access::AgentControl_registration_timer_(control).expiry() == due,
                    "Invalid result partially applied before validation completed");
        }
    }
}

asio::awaitable<void> verify_registration(Peer &peer, AgentControl &control)
{
    const auto &pending = test_access::AgentControl_registrations_(control);
    const auto &request = test_access::AgentControl_registration_request_(control);
    const auto &timer = test_access::AgentControl_registration_timer_(control);
    co_await peer.expect_batch(all_services);
    require(request == UINT64_MAX, "Registration did not use the last nonzero request ID");
    verify_invalid_result(control);
    const auto first_due = timer.expiry();
    const auto conflict = failure("first", "name_conflict");
    auto wrong = conflict;
    wrong["protocol"] = "udp";
    peer.reply(0, njson::array({wrong}));
    peer.reply(0, njson::array({conflict, conflict}));
    // Keep heartbeats alive but omit a valid reply. The real maintenance timer must resend the entire batch.
    co_await peer.expect_batch(all_services, 7s);
    require(request == 1, "Registration retry did not wrap to the first nonzero request ID");
    require(Clock::now() >= first_due && peer.accepted == 1, "Timeout retried early or reconnected");
    peer.reply(0); // Late success for the timed-out batch.
    auto missing = failure("fourth", "global_limit");
    missing.erase("code");
    missing["reason"] = "service capacity reached";
    const auto busy = failure("second", "global_limit");
    const auto before = Clock::now();
    peer.reply(1, njson::array({missing, busy, conflict}));
    peer.reply(1); // Duplicate result cannot change the retry set.
    co_await wait_for([&] { return request == 0; });
    const auto retry_at = timer.expiry();
    require(pending.size() == 2 && retry_at >= before + 5s, "Success or terminal failure retained for retry");
    const auto deadline = pending.at({"first", RelayProtocol::Tcp});
    require(deadline == retry_at - 5s + 3s, "Conflict deadline ignored the configured heartbeat timeout");

    // Advance only the registration clock. Never sleep through conflict or capacity backoff.
    test_access::AgentControl_send_registration(control, retry_at);
    const std::set<std::string> retry{"first", "second"};
    co_await peer.expect_batch(retry);
    const njson rejected{{"request_id", request}, {"errors", njson::array({conflict, busy})}};
    test_access::AgentControl_registration_result(control, rejected, retry_at);
    require(pending.size() == 1 && pending.contains({"second", RelayProtocol::Tcp}),
            "Expired conflict suppressed global capacity retry");
    test_access::AgentControl_send_registration(control, timer.expiry());
    const std::set<std::string> remaining{"second"};
    co_await peer.expect_batch(remaining);
    // Leave 100 ms of backoff while discovery is asleep until its next five-second poll.
    const njson deferred{{"request_id", request}, {"errors", njson::array({busy})}};
    test_access::AgentControl_registration_result(control, deferred, Clock::now() - 4900ms);
    co_await peer.expect_batch(remaining);
    peer.reply(4);
    co_await wait_for([&] { return pending.empty(); });
    test_access::AgentControl_send_registration(control, Clock::now());
    require(!request && timer.expiry() == Clock::time_point::max(), "Empty registration batch scheduled a request");
}

// Become a real primary, then trigger a local protocol error and withhold the TLS close reply.
asio::awaitable<void> retire_primary(Peer &primary, TLSStream &peer, NodeConnection &connection,
                                     std::weak_ptr<TLSChannel> &retired, njson invalid_params)
{
    co_await primary.acceptor.async_accept(peer.next_layer(), asio::use_awaitable);
    configure_tls_server(peer);
    co_await peer.async_handshake(asio::ssl::stream_base::server, asio::use_awaitable);
    const auto identify = co_await read_ctrl_frame(peer, Clock::now() + 2s);
    require(identify.type() == CtrlCommand::ServerIdentify, "Missing initial identification");
    auto params = test_node_address("127.0.0.1").to_params();
    params["node_id"] = "retiring-primary";
    params["revocations"] = Revocations(std::filesystem::path{}).snapshot();
    const auto reply = WireMessage::pack(CtrlMessage{CtrlCommand::ServerIdentified, std::move(params)});
    co_await asio::async_write(peer, asio::buffer(reply), asio::use_awaitable);
    const auto batch = co_await read_ctrl_frame(peer, Clock::now() + 2s);
    require(batch.type() == CtrlCommand::ServiceRegister && connection.ready(), "Old primary was never ready");
    retired = connection.route(connection.node_id()).channel;

    const auto invalid = WireMessage::pack(CtrlMessage{CtrlCommand::RelayReady, std::move(invalid_params)});
    co_await asio::async_write(peer, asio::buffer(invalid), asio::use_awaitable);
    std::array<char, 512> buffer{};
    for (;;)
    {
        const auto [error, size] = co_await peer.async_read_some(asio::buffer(buffer),
            asio::cancel_after(2s, use_nothrow_awaitable));
        if (error == asio::error::eof)
            break;
        require(!error && size, "Old primary did not receive close_notify");
    }
    require(!connection.ready(), "Old primary was still eligible for new work");
}

asio::awaitable<void> exercise(NodeConnection &connection, Peer &primary, Peer &entry, RelayAgent &agent,
                               TLSStream &old_peer, const std::weak_ptr<TLSChannel> &retired)
{
    co_await wait_for([&] { return primary.identified == 1; });
    require(!connection.ready(), "Primary became ready before server identification");
    auto &control = test_access::RelayAgent_control_(agent);
    auto &pending = test_access::AgentControl_registrations_(control);
    const auto &in_flight = test_access::AgentControl_registration_request_(control);
    pending.emplace(ServiceKey{"early", RelayProtocol::Tcp}, Clock::time_point::max());
    test_access::AgentControl_send_registration(control, Clock::now());
    require(!in_flight, "Batch sent before primary identification");
    pending.clear();
    primary.identify_node();
    co_await wait_for([&] { return connection.ready(); });
    const auto replacement = connection.route(connection.node_id()).channel;
    {
        auto old = retired.lock();
        require(old && old != replacement.lock(), "Reconnect waited for TLS shutdown or reused the old channel");
        old->disconnect();
    }
    co_await old_peer.async_shutdown(asio::cancel_after(1s, asio::use_awaitable));
    co_await wait_for([&] { return retired.expired(); });
    require(connection.ready() && connection.route(connection.node_id()).channel.lock() == replacement.lock() &&
                connection.node_id() == primary.node, "Late TLS close affected the new primary");
    const auto &targets = test_access::AgentRouting_required_targets_(test_access::RelayAgent_routing_(agent));
    require(targets.size() == 1 && targets.at(primary.node) == "127.0.0.1",
            "Producer did not select its primary as its only probe target");
    co_await verify_registration(primary, control);
    const auto original = connection.route(connection.node_id());
    const ServiceKey service{"ready-entry", RelayProtocol::Tcp};
    const auto request = test_access::AgentControl_next_request_id_(control);
    for (unsigned i = 0; i < 10; ++i)
    {
        const auto destination = "entry-" + std::to_string(i);
        test_access::AgentControl_service_locations_(control)[service] =
            {0, destination, "127.0.0.1"};
        auto selected = co_await agent.select_relay(service, destination, Clock::now() + 1s, {});
        require(selected.server.node == destination &&
                    selected.server.channel.lock() == original.channel.lock(),
                "Destination selection did not reuse the primary channel");
    }
    require(entry.accepted == 0 && primary.accepted == 1 &&
                test_access::AgentControl_next_request_id_(control) == request,
            "Ten entrances opened extra controls or allocated entry lookup requests");
    bool expired = false;
    try
    {
        co_await agent.select_relay(service, "entry-9", Clock::now(), {});
    }
    catch (const std::runtime_error &)
    {
        expired = true;
    }
    require(expired, "Selection renewed an expired establishment budget");
    primary.node = "replacement-primary";
    primary.hold_identification = false;
    primary.channel->disconnect();
    co_await wait_for([&] { return connection.ready() && connection.node_id() == primary.node; });
    co_await wait_for([&] { return original.channel.expired(); });
    for (const auto code : {"session_limit", "registry_stopped"})
    {
        co_await primary.expect_batch(all_services);
        primary.reply(primary.checked - 1, njson::array({failure("second", "name_conflict"),
                                                       failure("third", "global_limit"), failure("first", code)}));
        co_await wait_for([&] { return pending.empty(); });
        require(!in_flight && connection.ready(), "Terminal result disconnected the primary or retained retries");
        primary.channel->disconnect();
    }

    // Reconnect during backoff and then while waiting for a result.
    co_await primary.expect_batch(all_services);
    primary.reply(primary.checked - 1, njson::array({failure("first", "global_limit")}));
    co_await wait_for([&] { return !in_flight && pending.size() == 1; });
    primary.channel->disconnect();
    co_await primary.expect_batch(all_services);
    primary.hold_identification = true;
    primary.channel->disconnect();
    co_await wait_for([&] { return primary.identified == 6; });
    require(!connection.ready(), "Primary retry skipped identification");
    require(!in_flight && pending.empty() && targets.empty(), "Disconnect retained a registration or probe target");
}
} // namespace

int main()
{
    try
    {
        const auto data = test_data::directory();
        asio::ssl::context server(asio::ssl::context::tls_server);
        asio::ssl::context client(asio::ssl::context::tls_client);
        server.use_certificate_chain_file((data / "tls_channel_test_server.pem").string());
        server.use_private_key_file((data / "tls_channel_test_server.key").string(), asio::ssl::context::pem);
        server.load_verify_file((data / "tls_channel_test_client_ca.pem").string());
        client.use_certificate_chain_file((data / "tls_channel_test_client.pem").string());
        client.use_private_key_file((data / "tls_channel_test_client.key").string(), asio::ssl::context::pem);
        client.load_verify_file((data / "tls_channel_test_ca.pem").string());
        asio::io_context io(1);
        Peer primary(io, server, "primary");
        Peer entry(io, server, "entry");
        primary.hold_identification = true;
        AgentConfig config;
        config.host = "127.0.0.1";
        config.port = primary.acceptor.local_endpoint().port();
        config.reconnect_initial_delay = 50ms;
        config.channel.disconnect_timeout = 3s;
        config.channel.heartbeat_interval = 100ms;
        config.channel.heartbeat_timeout = 3s;
        config.channel.max_queued_messages = 8;
        for (const auto &name : all_services)
        {
            config.services.push_back({name, "127.0.0.1", 1, RelayProtocol::Tcp});
        }
        asio::io_context transfer(1);
        asio::io_context udp(1);
        RelayAgent agent(io, transfer, udp, client, config);
        auto &connection = test_access::RelayAgent_connection_(agent);
        agent.start();
        auto entry_done = asio::co_spawn(io, entry.run(), asio::use_future);
        const auto deadline = Clock::now() + 9s;
        auto pump = [&](std::future<void> result) {
            while (result.wait_for(0ms) != std::future_status::ready)
            {
                require(Clock::now() < deadline, "Connection lifecycle test did not drain");
                io.restart();
                io.run_for(5ms);
                transfer.restart();
                transfer.poll();
                udp.restart();
                udp.poll();
            }
            result.get();
        };
        TLSStream old_peer(io, server);
        std::weak_ptr<TLSChannel> retired;
        for (auto bad : {njson{{"node_id", "retiring-primary"}, {"uuid", 1U}},
                         njson{{"node_id", "retiring-primary"}, {"uuid", 1U}, {"protocol", "bad"}}})
        {
            TLSStream malformed(io, server);
            pump(asio::co_spawn(io, retire_primary(primary, malformed, connection, retired, std::move(bad)),
                                asio::use_future));
            pump(asio::co_spawn(io, malformed.async_shutdown(asio::use_awaitable), asio::use_future));
        }
        pump(asio::co_spawn(io, retire_primary(primary, old_peer, connection, retired,
                                                njson{{"protocol", "tcp"}, {"uuid", 1U}}), asio::use_future));
        // Force the replacement's registration retry through the reserved zero ID.
        test_access::AgentControl_next_request_id_(test_access::RelayAgent_control_(agent)) = UINT64_MAX;
        auto primary_done = asio::co_spawn(io, primary.run(), asio::use_future);
        pump(asio::co_spawn(io, exercise(connection, primary, entry, agent, old_peer, retired), asio::use_future));
        const std::weak_ptr<TLSChannel> channel = test_access::NodeConnection_channel_(connection);
        require(!channel.expired(), "Missing primary channel during identification");
        pump(std::async(std::launch::async, [&agent] { agent.stop(); }));
        primary.stop();
        entry.stop();
        transfer.restart();
        transfer.run();
        udp.restart();
        udp.run();
        io.restart();
        io.run();
        primary_done.get();
        entry_done.get();
        require(!connection.ready() && channel.expired(), "Shutdown did not release the primary control");
        std::cout << "[PASS] Primary identification, batch registration, timeout, partial retry, reconnect and drain\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
