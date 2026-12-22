#include "node_address_fixture.h"
#include "agent_stop.h"
#include "node_connection.h"
#include "relay_agent.h"
#include "xfr_channel.h"
#include "test_data.h"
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
TEST_MEMBER(AgentControl, registration_due_)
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
            channel = std::make_shared<TLSChannel>(std::move(socket), context, TLSChannelRole::S);
            try
            {
                co_await channel->start({});
                const auto identify = co_await channel->async_receive();
                require(identify.type() == CtrlCommand::ServerIdentify && config::message_params(identify).empty(),
                        "Expected a plain server.identify on every connection");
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
            co_await channel->async_disconnect();
            channel.reset();
        }
    }

    void identify_node()
    {
        channel->send(CtrlMessage(CtrlCommand::ServerIdentified, njson{{"node_id", node}, {"network_ports", test_node_address("127.0.0.1").to_params().at("network_ports")}}));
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
    const auto due = test_access::AgentControl_registration_due_(control);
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
                        test_access::AgentControl_registration_due_(control) == due,
                    "Invalid result partially applied before validation completed");
        }
    }
}

asio::awaitable<void> verify_registration(Peer &peer, AgentControl &control)
{
    const auto &pending = test_access::AgentControl_registrations_(control);
    const auto &request = test_access::AgentControl_registration_request_(control);
    const auto &due = test_access::AgentControl_registration_due_(control);
    co_await peer.expect_batch(all_services);
    verify_invalid_result(control);
    const auto first_due = due;
    const auto conflict = failure("first", "name_conflict");
    auto wrong = conflict;
    wrong["protocol"] = "udp";
    peer.reply(0, njson::array({wrong}));
    peer.reply(0, njson::array({conflict, conflict}));
    // Keep heartbeats alive but omit a valid reply. The real maintenance timer must resend the entire batch.
    co_await peer.expect_batch(all_services, 7s);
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
    require(pending.size() == 2 && due >= before + 5s, "Success or terminal failure retained for retry");
    const auto deadline = pending.at({"first", RelayProtocol::Tcp});
    require(deadline == due - 5s + 3s, "Conflict deadline ignored the configured heartbeat timeout");

    // Advance only the registration clock. Never sleep through conflict or capacity backoff.
    const auto retry_at = due;
    test_access::AgentControl_send_registration(control, retry_at);
    const std::set<std::string> retry{"first", "second"};
    co_await peer.expect_batch(retry);
    const njson rejected{{"request_id", request}, {"errors", njson::array({conflict, busy})}};
    test_access::AgentControl_registration_result(control, rejected, retry_at);
    require(pending.size() == 1 && pending.contains({"second", RelayProtocol::Tcp}),
            "Expired conflict suppressed global capacity retry");
    test_access::AgentControl_send_registration(control, due);
    const std::set<std::string> remaining{"second"};
    co_await peer.expect_batch(remaining);
    peer.reply(3);
    co_await wait_for([&] { return pending.empty(); });
    test_access::AgentControl_send_registration(control, Clock::now());
    require(!request && due == Clock::time_point::max(), "Empty registration batch scheduled a request");
}

asio::awaitable<void> exercise(NodeConnection &connection, Peer &primary, Peer &entry,
                               std::shared_ptr<RelayAgent> agent)
{
    co_await wait_for([&] { return primary.identified == 1; });
    require(!connection.ready(), "Primary became ready before server identification");
    auto &control = test_access::RelayAgent_control_(*agent);
    auto &pending = test_access::AgentControl_registrations_(control);
    const auto &in_flight = test_access::AgentControl_registration_request_(control);
    pending.emplace(ServiceKey{"early", RelayProtocol::Tcp}, Clock::time_point::max());
    test_access::AgentControl_send_registration(control, Clock::now());
    require(!in_flight, "Batch sent before primary identification");
    pending.clear();
    primary.identify_node();
    co_await wait_for([&] { return connection.ready(); });
    const auto &targets = test_access::AgentRouting_required_targets_(test_access::RelayAgent_routing_(*agent));
    require(targets.size() == 1 && targets.at(primary.node) == "127.0.0.1",
            "Producer did not select its primary as its only probe target");
    co_await verify_registration(primary, control);
    const ServiceKey service{"ready-entry", RelayProtocol::Tcp};
    const auto request = test_access::AgentControl_next_request_id_(control);
    for (unsigned i = 0; i < 10; ++i)
    {
        const auto destination = "entry-" + std::to_string(i);
        test_access::AgentControl_service_locations_(control)[service] =
            {0, destination, "127.0.0.1"};
        auto selected = co_await agent->select_relay(service, destination, Clock::now() + 1s);
        require(selected.server.node == destination &&
                    selected.server.channel.lock() == test_access::NodeConnection_channel_(connection).lock(),
                "Destination selection did not reuse the primary channel");
    }
    require(entry.accepted == 0 && primary.accepted == 1 &&
                test_access::AgentControl_next_request_id_(control) == request,
            "Ten entrances opened extra controls or allocated entry lookup requests");
    bool expired = false;
    try
    {
        co_await agent->select_relay(service, "entry-9", Clock::now());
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
    const auto channel = test_access::NodeConnection_channel_(connection);
    co_await test_agent::stop_from_owner(agent);
    require(!connection.ready() && channel.expired(), "Stop did not drain the sole primary control");
    primary.stop();
    entry.stop();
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
        config.channel.disconnect_timeout = 100ms;
        config.channel.heartbeat_interval = 100ms;
        config.channel.heartbeat_timeout = 3s;
        config.channel.max_queued_messages = 8;
        for (const auto &name : all_services)
        {
            config.services.push_back({name, "127.0.0.1", 1, RelayProtocol::Tcp});
        }
        asio::io_context transfer(1);
        auto agent = std::make_shared<RelayAgent>(io, transfer, client, config);
        auto &connection = test_access::RelayAgent_connection_(*agent);
        agent->start();
        auto primary_done = asio::co_spawn(io, primary.run(), asio::use_future);
        auto entry_done = asio::co_spawn(io, entry.run(), asio::use_future);
        auto result = asio::co_spawn(io, exercise(connection, primary, entry, agent), asio::use_future);
        const auto deadline = Clock::now() + 9s;
        while (result.wait_for(0ms) != std::future_status::ready)
        {
            require(Clock::now() < deadline, "Connection lifecycle test did not drain");
            io.restart();
            io.run_for(5ms);
            transfer.restart();
            transfer.poll();
        }
        result.get();
        io.run();
        primary_done.get();
        entry_done.get();
        const std::weak_ptr<RelayAgent> owner = agent;
        agent.reset();
        require(owner.expired(), "Drained connection or background task retained the Agent");
        std::cout << "[PASS] Primary identification, batch registration, timeout, partial retry, reconnect and drain\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
