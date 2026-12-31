#include "node_address_fixture.h"
#include "tls_test_config.h"
#include "agent_session.h"
#include "relay_agent.h"
#include "member_access.h"
#include "test_data.h"
#include <future>
#include <iostream>

TEST_MEMBER(RelayAgent, connection_)
TEST_MEMBER(RelayAgent, control_)
TEST_MEMBER(RelayAgent, routing_)
TEST_MEMBER(AgentRouting, required_targets_)
TEST_MEMBER(RelayAgent, streams_)
TEST_MEMBER(RelayAgent, datagrams_)
TEST_MEMBER(RelayAgent, next_relay_request_)
TEST_MEMBER(NodeConnection, connected_)
TEST_MEMBER(NodeConnection, generation_)
TEST_MEMBER(NodeConnection, channel_)
TEST_MEMBER(NodeConnection, node_id_)
TEST_MEMBER(NodeConnection, address_)
TEST_MEMBER(AgentControl, running_)
TEST_MEMBER(AgentControl, service_locations_)
TEST_MEMBER(AgentControl, next_request_id_)
TEST_MEMBER(AgentControl, poll_discovery)
TEST_MEMBER(Forwarder, service_nodes_)
TEST_MEMBER(Forwarder, start_relay)
TEST_MEMBER(Forwarder, relays_)
TEST_MEMBER(Forwarder, make_producer)
TEST_MEMBER(Forwarder, prepare_consumer)
TEST_MEMBER(Forwarder, endpoints_)
TEST_MEMBER(Forwarder, generation_)
TEST_MEMBER(AgentSession, reason)
TEST_MEMBER(AgentSession, epoch)
TEST_MEMBER(AgentSession, multi_hop)

namespace
{
using namespace std::chrono_literals;
using tcp = asio::ip::tcp;

void require(bool condition, const char *reason)
{
    if (!condition)
        throw std::runtime_error(reason);
}

std::string service_name(RelayProtocol protocol)
{
    return "invalid-" + std::string(relay_protocol_name(protocol));
}

njson endpoint_params(RelayProtocol protocol)
{
    return njson{{"service", service_name(protocol)}, {"protocol", relay_protocol_name(protocol)},
                 {"network_ports", test_node_address("127.0.0.1").to_params().at("network_ports")}, {"data_port", 1U}, {"uuid", 11U}, {"ticket", 12U},
                 {"session_id", 13U}};
}

asio::awaitable<void> start_consumer(Forwarder &owner, RelayProtocol protocol, std::uint64_t request,
                                     std::chrono::milliseconds timeout = 30s)
{
    auto session = test_access::Forwarder_make_producer(owner, AgentSession::Start{request,
        {service_name(protocol), protocol}, "node", std::chrono::steady_clock::now() + timeout});
    test_access::Forwarder_start_relay(owner, std::move(session), std::vector<std::string>{});
    co_return;
}

asio::awaitable<void> verify_drained(Forwarder &owner)
{
    require(test_access::Forwarder_relays_(owner).empty() && test_access::Forwarder_endpoints_(owner).empty(),
            "Invalid message retained a session or an endpoint");
    co_return;
}

// Hold real session objects without starting network operations on the test executors.
auto fill_sessions(Forwarder &worker, const ServiceKey &service, std::size_t count)
{
    worker.set_service(service, "node");
    std::vector<std::shared_ptr<AgentSession>> held;
    for (std::size_t i = 0; i < count; ++i)
    {
        auto start = test_access::Forwarder_prepare_consumer(worker, service, "");
        require(start.has_value(), "Transport ran out of slots early or leaked a failed setup");
        held.push_back(test_access::Forwarder_make_producer(worker, std::move(*start)));
    }
    return held;
}

void located(AgentControl &control, const ServiceKey &key, std::uint64_t request, const char *node,
             const char *address = "127.0.0.1")
{
    auto reply = test_node_address(address).to_params();
    reply["node_id"] = node;
    reply["service"] = key.service;
    reply["protocol"] = relay_protocol_name(key.protocol);
    reply["request_id"] = request;
    control.handle_control_message(CtrlCommand::ServiceLocated, CtrlMessage{CtrlCommand::ServiceLocated, std::move(reply)});
}

void verify_location_updates(asio::ssl::context &ssl)
{
    // Only location notifications can schedule work on this idle transport executor.
    asio::io_context control_io(1), stream_io(1), udp_io(1);
    RelayAgent agent(control_io, stream_io, udp_io, ssl, {});
    auto &control = test_access::RelayAgent_control_(agent);
    auto &worker = test_access::RelayAgent_streams_(agent);
    const auto &targets = test_access::AgentRouting_required_targets_(test_access::RelayAgent_routing_(agent));
    const ServiceKey key{"location", RelayProtocol::Tcp};
    auto &location = test_access::AgentControl_service_locations_(control)[key];
    location.request = 1;
    located(control, key, 1, "remote");
    require(stream_io.poll() == 1 && test_access::Forwarder_service_nodes_(worker).at(key) == "remote",
            "Initial location did not reach the stream worker");
    const auto cooldown = std::chrono::steady_clock::now() + 5s;
    location.recheck_after = cooldown;
    std::uint64_t request = 1;
    for (const auto address : {"127.0.0.1", "127.0.0.2"})
    {
        stream_io.restart();
        location.request = ++request;
        located(control, key, request, "remote", address);
        require(!location.request && location.recheck_after == cooldown && location.address == address &&
                    targets.at("remote") == address && stream_io.poll() == 0,
                "Same-node recheck lost cooldown, missed an address update or republished the node");
    }
}

void verify_shared_node_address(asio::ssl::context &ssl, bool reverse)
{
    asio::io_context control_io(1), stream_io(1), udp_io(1);
    RelayAgent agent(control_io, stream_io, udp_io, ssl, {});
    auto &control = test_access::RelayAgent_control_(agent);
    auto &locations = test_access::AgentControl_service_locations_(control);
    const auto &targets = test_access::AgentRouting_required_targets_(test_access::RelayAgent_routing_(agent));
    const ServiceKey tcp{"web", RelayProtocol::Tcp}, udp{"media", RelayProtocol::Udp};
    const auto &first = reverse ? udp : tcp;
    const auto &second = reverse ? tcp : udp;
    locations[first].request = 1;
    locations[second].request = 2;
    located(control, first, 1, "remote");
    located(control, second, 2, "remote");
    require(stream_io.poll() == 1 && udp_io.poll() == 1, "Initial discovery did not reach both workers");
    stream_io.restart();
    udp_io.restart();

    const auto cooldown = std::chrono::steady_clock::now() + 5s;
    locations[tcp].recheck_after = cooldown;
    locations[tcp].request = 3;
    locations[udp].request = 4;
    located(control, udp, 4, "remote", "127.0.0.2");
    require(targets.at("remote") == "127.0.0.2" && locations[tcp].address == "127.0.0.2" &&
                locations[tcp].request == 3 && locations[tcp].recheck_after == cooldown,
            "UDP recheck missed a shared address or disturbed the pending TCP lookup");
    located(control, tcp, 3, "remote");
    require(!locations[tcp].request && locations[tcp].address == "127.0.0.2" &&
                locations[udp].address == "127.0.0.2" && targets.at("remote") == "127.0.0.2",
            "Late TCP reply rolled back a newer UDP address");

    // The most recent reply confirms the same address. A service joining later
    // with an older reply must inherit it even after the confirming service moves.
    const ServiceKey late{"late", RelayProtocol::Tcp};
    locations[late].request = 5;
    locations[tcp].request = 6;
    located(control, tcp, 6, "remote", "127.0.0.2");
    require(stream_io.poll() == 0 && udp_io.poll() == 0, "Address refresh republished an unchanged destination");
    locations[tcp].request = 7;
    located(control, tcp, 7, "other", "127.0.0.3");
    located(control, late, 5, "remote");
    require(locations[late].address == "127.0.0.2" && targets.at("remote") == "127.0.0.2" &&
                targets.at("other") == "127.0.0.3", "Late discovery replaced the shared address after migration");
    stream_io.restart();
    require(stream_io.poll() == 2, "Migration or first discovery did not reach the TCP worker");
}

asio::awaitable<void> verify_poll_boundary(AgentControl &control, Forwarder &owner, const ServiceKey &key,
                                           TLSChannel &peer)
{
    auto &location = test_access::AgentControl_service_locations_(control).at(key);
    const auto before = std::chrono::steady_clock::now();
    control.service_failed(1, key, "moved", relay_service_unavailable);
    const auto pending = location.request;
    const auto due = test_access::AgentControl_poll_discovery(control, true);
    require(pending && location.node.empty() && location.request == pending && due == location.recheck_after &&
                due >= before + 5s, "Maintenance replaced a fresh unresolved lookup");
    const auto first = co_await peer.async_receive(500ms);
    const auto topology = co_await peer.async_receive(500ms);
    require(first.type() == CtrlCommand::ServiceLookup && first.params->at("request_id") == pending &&
                topology.type() == CtrlCommand::TopologyQuery,
            "Maintenance sent an extra lookup or skipped topology");

    // Expire just this request without sleeping through the maintenance interval.
    location.recheck_after = std::chrono::steady_clock::now();
    test_access::AgentControl_poll_discovery(control, false);
    const auto retry = co_await peer.async_receive(500ms);
    const auto current = location.request;
    require(retry.type() == CtrlCommand::ServiceLookup && retry.params->at("request_id") == current &&
                current != pending && location.recheck_after > std::chrono::steady_clock::now(),
            "Expired lookup did not receive a fresh deadline");
    located(control, key, pending, "stale");
    require(location.node.empty() && location.request == current, "Late lookup replaced its retry");
    located(control, key, current, "moved");
    co_await asio::co_spawn(owner.executor(), [&]() -> asio::awaitable<void> {
        require(test_access::Forwarder_service_nodes_(owner).at(key) == "moved",
                "Invalidation followed by same-node rediscovery missed the worker");
        co_return;
    }, asio::use_awaitable);
}

asio::awaitable<void> verify_timeout_migration(AgentControl &control, Forwarder &owner, const ServiceKey &key,
                                              std::uint64_t request, std::uint64_t lookup)
{
    // Both late messages arrive after the consumer has been erased. Neither may start another lookup or cancel.
    auto late = endpoint_params(key.protocol);
    late["node_id"] = "node";
    late["request_id"] = request;
    control.handle_control_message(CtrlCommand::RelayOpened, CtrlMessage{CtrlCommand::RelayOpened, late});
    late.erase("uuid");
    late["reason"] = relay_service_unavailable;
    control.handle_control_message(CtrlCommand::RelayError, CtrlMessage{CtrlCommand::RelayError, std::move(late)});
    co_await asio::co_spawn(owner.executor(), verify_drained(owner), asio::use_awaitable);
    const auto &location = test_access::AgentControl_service_locations_(control).at(key);
    require(location.node == "node" && location.request == lookup, "Late error invalidated a pending recheck");
    auto original = co_await control.select_relay(key, "node", std::chrono::steady_clock::now() + 1s, {});
    require(original.server.node == "node", "Recheck made the original destination unavailable");
    located(control, key, lookup, "moved");
    co_await asio::co_spawn(owner.executor(), [&]() -> asio::awaitable<void> {
        require(test_access::Forwarder_service_nodes_(owner).at(key) == "moved", "Migration did not reach the worker");
        co_return;
    }, asio::use_awaitable);
    require(location.node == "moved" && !location.request, "Migration did not update the control cache");
}

void verify_stale_failure(AgentControl &control, const ServiceKey &key, std::uint64_t lookup)
{
    const auto next = test_access::AgentControl_next_request_id_(control);
    control.recheck_service(0, key, "moved");
    control.service_failed(0, key, "moved", relay_service_unavailable);
    control.recheck_service(1, key, "node");
    control.service_failed(1, key, "node", relay_protocol_mismatch);
    located(control, key, lookup, "node");
    const auto &location = test_access::AgentControl_service_locations_(control).at(key);
    require(location.node == "moved" && !location.request && test_access::AgentControl_next_request_id_(control) == next,
            "Stale generation, destination or lookup replaced the current location");
}

asio::awaitable<void> verify_recheck_burst(RelayAgent &agent, AgentControl &control, const ServiceKey &key, TLSChannel &peer)
{
    const auto next = test_access::AgentControl_next_request_id_(control);
    const auto &location = test_access::AgentControl_service_locations_(control).at(key);
    const auto burst = [&] {
        for (unsigned i = 0; i < 256; ++i)
        {
            agent.recheck_service(1, key, "moved");
        }
    };
    burst();
    const auto lookup = co_await peer.async_receive(500ms);
    require(lookup.type() == CtrlCommand::ServiceLookup && lookup.params->at("request_id") == next &&
                location.request == next && location.node == "moved", "Burst displaced the active destination");
    located(control, key, next, "moved");
    burst();
    co_await asio::post(asio::use_awaitable);
    require(!location.request && location.node == "moved" && test_access::AgentControl_next_request_id_(control) == next + 1,
            "Concurrent timeouts or a fast same-node reply caused a lookup storm");
}

asio::awaitable<void> exercise(RelayAgent &agent, asio::io_context &control, asio::io_context &transfer,
                               asio::ssl::context &server_ssl, asio::ssl::context &client_ssl)
{
    tcp::acceptor listener(control, {asio::ip::address_v4::loopback(), 0});
    tcp::socket socket(control);
    co_await socket.async_connect(listener.local_endpoint(), asio::use_awaitable);
    auto peer = std::make_shared<TLSChannel>(co_await listener.async_accept(asio::use_awaitable),
                                            server_ssl, TLSChannelRole::S, test_tls::defaults);
    auto channel = std::make_shared<TLSChannel>(std::move(socket), client_ssl, TLSChannelRole::C, test_tls::defaults);
    co_await await_transfers(peer->start({}), channel->start("localhost"));

    auto &owner = test_access::RelayAgent_streams_(agent);
    auto &udp = test_access::RelayAgent_datagrams_(agent);
    udp.start();
    owner.start();
    // Supply an already identified primary; selection and session cleanup use production paths.
    auto &connection = test_access::RelayAgent_connection_(agent);
    test_access::NodeConnection_generation_(connection) = 1;
    test_access::Forwarder_generation_(owner) = 1;
    test_access::Forwarder_generation_(udp) = 1;
    test_access::NodeConnection_connected_(connection) = true;
    test_access::NodeConnection_channel_(connection) = channel;
    test_access::NodeConnection_node_id_(connection) = "node";
    test_access::NodeConnection_address_(connection) = "127.0.0.1";
    auto &agent_control = test_access::RelayAgent_control_(agent);
    test_access::AgentControl_running_(agent_control) = true;
    for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp, RelayProtocol::Dtls})
    {
        test_access::AgentControl_service_locations_(agent_control)[{service_name(protocol), protocol}] =
            {0, "node", "127.0.0.1"};
    }

    const auto deliver = [&](CtrlCommand command, njson params) {
        params["node_id"] = "node";
        agent_control.handle_control_message(command, CtrlMessage{command, std::move(params)});
    };
    for (const auto cmd : {CtrlCommand::RelayOffer, CtrlCommand::RelayOpened, CtrlCommand::RelayReady,
                           CtrlCommand::RelayClosed, CtrlCommand::RelayError})
    {
        for (const auto &bad : {njson::object(), njson{{"protocol", "http"}}, njson{{"protocol", 3u}}})
        {
            bool rejected = false;
            try { deliver(cmd, bad); }
            catch (const std::exception &) { rejected = true; }
            require(rejected, "Missing or invalid relay protocol reached a worker");
        }
    }
    std::uint64_t request = 100;
    for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp, RelayProtocol::Dtls})
    {
        Forwarder &worker = is_datagram(protocol) ? static_cast<Forwarder &>(udp) : static_cast<Forwarder &>(owner);
        std::vector<njson> invalid;
        auto add = [&](std::string_view field, njson value) {
            auto params = endpoint_params(protocol);
            params[field] = std::move(value);
            invalid.push_back(std::move(params));
        };
        add("data_port", 0U);
        add("data_port", 65536U);
        add("network_ports", 1U);
        auto legacy = endpoint_params(protocol);
        legacy.erase("network_ports");
        legacy["data_address"] = "127.0.0.1";
        invalid.push_back(std::move(legacy));
        add("ticket", 0U);
        add("flow_id", 0U);
        auto missing = endpoint_params(protocol);
        missing.erase("ticket");
        invalid.push_back(std::move(missing));
        if (is_datagram(protocol))
        {
            add("session_id", 0U);
        }
        for (auto params : invalid)
        {
            deliver(CtrlCommand::RelayOffer, params);
            const auto rejected = co_await peer->async_receive(500ms);
            require(rejected.type() == CtrlCommand::RelayReject && rejected.params->at("uuid") == 11U &&
                        rejected.params->at("node_id") == "node" &&
                        rejected.params->at("reason").get<std::string>().starts_with("invalid relay.offer:"),
                    "Invalid offer did not promptly reject the original Node identity");
            co_await asio::co_spawn(worker.executor(), verify_drained(worker), asio::use_awaitable);

            co_await asio::co_spawn(worker.executor(), start_consumer(worker, protocol, ++request),
                                    asio::use_awaitable);
            const auto opened = co_await peer->async_receive(500ms);
            require(opened.type() == CtrlCommand::RelayOpen && opened.params->at("request_id") == request,
                    "Consumer did not submit its opening request");
            params["request_id"] = request;
            deliver(CtrlCommand::RelayOpened, std::move(params));
            const auto cancelled = co_await peer->async_receive(500ms);
            require(cancelled.type() == CtrlCommand::RelayCancel && cancelled.params->at("request_id") == request &&
                        !cancelled.params->contains("uuid"),
                    "Invalid opened endpoint did not wake and cancel the pending consumer by request");
            co_await asio::co_spawn(worker.executor(), verify_drained(worker), asio::use_awaitable);
        }
    }

    // Cover errors thrown before endpoint parsing and malformed terminal metadata.
    for (const auto field : {"uuid", "ticket", "reason", "stage"})
    {
        co_await asio::co_spawn(transfer, start_consumer(owner, RelayProtocol::Tcp, ++request),
                                asio::use_awaitable);
        require((co_await peer->async_receive(500ms)).type() == CtrlCommand::RelayOpen, "Missing consumer open");
        auto params = endpoint_params(RelayProtocol::Tcp);
        params["request_id"] = request;
        params["reason"] = field == std::string_view("stage") ? relay_service_unavailable : "node failure";
        params[field] = njson(0U);
        const auto command = field == std::string_view("reason") || field == std::string_view("stage")
                                 ? CtrlCommand::RelayError : CtrlCommand::RelayOpened;
        if (command == CtrlCommand::RelayError)
            params.erase("uuid");
        deliver(command, std::move(params));
        const auto cancelled = co_await peer->async_receive(500ms);
        require(cancelled.type() == CtrlCommand::RelayCancel && cancelled.params->at("request_id") == request,
                "Malformed identity or terminal metadata escaped the callback or delayed cleanup");
        co_await asio::co_spawn(transfer, verify_drained(owner), asio::use_awaitable);
        const auto &location = test_access::AgentControl_service_locations_(agent_control).at(
            {service_name(RelayProtocol::Tcp), RelayProtocol::Tcp});
        require(location.node == "node" && !location.request, "Malformed terminal metadata invalidated the service");
    }

    // Numeric JSON equality must not treat a floating-point value as a request identity.
    co_await asio::co_spawn(transfer, start_consumer(owner, RelayProtocol::Tcp, ++request),
                            asio::use_awaitable);
    require((co_await peer->async_receive(500ms)).type() == CtrlCommand::RelayOpen, "Missing consumer open");
    auto fractional_request = endpoint_params(RelayProtocol::Tcp);
    fractional_request["request_id"] = static_cast<double>(request);
    deliver(CtrlCommand::RelayOpened, std::move(fractional_request));
    // No extra cancellation should precede the regular request cancellation below.
    for (auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp})
    {
        auto mismatch = endpoint_params(protocol);
        mismatch["request_id"] = protocol == RelayProtocol::Tcp ? request + 1 : request;
        deliver(CtrlCommand::RelayOpened, std::move(mismatch));
    }
    co_await asio::co_spawn(udp.executor(), verify_drained(udp), asio::use_awaitable);
    co_await asio::co_spawn(transfer, [&owner, request]() -> asio::awaitable<void> {
        auto &session = *test_access::Forwarder_relays_(owner).at(request);
        auto reply = endpoint_params(RelayProtocol::Tcp);
        reply["request_id"] = request;
        const ServerRoute other{{}, "other", owner.generation()};
        owner.relay_message(other, CtrlCommand::RelayOpened, RelayProtocol::Tcp, reply);
        owner.relay_message(other, CtrlCommand::RelayError, RelayProtocol::Tcp, reply);
        require(!session.endpoint_key() && test_access::AgentSession_reason(session).empty(),
                "A reply from a different Node changed the pending Consumer");
        owner.retain_nodes({"node"}, 1);
        require(test_access::AgentSession_reason(session).empty(), "First snapshot cancelled a direct opening");
        test_access::AgentSession_multi_hop(session) = true;
        test_access::AgentSession_epoch(session) = 1;
        owner.retain_nodes({"entry", "node"}, 1);
        require(test_access::AgentSession_reason(session).empty(), "Current multi-hop opening cancelled");
        owner.retain_nodes({"entry", "node"}, 2);
        require(test_access::AgentSession_reason(session) == "topology epoch changed", "Stale opening survived");
        co_return;
    }, asio::use_awaitable);
    const auto cleanup = co_await peer->async_receive(500ms);
    require(cleanup.type() == CtrlCommand::RelayCancel && cleanup.params->at("request_id") == request &&
                !cleanup.params->contains("uuid"), "Invalid request installed an endpoint in the pending consumer");
    co_await asio::co_spawn(transfer, verify_drained(owner), asio::use_awaitable);

    // A wrong-worker reply leaves the original deadline unchanged. A late reply must be silent.
    const auto begin = std::chrono::steady_clock::now();
    co_await asio::co_spawn(transfer, start_consumer(owner, RelayProtocol::Tcp, ++request, 100ms),
                            asio::use_awaitable);
    require((co_await peer->async_receive(500ms)).type() == CtrlCommand::RelayOpen, "Missing timed open");
    auto wrong = endpoint_params(RelayProtocol::Udp);
    wrong["request_id"] = request;
    deliver(CtrlCommand::RelayOpened, wrong);
    auto timeout = co_await peer->async_receive(1s);
    auto lookup = co_await peer->async_receive(1s);
    if (timeout.type() == CtrlCommand::ServiceLookup)
    {
        std::swap(timeout, lookup);
    }
    const ServiceKey key{service_name(RelayProtocol::Tcp), RelayProtocol::Tcp};
    require(lookup.type() == CtrlCommand::ServiceLookup && lookup.params->at("service") == key.service &&
                lookup.params->at("protocol") == "tcp", "Timed-out consumer did not recheck its own service");
    require(timeout.type() == CtrlCommand::RelayCancel && timeout.params->at("request_id") == request &&
                !timeout.params->contains("uuid") && std::chrono::steady_clock::now() - begin >= 95ms,
            "Wrong worker cancelled an open before its timeout");
    co_await asio::co_spawn(transfer, verify_drained(owner), asio::use_awaitable);
    const auto lookup_id = lookup.params->at("request_id").get<std::uint64_t>();
    co_await verify_timeout_migration(agent_control, owner, key, request, lookup_id);
    verify_stale_failure(agent_control, key, lookup_id);
    co_await verify_recheck_burst(agent, agent_control, key, *peer);
    co_await verify_poll_boundary(agent_control, owner, key, *peer);

    // Plain consumers and encrypted producers share each transport's slots.
    auto &next = test_access::RelayAgent_next_relay_request_(agent);
    const ServiceKey stream_service{"capacity", RelayProtocol::Tcp};
    const ServiceKey datagram_service{"capacity", RelayProtocol::Udp};
    auto streams = fill_sessions(owner, stream_service, 750);
    const auto after_streams = next.load();
    require(!test_access::Forwarder_prepare_consumer(owner, stream_service, ""), "Accepted TCP session 751");
    deliver(CtrlCommand::RelayOffer, endpoint_params(RelayProtocol::Tls));
    const auto full = co_await peer->async_receive(500ms);
    require(full.type() == CtrlCommand::RelayReject && full.params->at("uuid") == 11U &&
                full.params->at("reason") == "relay capacity reached" && next.load() == after_streams,
            "Full TCP worker admitted TLS or consumed a request ID");

    auto datagrams = fill_sessions(udp, datagram_service, 250);
    streams.pop_back();
    require(test_access::Forwarder_prepare_consumer(owner, stream_service, "").has_value(),
            "Full UDP worker blocked reuse of a TCP slot");
    const auto after_datagrams = next.load();
    require(!test_access::Forwarder_prepare_consumer(udp, datagram_service, ""), "Accepted UDP session 251");
    deliver(CtrlCommand::RelayOffer, endpoint_params(RelayProtocol::Dtls));
    const auto udp_full = co_await peer->async_receive(500ms);
    require(udp_full.type() == CtrlCommand::RelayReject && udp_full.params->at("reason") == "relay capacity reached"
                && next.load() == after_datagrams, "Full UDP worker admitted DTLS or consumed a request ID");
    datagrams.clear();
    streams.clear();
    co_await asio::co_spawn(transfer, verify_drained(owner), asio::use_awaitable);

    // A later well-formed offer still creates a producer and uses its normal rejection cleanup.
    auto valid = endpoint_params(RelayProtocol::Tcp);
    valid["uuid"] = 99U;
    deliver(CtrlCommand::RelayOffer, std::move(valid));
    const auto rejected = co_await peer->async_receive(3s);
    require(rejected.type() == CtrlCommand::RelayReject && rejected.params->at("uuid") == 99U &&
                !rejected.params->contains("request_id") &&
                !rejected.params->at("reason").get<std::string>().starts_with("invalid relay.offer:"),
            "A malformed message prevented later valid producer handling");
    co_await asio::co_spawn(transfer, verify_drained(owner), asio::use_awaitable);
    co_await asio::co_spawn(transfer, [&owner, &channel]() -> asio::awaitable<void> {
        auto &generation = test_access::Forwarder_generation_(owner);
        const auto params = endpoint_params(RelayProtocol::Tcp);
        const ServerRoute old{channel, "node", 1};
        const ServerRoute current{channel, "node", 2};
        const ServerRoute other{channel, "other", 2};
        generation = 1;
        owner.relay_message(old, CtrlCommand::RelayOffer, RelayProtocol::Tcp, params);
        owner.control_disconnected(1);
        generation = 2;
        for (const auto &route : {current, other, current})
        {
            owner.relay_message(route, CtrlCommand::RelayOffer, RelayProtocol::Tcp, params);
        }
        require(test_access::Forwarder_endpoints_(owner).size() == 3, "UUID reuse collided or duplicate offer started");
        owner.control_disconnected(1);
        for (const auto &route : {old, other, other})
        {
            owner.relay_message(route, CtrlCommand::RelayClosed, RelayProtocol::Tcp, params);
        }
        owner.relay_message(current, CtrlCommand::RelayClosed, RelayProtocol::Tls, params);
        unsigned live = 0;
        for (auto &[id, relay] : test_access::Forwarder_relays_(owner))
        {
            if (test_access::AgentSession_reason(*relay).empty())
            {
                ++live;
                const auto key = std::tuple{current.generation, std::string_view(current.node), std::uint64_t{11}};
                require(relay->endpoint_key() == key, "Wrong endpoint closed");
            }
        }
        require(live == 1 && generation == 2, "Stale disconnect or wrong protocol closed the new session");
        owner.stop();
        co_return;
    }, asio::use_awaitable);
    next.store(UINT64_MAX);
    require(agent.allocate_relay_request() == UINT64_MAX, "Lost last valid relay request");
    try
    {
        agent.allocate_relay_request();
        throw std::runtime_error("Exhausted relay request sequence wrapped to a previous ID");
    }
    catch (const std::overflow_error &)
    {
    }
    asio::post(udp.executor(), [&udp] { udp.stop(); });
    channel->disconnect();
    peer->disconnect();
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
        verify_location_updates(client);
        verify_shared_node_address(client, false);
        verify_shared_node_address(client, true);
        asio::io_context control(1);
        asio::io_context transfer(1);
        asio::io_context udp_io(1);
        // Reserve a non-listening TCP port so valid offers fail attachment deterministically.
        tcp::socket unavailable(transfer);
        unavailable.open(tcp::v4());
        unavailable.bind({asio::ip::address_v4::loopback(), 0});
        AgentConfig config;
        config.forwards.push_back({service_name(RelayProtocol::Tcp), "127.0.0.1", 0, RelayProtocol::Tcp});
        config.business_ca_file = test_data::directory() / "tls_channel_test_client_ca.pem";
        for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp, RelayProtocol::Dtls})
        {
            config.services.push_back({service_name(protocol), "127.0.0.1", unavailable.local_endpoint().port(), protocol});
        }
        RelayAgent agent(control, transfer, udp_io, client, std::move(config));
        auto result = asio::co_spawn(control, exercise(agent, control, transfer, server, client), asio::use_future);
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (result.wait_for(0ms) != std::future_status::ready)
        {
            require(std::chrono::steady_clock::now() < deadline, "Malformed-message regression did not drain");
            control.restart();
            control.poll();
            transfer.restart();
            transfer.poll();
            udp_io.restart();
            udp_io.poll();
        }
        result.get();
        transfer.restart();
        transfer.run();
        udp_io.restart();
        udp_io.run();
        control.restart();
        control.run();
        std::cout << "[PASS] Malformed relay messages reject/cancel promptly and drain without stopping transfer_io\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
