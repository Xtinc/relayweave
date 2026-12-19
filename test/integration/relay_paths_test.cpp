#include "node_address_fixture.h"
#include "stream_attach.h"
#include "tls_channel.h"
#include "test_data.h"
#include "node_fixture.h"
#include "relay_agent.h"
#include "agent_control.h"
#include "agent_routing.h"
#include "routing_fixture.h"
#include "forwarder.h"
#include "xfr_channel.h"
#include <asio/experimental/awaitable_operators.hpp>
#include <array>
#include <future>
#include <iostream>
#include <set>

// Compile-time fixture access only: seed the existing LRU so full Agent paths do not require raw ICMP.
#include "member_access.h"
TEST_MEMBER(RelayAgent, control_)
TEST_MEMBER(RelayAgent, routing_)
TEST_MEMBER(RelayAgent, transfer_executor_)
TEST_MEMBER(RelayAgent, forwarder_)
TEST_MEMBER(AgentControl, service_locations_)
TEST_MEMBER(RelayAgent, connection_)
TEST_MEMBER(ProbeSet, refreshing_)
TEST_MEMBER(ProbeSet, revision_)
TEST_MEMBER(ProbeSet, applied_revision_)
TEST_MEMBER(AgentRouting, path_cache_)
TEST_MEMBER(AgentRouting, snapshot_)
TEST_MEMBER(RelayNode, config_)
TEST_MEMBER(RelayNode, datagram_mgr_)
TEST_MEMBER(RelayNode, tcp_pipeline_)
TEST_MEMBER(RelayNode, relay_sessions_)
TEST_MEMBER(StreamPipeline, remote_pairs_)
TEST_MEMBER(DatagramMgr, socket_)

namespace
{
struct RelayAgentTestAccess
{
    static AgentControl &control(RelayAgent &agent)
    {
        return test_access::RelayAgent_control_(agent);
    }
    static AgentRouting &routing(RelayAgent &agent)
    {
        return test_access::RelayAgent_routing_(agent);
    }
    static NodeConnection &connection(RelayAgent &agent)
    {
        return test_access::RelayAgent_connection_(agent);
    }
    static asio::awaitable<void> select_cached_path(RelayAgent &agent, asio::io_context &io, ServiceKey service,
                                                    std::uint64_t epoch, std::vector<std::string> path)
    {
        for (unsigned attempt = 0; attempt < 200; ++attempt)
        {
            const auto &locations = test_access::AgentControl_service_locations_(control(agent));
            const auto destination = locations.find(service);
            auto &route = routing(agent);
            const auto &probes = test_access::AgentRouting_probes_(route);
            // A pending DNS/ICMP rebuild replaces the fixture's address map when it resumes.
            const bool settled = !test_access::ProbeSet_refreshing_(probes) &&
                test_access::ProbeSet_applied_revision_(probes) == test_access::ProbeSet_revision_(probes) &&
                !route.request_pending(AgentRouting::Clock::now());
            if (settled && route.epoch() == epoch && destination != locations.end() && destination->second.node == path.back())
            {
                auto &snapshot = test_access::AgentRouting_snapshot_(route);
                const auto now = AgentRouting::Clock::now();
                snapshot.created = now;
                for (auto &[id, node] : snapshot.nodes)
                {
                    node.outgoing.clear();
                    node.report_age = std::chrono::milliseconds(0);
                }
                for (std::size_t index = 1; index < path.size(); ++index)
                {
                    snapshot.nodes.at(path[index - 1]).outgoing[path[index]] =
                        {{1.0, 1.0, true}, std::chrono::milliseconds(0)};
                }
                const std::vector<RouteGraph::Entry> entries{{path.front(), 1.0}};
                test_routing::set_measurements(route, io, entries);
                test_access::AgentRouting_path_cache_(route).put(path.back(), path, now);
                if (route.select_path(service, destination->second.node, {}) != path)
                {
                    throw std::runtime_error("Valid measured path missed the automatic cache");
                }
                // Sync service availability on transfer_io before the application connects.
                co_await asio::co_spawn(test_access::RelayAgent_transfer_executor_(agent),
                    [forwarder = test_access::RelayAgent_forwarder_(agent).get(), service, node = path.back()]()
                        -> asio::awaitable<void> {
                        forwarder->set_service(service, node);
                        co_return;
                    }, asio::use_awaitable);
                co_return;
            }
            asio::steady_timer timer(co_await asio::this_coro::executor, std::chrono::milliseconds(20));
            co_await timer.async_wait(asio::use_awaitable);
        }
        throw std::runtime_error("Consumer Agent service/topology did not become ready");
    }
    static asio::awaitable<void> select_configured_path(RelayAgent &agent, asio::io_context &io, ServiceKey service,
                                                         std::uint64_t epoch, std::vector<std::string> path)
    {
        co_await select_cached_path(agent, io, service, epoch, path);
        auto &route = routing(agent);
        test_access::AgentRouting_path_cache_(route).put(path.back(), {path.back()});
        if (route.select_path(service, path.back(), path) != path)
        {
            throw std::runtime_error("Configured path was overridden by the automatic cache");
        }
    }

    static asio::awaitable<void> verify_primary_routing(RelayAgent &agent, asio::io_context &io, std::uint64_t epoch)
    {
        const ServiceKey service{"auto-tcp", RelayProtocol::Tcp};
        co_await select_cached_path(agent, io, service, epoch, {"a", "b", "master"});
        const auto &primary = connection(agent);
        if (!primary.ready()) throw std::runtime_error("Primary is not ready");
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        for (unsigned i = 0; i < 10; ++i)
        {
            const auto selected = co_await agent.select_relay(service, "master", deadline);
            if (selected.server.channel.lock() != primary.route().channel.lock())
            {
                throw std::runtime_error("Routed selections did not retain the sole primary control");
            }
            if (selected.server.node != "a" || selected.path != std::vector<std::string>{"a", "b", "master"})
            {
                throw std::runtime_error("Synthetic routing path changed during selection: " + selected.server.node);
            }
        }
        bool timed_out = false;
        try { co_await agent.select_relay(service, "master", std::chrono::steady_clock::now()); }
        catch (const std::runtime_error &) { timed_out = true; }
        if (!timed_out) throw std::runtime_error("Selection accepted an expired deadline");
    }

};

using namespace std::chrono_literals;
using tcp = asio::ip::tcp;
using udp = asio::ip::udp;

void require(bool condition, std::string reason)
{
    if (!condition)
    {
        throw std::runtime_error(std::move(reason));
    }
}

asio::awaitable<void> pause(std::chrono::milliseconds duration)
{
    asio::steady_timer timer(co_await asio::this_coro::executor, duration);
    co_await timer.async_wait(asio::use_awaitable);
}

std::uint16_t tcp_port(asio::io_context &io)
{
    tcp::acceptor socket(io, {asio::ip::address_v4::loopback(), 0});
    return socket.local_endpoint().port();
}

std::uint16_t udp_port(asio::io_context &io)
{
    udp::socket socket(io, {asio::ip::address_v4::loopback(), 0});
    return socket.local_endpoint().port();
}

asio::awaitable<std::shared_ptr<TLSChannel>> connect_control(asio::ssl::context &ssl, const NodeConfig &config)
{
    tcp::socket socket(co_await asio::this_coro::executor);
    co_await socket.async_connect({asio::ip::make_address(config.control.address), config.control.port},
                                 asio::cancel_after(2s, asio::use_awaitable));
    auto channel = std::make_shared<TLSChannel>(std::move(socket), ssl, TLSChannelRole::C);
    co_await channel->start("localhost");
    co_return channel;
}

asio::awaitable<CtrlMessage> receive(const std::shared_ptr<TLSChannel> &channel, CtrlCommand command)
{
    try
    {
        auto message = co_await channel->async_receive(4s);
        require(message.type() == command, "Expected " + std::string(ctrl_command_name(command)) + ", got " + message.command +
                " " + config::message_params(message).dump());
        co_return message;
    }
    catch (const std::exception &error)
    {
        throw std::runtime_error("Receive " + std::string(ctrl_command_name(command)) + ": " + error.what());
    }
}

asio::awaitable<tcp::socket> attach_tcp(const std::shared_ptr<TLSChannel> &control, const njson &endpoint, const NodeConfig &node, int role)
{
    tcp::socket socket(co_await asio::this_coro::executor);
    co_await socket.async_connect({asio::ip::make_address(node.control.address), config::message_data_port(endpoint)},
        asio::cancel_after(1s, asio::use_awaitable));
    co_await attach_stream_control(socket, control, {role,
        endpoint.at("uuid").get<std::uint64_t>(), endpoint.at("ticket").get<std::uint64_t>()},
        endpoint.at("node_id").get<std::string>());
    co_return socket;
}

// Query through one entry Node so endpoint reports also exercise cluster forwarding.
asio::awaitable<void> verify_flow_reports(const std::shared_ptr<TLSChannel> &monitor,
                                         const std::string &entry, const std::string &exit,
                                         std::uint64_t epoch, std::uint64_t flow_id,
                                         std::uint64_t request, RelayProtocol protocol,
                                         const std::vector<std::string> &path, bool active)
{
    monitor->send(CtrlMessage(CtrlCommand::ServerCluster, njson{{"request_id", request}}));
    std::set<std::string> received;
    while (received.size() < 2)
    {
        const auto message = co_await monitor->async_receive(4s);
        const auto &params = config::message_params(message);
        if (message.type() != CtrlCommand::ServerStatusReported || params.at("request_id") != request)
        {
            continue;
        }
        const auto node = params.at("node_id").get<std::string>();
        if (node != entry && node != exit)
        {
            continue;
        }
        received.insert(node);
        std::size_t found = 0;
        for (const auto &relay : params.at("relays"))
        {
            if (relay.at("mode") != "multi" || relay.at("epoch") != epoch || relay.at("flow_id") != flow_id)
            {
                continue;
            }
            ++found;
            require(relay.at("protocol") == std::string(relay_protocol_name(protocol)) &&
                    relay.at("role") == (node == entry ? "ingress" : "egress") &&
                    !relay.at("agent_peer").get<std::string>().empty() && !relay.contains("ticket"),
                    "Invalid public Flow endpoint metadata");
            if (node == entry)
            {
                require(relay.at("path") == path, "Flow report changed its committed Node path");
            }
        }
        require(found == (active ? 1U : 0U), active ? "Ready Flow missing from report" : "Inactive Flow leaked into report");
    }
}

// Verify the installed Node path, so a silently ignored listener configuration cannot pass via direct access.
asio::awaitable<void> verify_configured_flow(const std::shared_ptr<TLSChannel> &monitor, RelayProtocol protocol)
{
    monitor->send(CtrlMessage(CtrlCommand::ServerCluster, njson{{"request_id", 880}}));
    for (;;)
    {
        const auto message = co_await monitor->async_receive(4s);
        const auto &params = config::message_params(message);
        if (message.type() != CtrlCommand::ServerStatusReported || params.at("request_id") != 880 ||
            params.at("node_id") != "a")
        {
            continue;
        }
        for (const auto &relay : params.at("relays"))
        {
            if (relay.at("service") == "auto-" + std::string(relay_protocol_name(protocol)) &&
                relay.at("protocol") == std::string(relay_protocol_name(protocol)) && relay.at("mode") == "multi")
            {
                require(relay.at("path") == std::vector<std::string>({"a", "b", "master"}),
                        "Configured listener path was not installed on Nodes");
                co_return;
            }
        }
        throw std::runtime_error("Configured listener did not establish the expected multi-Node Flow");
    }
}

// Exhaust the configured service-side bucket through real sockets, then cancel during its next wait.
asio::awaitable<void> cancel_during_stream_limit(const std::shared_ptr<TLSChannel> &consumer,
                                                const std::shared_ptr<TLSChannel> &producer,
                                                const NodeConfig &entry, const NodeConfig &exit, std::uint64_t epoch)
{
    consumer->send(CtrlMessage(CtrlCommand::RelayOpen,
        njson{{"request_id", 144}, {"service", "manual-tcp"}, {"protocol", "tcp"},
              {"epoch", epoch}, {"path", {"a", "b", "c"}}}));
    const auto opened = co_await receive(consumer, CtrlCommand::RelayOpened);
    const auto offer = co_await receive(producer, CtrlCommand::RelayOffer);
    auto from = co_await attach_tcp(consumer, *opened.params, entry, RelayAttach::Consumer);
    auto to = co_await attach_tcp(producer, *offer.params, exit, RelayAttach::Producer);
    co_await receive(consumer, CtrlCommand::RelayReady);
    co_await receive(producer, CtrlCommand::RelayReady);
    BytesBuf payload(exit.tcp.traffic.tx_burst_bytes, 0xa5), received(payload.size());
    co_await asio::async_write(from, asio::buffer(payload), asio::use_awaitable);
    co_await asio::async_read(to, asio::buffer(received), asio::cancel_after(1s, asio::use_awaitable));
    require(received == payload, "Initial rate-limit burst changed");
    co_await asio::async_write(from, asio::buffer(payload), asio::use_awaitable);
    const auto [waiting, bytes] = co_await to.async_read_some(asio::buffer(received),
        asio::cancel_after(50ms, use_nothrow_awaitable));
    require(waiting == asio::error::operation_aborted && bytes == 0, "Second burst did not wait for rate limit");
    consumer->send(CtrlMessage(CtrlCommand::RelayCancel,
        njson{{"uuid", opened.params->at("uuid")}, {"reason", "cancel during stream limit"}}));
    const auto closed = co_await receive(consumer, CtrlCommand::RelayClosed);
    require(closed.params->at("reason") == "cancel during stream limit", "Rate-wait cancellation reason lost");
    co_await receive(producer, CtrlCommand::RelayClosed);
    const auto [error, size] = co_await to.async_read_some(asio::buffer(received),
        asio::cancel_after(1s, use_nothrow_awaitable));
    require((error == asio::error::eof || error == asio::error::connection_reset) && size == 0,
            "Rate-wait cancellation retained a socket or sent queued data");
}

// A real Agent/Node data handshake. Ownership of all data sockets remains in this coroutine.
asio::awaitable<void> exercise(const std::shared_ptr<TLSChannel> &consumer, const std::shared_ptr<TLSChannel> &producer,
                               asio::ssl::context &ssl, const NodeConfig &entry, const NodeConfig &exit,
                               std::uint64_t epoch, std::uint64_t request, RelayProtocol protocol,
                               const std::vector<std::string> &path, bool bad_ticket = false, std::string_view service_name = {},
                               std::array<std::uint64_t, 2> *wire_bytes = nullptr)
{
    const auto service = service_name.empty() ? "manual-" + std::string(relay_protocol_name(protocol)) : std::string(service_name);
    consumer->send(CtrlMessage(CtrlCommand::RelayOpen,
        njson{{"request_id", request}, {"service", service}, {"protocol", relay_protocol_name(protocol)},
              {"epoch", epoch}, {"path", path}}));
    const auto opened = co_await receive(consumer, CtrlCommand::RelayOpened);
    const auto offer = co_await receive(producer, CtrlCommand::RelayOffer);
    const auto &first = *opened.params;
    const auto &last = *offer.params;
    auto monitor = co_await connect_control(ssl, entry);
    co_await verify_flow_reports(monitor, path.front(), path.back(), epoch,
                                first.at("flow_id").get<std::uint64_t>(), 1, protocol, path, false);
    require(first.at("flow_id") == last.at("flow_id") && first.at("epoch") == epoch,
            "Flow identity lost across endpoint notifications");
    for (const auto *descriptor : {&first, &last})
    {
        require(descriptor->contains("session_id") == (protocol == RelayProtocol::Udp),
                "Attachment session ID presence does not match its transport");
        require(!descriptor->contains("tls_framing"),
                "Attachment TLS framing presence does not match its transport");
        if (protocol == RelayProtocol::Udp)
        {
            require(descriptor->at("session_id").get<std::uint64_t>() != 0, "UDP attachment has a zero session ID");
        }
    }
    require(NodeAddress::from_params(first, "first") == entry.cluster.network_ports &&
            NodeAddress::from_params(last, "last") == exit.cluster.network_ports &&
            first.at("node_id") == entry.cluster.node_id && last.at("node_id") == exit.cluster.node_id,
            "Relay did not publish the actual data endpoint");
    require(!first.contains("service") && !first.contains("protocol") &&
            !first.contains("agent_session_id") && !last.contains("agent_session_id") &&
            !first.contains("source") && !last.contains("source") &&
            !first.contains("consumer_session_id") && !last.contains("consumer_session_id") &&
            !first.contains("budget_ms") && !last.contains("budget_ms") &&
            !first.contains("path") && !last.contains("path") && !last.contains("request_id"),
            "Internal route fields leaked to Agent");
    const auto expected_entry_port = protocol == RelayProtocol::Tcp ? entry.tcp.port :
        protocol == RelayProtocol::Tls ? entry.tcp.port : entry.datagram.port;
    const auto expected_exit_port = protocol == RelayProtocol::Tcp ? exit.tcp.port :
        protocol == RelayProtocol::Tls ? exit.tcp.port : exit.datagram.port;
    require(first.at("data_port") == expected_entry_port && last.at("data_port") == expected_exit_port &&
            expected_entry_port != expected_exit_port && expected_entry_port != entry.control.port,
            "Data/control endpoints were confused");
    const auto executor = co_await asio::this_coro::executor;
    std::vector<tcp::socket> streams;
    asio::ssl::context business_ssl(asio::ssl::context::tls);
    configure_tls_rpk(business_ssl, ssl);
    std::vector<TLSStream> tls_streams;
    std::vector<udp::socket> datagrams;
    for (int role : {RelayAttach::Consumer, RelayAttach::Producer})
    {
        const auto &descriptor = role == RelayAttach::Consumer ? first : last;
        const auto &settings = role == RelayAttach::Consumer ? entry : exit;
        const auto ticket = descriptor.at("ticket").get<std::uint64_t>() ^ (bad_ticket && role == RelayAttach::Consumer ? 1 : 0);
        auto attachment = RelayAttach::to_msg({role, descriptor.at("uuid").get<std::uint64_t>(), ticket});
        const auto frame = WireMessage::pack(std::move(attachment));
        if (protocol == RelayProtocol::Udp)
        {
            datagrams.emplace_back(executor, udp::v4());
            datagrams.back().connect({asio::ip::make_address(settings.control.address), config::message_data_port(descriptor)});
            co_await datagrams.back().async_send(asio::buffer(frame), asio::use_awaitable);
            // Repeated attach must never replace the bound source endpoint.
            udp::socket duplicate(executor, udp::v4());
            duplicate.connect(datagrams.back().remote_endpoint());
            co_await duplicate.async_send(asio::buffer(frame), asio::use_awaitable);
            if (bad_ticket)
            {
                const auto header = DatagramHeader::encode(descriptor.at("session_id").get<std::uint64_t>());
                const std::array<std::uint8_t, 3> payload{1, 2, 3};
                const std::array buffers{asio::buffer(header), asio::buffer(payload)};
                co_await datagrams.back().async_send(buffers, asio::use_awaitable);
            }
        }
        else
        {
            tcp::socket socket(executor);
            co_await socket.async_connect({asio::ip::make_address(settings.control.address), config::message_data_port(descriptor)},
                                         asio::cancel_after(1s, asio::use_awaitable));
            co_await attach_stream_control(socket, role == RelayAttach::Consumer ? consumer : producer,
                {role, descriptor.at("uuid").get<std::uint64_t>(), ticket}, settings.cluster.node_id);
            if (protocol == RelayProtocol::Tls)
            {
                tls_streams.emplace_back(std::move(socket), business_ssl);
            }
            else
            {
                streams.push_back(std::move(socket));
            }
        }
    }

    if (bad_ticket)
    {
        const auto error = co_await receive(consumer, CtrlCommand::RelayError);
        require(error.params->at("request_id") == request &&
                error.params->at("stage") == "prepare" &&
                error.params->at("reason") == "relay establishment timed out",
                "Wrong ticket passed the readiness barrier: " + error.params->dump());
        co_await receive(producer, CtrlCommand::RelayClosed);
        if (protocol == RelayProtocol::Udp)
        {
            require(datagrams.back().available() == 0, "UDP business data passed an incomplete readiness barrier");
        }
        co_await monitor->async_disconnect();
        co_return;
    }
    const auto consumer_ready = co_await receive(consumer, CtrlCommand::RelayReady);
    const auto producer_ready = co_await receive(producer, CtrlCommand::RelayReady);
    require(*consumer_ready.params == njson{{"node_id", first.at("node_id")}, {"uuid", first.at("uuid")}} &&
            *producer_ready.params == njson{{"node_id", last.at("node_id")}, {"uuid", last.at("uuid")}},
            "Ready notification included unrelated fields");
    if (protocol == RelayProtocol::Tls)
    {
        co_await await_transfers(
            tls_streams[0].async_handshake(asio::ssl::stream_base::client, asio::use_awaitable),
            tls_streams[1].async_handshake(asio::ssl::stream_base::server, asio::use_awaitable));
    }
    else if (protocol == RelayProtocol::Tcp)
    {
        const std::array<std::uint8_t, 3> early{1, 2, 3};
        for (auto &socket : streams)
        {
            co_await asio::async_write(socket, asio::buffer(early), asio::use_awaitable);
        }
    }
    co_await verify_flow_reports(monitor, path.front(), path.back(), epoch,
                                first.at("flow_id").get<std::uint64_t>(), 2, protocol, path, true);
    const std::array<std::uint8_t, 3> expected{1, 2, 3};
    if (protocol == RelayProtocol::Udp)
    {
        require(first.at("session_id") != last.at("session_id"), "UDP endpoints share a session ID");
        for (std::size_t side = 0; side < 2; ++side)
        {
            const auto &descriptor = side == 0 ? first : last;
            const auto header = DatagramHeader::encode(descriptor.at("session_id").get<std::uint64_t>());
            const std::array buffers{asio::buffer(header), asio::buffer(expected)};
            co_await datagrams[side].async_send(buffers, asio::use_awaitable);
            std::array<std::uint8_t, 32> data;
            const auto [receive_error, n] = co_await datagrams[1 - side].async_receive(asio::buffer(data),
                asio::cancel_after(1s, use_nothrow_awaitable));
            require(!receive_error, service + " UDP payload side=" + std::to_string(side) + ": " + receive_error.message());
            const auto other_header = DatagramHeader::encode((side == 0 ? last : first).at("session_id").get<std::uint64_t>());
            require(n == other_header.size() + expected.size() &&
                std::equal(other_header.begin(), other_header.end(), data.begin()) &&
                std::equal(expected.begin(), expected.end(), data.begin() + other_header.size()),
                "UDP path changed payload, direction or local session");
            udp::socket wrong_source(executor, udp::v4());
            wrong_source.connect(datagrams[side].remote_endpoint());
            co_await wrong_source.async_send(buffers, asio::use_awaitable);
            BytesBuf payload(LnkFrameHeader::maximum_payload + 1, 0x5a);
            const std::array<asio::const_buffer, 2> oversized{asio::buffer(header), asio::buffer(payload)};
            co_await datagrams[side].async_send(oversized, asio::use_awaitable);
            payload.pop_back();
            const std::array<asio::const_buffer, 2> maximum{asio::buffer(header), asio::buffer(payload)};
            co_await datagrams[side].async_send(maximum, asio::use_awaitable);
            BytesBuf maximum_received(other_header.size() + payload.size() + 1);
            const auto [maximum_error, maximum_size] = co_await datagrams[1 - side].async_receive(asio::buffer(maximum_received),
                asio::cancel_after(1s, use_nothrow_awaitable));
            require(!maximum_error, service + " UDP maximum payload side=" + std::to_string(side) + ": " + maximum_error.message());
            require(maximum_size == other_header.size() + payload.size() &&
                std::equal(payload.begin(), payload.end(), maximum_received.begin() + other_header.size()),
                "UDP maximum payload failed, or a wrong-source/oversized datagram passed");
            co_await datagrams[side].async_send(asio::buffer(header), asio::use_awaitable);
            const auto [empty_error, empty_size] = co_await datagrams[1 - side].async_receive(asio::buffer(data),
                asio::cancel_after(1s, use_nothrow_awaitable));
            require(!empty_error, service + " UDP empty payload side=" + std::to_string(side) + ": " + empty_error.message());
            require(empty_size == other_header.size(), "Empty UDP payload was lost");
        }
        consumer->send(CtrlMessage(CtrlCommand::RelayCancel, njson{{"uuid", first.at("uuid")}}));
    }
    else
    {
        auto transfer = [&]<typename Stream>(Stream &left, Stream &right) -> asio::awaitable<void> {
            std::array<std::uint8_t, 3> data;
            if (protocol == RelayProtocol::Tcp)
            {
                // The bytes sent before readiness stayed at their sockets until both endpoints were ready.
                co_await asio::async_read(left, asio::buffer(data), asio::cancel_after(1s, asio::use_awaitable));
                require(data == expected, "Reverse pre-ready bytes were lost");
                co_await asio::async_read(right, asio::buffer(data), asio::cancel_after(1s, asio::use_awaitable));
                require(data == expected, "Forward pre-ready bytes were lost");
            }
            BytesBuf payload(8193);
            for (std::size_t i = 0; i < payload.size(); ++i)
            {
                payload[i] = static_cast<std::uint8_t>(i);
            }
            if (protocol == RelayProtocol::Tcp && request == 10 + static_cast<unsigned>(RelayProtocol::Tcp))
            {
                co_await pause(std::chrono::duration_cast<std::chrono::milliseconds>(entry.tcp.setup_timeout) + 100ms);
            }
            const auto started = std::chrono::steady_clock::now();
            co_await asio::async_write(left, asio::buffer(payload), asio::use_awaitable);
            BytesBuf received(payload.size());
            co_await asio::async_read(right, asio::buffer(received), asio::cancel_after(1s, asio::use_awaitable));
            require(received == payload, "Multi-frame stream payload changed");
            require(std::chrono::steady_clock::now() - started >= 400ms,
                    "Service endpoint did not enforce its configured stream rate limit");
            left.lowest_layer().shutdown(tcp::socket::shutdown_send);
            const auto [eof, n] = co_await right.async_read_some(asio::buffer(data),
                asio::cancel_after(1s, use_nothrow_awaitable));
            require(eof == asio::error::eof || eof == asio::ssl::error::stream_truncated,
                    "FIN did not half-close the destination socket");
            co_await asio::async_write(right, asio::buffer(expected), asio::use_awaitable);
            co_await asio::async_read(left, asio::buffer(data), asio::cancel_after(1s, asio::use_awaitable));
            require(data == expected, "FIN closed the opposite business direction");
            right.lowest_layer().shutdown(tcp::socket::shutdown_send);
            const auto [final_eof, final_size] = co_await left.async_read_some(asio::buffer(data),
                asio::cancel_after(1s, use_nothrow_awaitable));
            require(final_eof == asio::error::eof || final_eof == asio::ssl::error::stream_truncated,
                    "Reverse FIN was lost during cleanup");
        };
        if (protocol == RelayProtocol::Tls)
        {
            auto &left = tls_streams[0];
            auto &right = tls_streams[1];
            BytesBuf payload(8193);
            for (std::size_t i = 0; i < payload.size(); ++i)
            {
                payload[i] = static_cast<std::uint8_t>(i);
            }
            const auto started = std::chrono::steady_clock::now();
            const auto payload_header = encode_tls_data_size(payload.size());
            const std::array<asio::const_buffer, 2> payload_buffers{asio::buffer(payload_header), asio::buffer(payload)};
            co_await asio::async_write(left, payload_buffers, asio::use_awaitable);
            const std::array<std::uint8_t, 4> fin{};
            co_await asio::async_write(left, asio::buffer(fin), asio::use_awaitable);
            BytesBuf received(tls_data_maximum_payload);
            std::array<std::uint8_t, 4> header{};
            co_await asio::async_read(right, asio::buffer(header), asio::use_awaitable);
            const auto size = decode_tls_data_size(header);
            require(size == payload.size(), "TLS DATA length changed before FIN");
            co_await asio::async_read(right, asio::buffer(received.data(), size), asio::use_awaitable);
            require(std::equal(payload.begin(), payload.end(), received.begin()), "TLS DATA changed before FIN");
            require(std::chrono::steady_clock::now() - started >= 400ms,
                    "TLS endpoint did not enforce its configured stream rate limit");
            co_await asio::async_read(right, asio::buffer(header), asio::use_awaitable);
            require(decode_tls_data_size(header) == 0, "TLS business FIN was lost");
            const BytesBuf reply(expected.begin(), expected.end());
            const auto reply_header = encode_tls_data_size(reply.size());
            const std::array<asio::const_buffer, 2> reply_buffers{asio::buffer(reply_header), asio::buffer(reply)};
            co_await asio::async_write(right, reply_buffers, asio::use_awaitable);
            co_await asio::async_write(right, asio::buffer(fin), asio::use_awaitable);
            std::size_t total = 0;
            for (;;)
            {
                co_await asio::async_read(left, asio::buffer(header), asio::use_awaitable);
                const auto count = decode_tls_data_size(header);
                if (count == 0)
                {
                    break;
                }
                co_await asio::async_read(left, asio::buffer(received.data(), count), asio::use_awaitable);
                require(total + count <= reply.size() &&
                        std::equal(received.begin(), received.begin() + count, reply.begin() + total),
                        "TLS reverse DATA changed after FIN");
                total += count;
            }
            require(total == reply.size(), "TLS FIN truncated the reverse reply");
            co_await await_transfers(left.async_shutdown(asio::use_awaitable), right.async_shutdown(asio::use_awaitable));
            left.next_layer().shutdown(tcp::socket::shutdown_send);
            right.next_layer().shutdown(tcp::socket::shutdown_send);
            if (wire_bytes)
            {
                *wire_bytes = {BIO_number_written(SSL_get_wbio(left.native_handle())),
                               BIO_number_written(SSL_get_wbio(right.native_handle()))};
            }
        }
        else
        {
            co_await transfer(streams[0], streams[1]);
        }
    }
    const auto consumer_closed = co_await receive(consumer, CtrlCommand::RelayClosed);
    const auto producer_closed = co_await receive(producer, CtrlCommand::RelayClosed);
    for (const auto *closed : {&consumer_closed, &producer_closed})
    {
        const auto &p = *closed->params;
        require(p.size() == 4 && p.contains("uuid") && p.contains("node_id") && p.contains("stage") &&
                    p.contains("reason"), "Terminal message leaked setup fields");
    }
    co_await verify_flow_reports(monitor, path.front(), path.back(), epoch,
                                first.at("flow_id").get<std::uint64_t>(), 3, protocol, path, false);
    co_await monitor->async_disconnect();
    if (protocol != RelayProtocol::Udp)
    {
        require(consumer_closed.params->at("reason") == "stream complete" &&
                producer_closed.params->at("reason") == "stream complete",
                "Orderly FIN completion was treated as an error");
    }
}

void integration()
{
    asio::io_context control(1);
    asio::io_context transfer(1);
    asio::io_context udp_io(1);
    asio::io_context data(1);
    asio::io_context client(1);
    asio::io_context agent_control(1);
    asio::io_context agent_transfer(1);
    auto cw = asio::make_work_guard(control);
    auto tw = asio::make_work_guard(transfer);
    auto uw = asio::make_work_guard(udp_io);
    auto dw = asio::make_work_guard(data);
    auto aw = asio::make_work_guard(agent_control);
    auto atw = asio::make_work_guard(agent_transfer);
    auto client_work = asio::make_work_guard(client);
    const auto files = test_data::directory();
    asio::ssl::context server_ssl(asio::ssl::context::tls_server);
    auto sample = make_test_node_config();
    sample.certificate_chain = files / "tls_multinode_test_server.pem";
    sample.server_ca_file = sample.certificate_chain;
    server_ssl.use_certificate_chain_file(sample.certificate_chain.string());
    server_ssl.use_private_key_file(sample.private_key.string(), asio::ssl::context::pem);
    server_ssl.load_verify_file((files / "tls_channel_test_client_ca.pem").string());
    asio::ssl::context client_ssl(asio::ssl::context::tls_client);
    client_ssl.load_verify_file(sample.server_ca_file.string());
    client_ssl.use_certificate_chain_file((files / "tls_channel_test_client.pem").string());
    client_ssl.use_private_key_file((files / "tls_channel_test_client.key").string(), asio::ssl::context::pem);
    const auto cluster_port = tcp_port(control);
    const auto cluster_tcp = tcp_port(data);
    const auto cluster_udp = udp_port(data);
    const std::vector<std::string> names{"master", "a", "b", "c", "d"};
    std::vector<NodeConfig> configs;
    std::vector<std::shared_ptr<RelayNode>> nodes;
    for (std::size_t index = 0; index < names.size(); ++index)
    {
        auto config = make_test_node_config();
        config.certificate_chain = sample.certificate_chain;
        config.server_ca_file = sample.server_ca_file;
        const auto host = "127.0.0." + std::to_string(index + 1);
        config.control.address = host;
        config.control.port = tcp_port(control);
        config.tcp.address = host;
        config.tcp.port = tcp_port(transfer);
        config.datagram.address = host;
        config.datagram.port = udp_port(udp_io);
        if (names[index] == "a")
        {
            config.tcp.setup_timeout = 3s;

            config.datagram.setup_timeout = 8s;
        }
        if (names[index] == "c")
        {
            config.tcp.setup_timeout = 8s;

            config.datagram.setup_timeout = 3s;
            config.tcp.traffic.tx_bytes_per_second = 8192;
            config.tcp.traffic.tx_burst_bytes = 4096;


        }
        config.cluster = {index == 0 ? ClusterConfig::Role::Master : ClusterConfig::Role::Slave,
                          names[index], "127.0.0.1", cluster_port, cluster_tcp, cluster_udp};
        config.cluster.network_ports = test_node_address(host);
        config.channel.disconnect_timeout = 100ms;
        auto node = std::make_shared<RelayNode>(control, transfer, udp_io, data, server_ssl, config);
        node->start();
        // Two parallel boundary checks can queue four full-size datagrams, including rejected inputs.
        // Reserve fixture capacity for this burst so kernel overflow does not mask protocol validation.
        test_access::DatagramMgr_socket_(*test_access::RelayNode_datagram_mgr_(*node)).set_option(
            asio::socket_base::receive_buffer_size(4 * DatagramHeader::maximum_wire_payload));
        nodes.push_back(node);
        configs.push_back(config);
    }
    AgentConfig agent_config;
    agent_config.host = configs[0].control.address;
    agent_config.port = configs[0].control.port;
    agent_config.channel.disconnect_timeout = 100ms;
    agent_config.server_name = "localhost";
    // Windows can take about two seconds to report a refused loopback connection.
    agent_config.relay_open_timeout = 3s;
    tcp::acceptor target(client, {asio::ip::address_v4::loopback(), 0});
    udp::socket udp_target(client, {asio::ip::address_v4::loopback(), 0});
    for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp})
    {
        agent_config.services.push_back({"auto-" + std::string(relay_protocol_name(protocol)), "127.0.0.1",
            protocol == RelayProtocol::Udp ? udp_target.local_endpoint().port() : target.local_endpoint().port(), protocol});
    }
    agent_config.services.push_back({"auto-bad", "127.0.0.1", tcp_port(client), RelayProtocol::Tcp});
    auto agent = std::make_shared<RelayAgent>(agent_control, agent_transfer, client_ssl, agent_config);
    agent->start();
    std::thread c([&] { control.run(); });
    std::thread t([&] { transfer.run(); });
    std::thread u([&] { udp_io.run(); });
    std::thread d([&] { data.run(); });
    std::thread ac([&] { agent_control.run(); });
    std::thread at([&] { agent_transfer.run(); });
    std::thread client_thread([&] { client.run(); });
    std::vector<std::shared_ptr<TLSChannel>> channels;
    std::vector<tcp::socket> live_sockets;
    // Start each late Agent before either of its executors is running.
    asio::io_context late_control(1);
    asio::io_context late_transfer(1);
    std::thread late_control_thread;
    std::thread late_transfer_thread;
    std::shared_ptr<RelayAgent> late_agent;
    const auto start_agent = [&](const AgentConfig &config) {
        late_control.restart();
        late_transfer.restart();
        late_agent = std::make_shared<RelayAgent>(late_control, late_transfer, client_ssl, config);
        auto work = asio::make_work_guard(late_control);
        std::exception_ptr startup;
        try
        {
            late_agent->start();
        }
        catch (...)
        {
            startup = std::current_exception();
        }
        late_control_thread = std::thread([&] { late_control.run(); });
        late_transfer_thread = std::thread([&] { late_transfer.run(); });
        if (startup)
        {
            late_agent->stop();
            std::rethrow_exception(startup);
        }
    };
    const auto stop_agent = [&] {
        if (late_agent)
        {
            late_agent->stop();
            late_control_thread.join();
            late_transfer_thread.join();
            late_agent.reset();
        }
    };
    std::exception_ptr failure;
    try
    {
        auto scenario = [&]() -> asio::awaitable<void> {
            FlowResult warm;
            for (unsigned attempt = 0; attempt < 100; ++attempt)
            {
                warm = co_await asio::co_spawn(control, test_node::open_flow(nodes[0], {"a", "b", "c"}, RelayProtocol::Tcp), asio::use_awaitable);
                if (warm)
                {
                    break;
                }
                co_await pause(20ms);
            }
            require(bool(warm), "Cluster membership did not converge");
            const auto epoch = warm.epoch;
            co_await asio::co_spawn(control, test_node::close_flow(nodes[0], warm.epoch, warm.id), asio::use_awaitable);
            for (const auto &config : configs)
            {
                channels.push_back(co_await connect_control(client_ssl, config));
            }
            for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp})
            {
                channels[3]->send(CtrlMessage(CtrlCommand::ServiceRegister,
                    njson{{"request_id", 4}, {"service", "manual-" + std::string(relay_protocol_name(protocol))},
                          {"protocol", relay_protocol_name(protocol)}}));
                co_await receive(channels[3], CtrlCommand::ServiceOk);
            }
            channels[0]->send(CtrlMessage(CtrlCommand::ServiceLookup,
                njson{{"request_id", 5}, {"service", "manual-tcp"}, {"protocol", "tcp"}}));
            const auto location = co_await receive(channels[0], CtrlCommand::ServiceLocated);
            require(location.params->at("node_id") == "c", "Entry lookup changed service ownership");
            // Flow rejection happens before install(): the requester must still receive the original error.
            for (const auto ingress : {0U, 1U})
            {
                for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp})
                {
                    const std::vector<std::string> path{configs[ingress].cluster.node_id, "missing"};
                    channels[ingress]->send(CtrlMessage(CtrlCommand::RelayOpen,
                        njson{{"request_id", 8}, {"service", "manual-" + std::string(relay_protocol_name(protocol))},
                              {"protocol", relay_protocol_name(protocol)}, {"path", path}, {"epoch", epoch}}));
                    const auto error = co_await receive(channels[ingress], CtrlCommand::RelayError);
                    require(error.params->at("request_id") == 8 && error.params->size() == 4 &&
                            error.params->at("node_id") == configs[ingress].cluster.node_id &&
                            error.params->at("stage") == "open" && error.params->at("reason") == "path node offline" &&
                            !error.params->contains("uuid") && !error.params->contains("flow_id") &&
                            !error.params->contains("ticket") && !error.params->contains("data_port"),
                            "Flow rejection without an endpoint lost its failure reply: " + error.params->dump());
                }
            }
            // Egress rejection can race the ingress notification; either order must close the same request.
            for (const auto &service : {"missing-service", "manual-tcp"})
            {
                channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                    njson{{"request_id", 7}, {"service", service}, {"protocol", "tls"},
                          {"path", {"a", "b", "c"}}, {"epoch", epoch}}));
                auto reply = co_await channels[1]->async_receive(3s);
                if (reply.type() == CtrlCommand::RelayOpened)
                {
                    reply = co_await receive(channels[1], CtrlCommand::RelayError);
                }
                require(reply.type() == CtrlCommand::RelayError && reply.params->at("request_id") == 7 &&
                        reply.params->contains("destination") && reply.params->at("destination") == "c" && reply.params->at("service") == service &&
                        !reply.params->contains("path") && !reply.params->contains("uuid") &&
                        reply.params->at("stage") == "bind" && reply.params->at("reason") ==
                            (std::string_view(service) == "missing-service" ? "service unavailable" : "service protocol mismatch"),
                        "Egress validation did not roll back the request: " + reply.params->dump());
            }
            // Invalid origin and stale epoch fail before any flow or data endpoint is installed.
            auto invalid = njson{{"request_id", 6}, {"service", "manual-tcp"}, {"protocol", "tcp"},
                {"path", {"a", "b", "c"}}, {"epoch", epoch}};
            channels[2]->send(CtrlMessage(CtrlCommand::RelayOpen, invalid));
            co_await receive(channels[2], CtrlCommand::RelayError);
            invalid["epoch"] = epoch + 1;
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen, invalid));
            co_await receive(channels[1], CtrlCommand::RelayError);
            // A single-node Relay and a multi-node endpoint share the first Node's existing listener.
            auto local_producer = co_await connect_control(client_ssl, configs[1]);
            channels.push_back(local_producer);
            local_producer->send(CtrlMessage(CtrlCommand::ServiceRegister,
                njson{{"request_id", 1}, {"service", "coexist-tcp"}, {"protocol", "tcp"}}));
            co_await receive(local_producer, CtrlCommand::ServiceOk);
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                njson{{"request_id", 39}, {"service", "manual-tcp"}, {"protocol", "tcp"},
                      {"path", {"a", "b", "c"}}, {"epoch", epoch}}));
            const auto multi = co_await receive(channels[1], CtrlCommand::RelayOpened);
            co_await receive(channels[3], CtrlCommand::RelayOffer);
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                njson{{"request_id", 38}, {"service", "coexist-tcp"}, {"protocol", "tcp"}}));
            const auto single = co_await receive(channels[1], CtrlCommand::RelayOpened);
            const auto single_offer = co_await receive(local_producer, CtrlCommand::RelayOffer);
            require(!single.params->contains("flow_id") && single.params->at("data_port") == multi.params->at("data_port") &&
                    single.params->at("uuid") != multi.params->at("uuid"), "Single/multi relay dispatch or ID allocation crossed");
            std::vector<tcp::socket> single_sockets;
            for (int role : {RelayAttach::Consumer, RelayAttach::Producer})
            {
                const auto &p = role == RelayAttach::Consumer ? *single.params : *single_offer.params;
                single_sockets.emplace_back(client);
                co_await single_sockets.back().async_connect({asio::ip::make_address(configs[1].control.address),
                    config::message_data_port(p)}, asio::use_awaitable);
                co_await attach_stream_control(single_sockets.back(),
                    role == RelayAttach::Consumer ? channels[1] : local_producer,
                    {role, p.at("uuid").get<std::uint64_t>(), p.at("ticket").get<std::uint64_t>()},
                    p.at("node_id").get<std::string>());
            }
            co_await receive(channels[1], CtrlCommand::RelayReady);
            co_await receive(local_producer, CtrlCommand::RelayReady);
            channels[1]->send(CtrlMessage(CtrlCommand::RelayCancel, njson{{"request_id", 39}, {"reason", "coexist cancellation"}}));
            const auto multi_closed = co_await receive(channels[1], CtrlCommand::RelayError);
            require(multi_closed.params->at("request_id") == 39, "Multi cancel reached the single relay");
            co_await receive(channels[3], CtrlCommand::RelayClosed);
            const std::array<std::uint8_t, 3> bytes{5, 6, 7};
            std::array<std::uint8_t, 3> echoed{};
            co_await asio::async_write(single_sockets.front(), asio::buffer(bytes), asio::use_awaitable);
            co_await asio::async_read(single_sockets.back(), asio::buffer(echoed), asio::cancel_after(1s, asio::use_awaitable));
            require(echoed == bytes, "Multi cancellation interrupted single-node forwarding");
            for (auto &socket : single_sockets)
            {
                socket.close();
            }
            for (const auto &peer : {"c", "master"})
            {
                for (int attempt = 0; attempt < 3; ++attempt)
                {
                    const auto link = co_await asio::co_spawn(control, test_node::ensure_link(nodes[0], "b", peer, RelayProtocol::Udp), asio::use_awaitable);
                    if (link)
                    {
                        break;
                    }
                    require(attempt != 2, "UDP warmup failed");
                }
            }
            for (int attempt = 0; attempt < 3; ++attempt)
            {
                const auto link = co_await asio::co_spawn(control, test_node::ensure_link(nodes[0], "a", "b", RelayProtocol::Udp), asio::use_awaitable);
                if (link)
                {
                    break;
                }
                require(attempt != 2, "UDP ingress warmup failed");
            }
            std::array<std::uint64_t, 2> tls_wire_bytes{};
            for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls})
            {
                co_await exercise(channels[1], channels[3], client_ssl, configs[1], configs[3], epoch,
                                  10 + static_cast<unsigned>(protocol), protocol, {"a", "b", "c"}, false, {}, &tls_wire_bytes);
            }
            auto parallel_consumer = co_await connect_control(client_ssl, configs[1]);
            auto parallel_producer = co_await connect_control(client_ssl, configs[3]);
            channels.push_back(parallel_consumer);
            channels.push_back(parallel_producer);
            parallel_producer->send(CtrlMessage(CtrlCommand::ServiceRegister,
                njson{{"request_id", 1}, {"service", "parallel-udp"}, {"protocol", "udp"}}));
            co_await receive(parallel_producer, CtrlCommand::ServiceOk);
            co_await await_transfers(
                exercise(channels[1], channels[3], client_ssl, configs[1], configs[3], epoch, 12,
                    RelayProtocol::Udp, {"a", "b", "c"}),
                exercise(parallel_consumer, parallel_producer, client_ssl, configs[1], configs[3], epoch, 13,
                    RelayProtocol::Udp, {"a", "b", "c"}, false, "parallel-udp"));
            channels[3]->send(CtrlMessage(CtrlCommand::ServerTraffic, njson{{"request_id", 90}}));
            const auto accounting = co_await receive(channels[3], CtrlCommand::ServerTrafficReported);
            const auto udp_bytes = 3 + LnkFrameHeader::maximum_payload;
            for (const auto &service : accounting.params->at("services"))
            {
                const auto protocol = service.at("protocol").get<std::string>();
                const auto tx = protocol == "udp" ? udp_bytes : protocol == "tcp" ? 8196u : tls_wire_bytes[0];
                const auto rx = protocol == "udp" ? udp_bytes : protocol == "tcp" ? 6u : tls_wire_bytes[1];
                require(service.at("tx_bytes") == tx && service.at("rx_bytes") == rx && service.at("accessors").empty(),
                        "Multi-hop service accounting duplicated bytes or retained a closed accessor: " + service.dump());
            }
            co_await exercise(channels[1], channels[3], client_ssl, configs[1], configs[3], epoch, 20,
                              RelayProtocol::Tcp, {"a", "b", "c"}, true);
            co_await exercise(channels[1], channels[3], client_ssl, configs[1], configs[3], epoch, 21,
                              RelayProtocol::Udp, {"a", "b", "c"}, true);
            // With neither Agent attached, Flow closure must wake and drain the attach tasks.
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                njson{{"request_id", 59}, {"service", "manual-tcp"}, {"protocol", "tcp"},
                      {"epoch", epoch}, {"path", {"a", "b", "c"}}}));
            const auto pending_flow = co_await receive(channels[1], CtrlCommand::RelayOpened);
            co_await receive(channels[3], CtrlCommand::RelayOffer);
            co_await asio::co_spawn(control, test_node::close_flow(nodes[0], epoch, pending_flow.params->at("flow_id").get<std::uint64_t>()), asio::use_awaitable);
            const auto flow_closed = co_await receive(channels[1], CtrlCommand::RelayError);
            require(flow_closed.params->at("request_id") == 59 && flow_closed.params->at("stage") == "flow" &&
                    flow_closed.params->at("reason") == "closed by caller",
                    "Flow monitor did not preserve the close reason or cancel pending attachment");
            const auto tail_closed = co_await receive(channels[3], CtrlCommand::RelayClosed);
            require(tail_closed.params->at("stage") == "flow" && tail_closed.params->at("reason") == "closed by caller",
                    "Tail Flow monitor did not cancel pending attachment");
            // The master must observe its local Flow in both endpoint roles, before or after Ready.
            channels[0]->send(CtrlMessage(CtrlCommand::ServiceRegister,
                njson{{"request_id", 160}, {"service", "master-close-tcp"}, {"protocol", "tcp"}}));
            co_await receive(channels[0], CtrlCommand::ServiceOk);
            for (const bool master_ingress : {true, false})
            {
                const auto entry = master_ingress ? 0U : 1U;
                const auto exit = master_ingress ? 3U : 0U;
                const std::vector<std::string> path{names[entry], "b", names[exit]};
                for (const bool ready : {false, true})
                {
                    const auto request = 161U + 2U * unsigned(master_ingress) + unsigned(ready);
                    channels[entry]->send(CtrlMessage(CtrlCommand::RelayOpen,
                        njson{{"request_id", request}, {"service", master_ingress ? "manual-tcp" : "master-close-tcp"},
                              {"protocol", "tcp"}, {"epoch", epoch}, {"path", path}}));
                    const auto opened = co_await receive(channels[entry], CtrlCommand::RelayOpened);
                    const auto offer = co_await receive(channels[exit], CtrlCommand::RelayOffer);
                    std::vector<tcp::socket> sockets;
                    if (ready)
                    {
                        sockets.push_back(co_await attach_tcp(channels[entry], *opened.params, configs[entry], RelayAttach::Consumer));
                        sockets.push_back(co_await attach_tcp(channels[exit], *offer.params, configs[exit], RelayAttach::Producer));
                        co_await receive(channels[entry], CtrlCommand::RelayReady);
                        co_await receive(channels[exit], CtrlCommand::RelayReady);
                        co_await asio::async_write(sockets[0], asio::buffer(bytes), asio::use_awaitable);
                        co_await asio::async_read(sockets[1], asio::buffer(echoed), asio::cancel_after(1s, asio::use_awaitable));
                        require(echoed == bytes, "Master endpoint did not forward before Flow failure");
                    }
                    const auto id = opened.params->at("flow_id").get<std::uint64_t>();
                    const std::string reason = "master local Flow failed " + std::to_string(request);
                    auto protocol = test_node::links(nodes[0]).protocol().shared_from_this();
                    co_await asio::co_spawn(protocol->executor(), [protocol, id, reason]() -> asio::awaitable<void> {
                        protocol->close_flow(id, reason);
                        co_return;
                    }, asio::use_awaitable);
                    const auto first = co_await receive(channels[entry], ready ? CtrlCommand::RelayClosed : CtrlCommand::RelayError);
                    const auto last = co_await receive(channels[exit], CtrlCommand::RelayClosed);
                    require(first.params->at("reason") == reason && last.params->at("reason") == reason,
                            "Master Flow failure lost its first close cause during peer or task cleanup");
                    const auto deadline = std::chrono::steady_clock::now() + 2s;
                    for (;;)
                    {
                        const auto drained = co_await asio::co_spawn(control, [&nodes, entry, exit]() -> asio::awaitable<bool> {
                            co_return test_access::RelayNode_relay_sessions_(*nodes[entry]).empty() &&
                                      test_access::RelayNode_relay_sessions_(*nodes[exit]).empty();
                        }, asio::use_awaitable);
                        if (drained)
                        {
                            break;
                        }
                        require(std::chrono::steady_clock::now() < deadline, "Master Flow failure retained a session task");
                        co_await pause(1ms);
                    }
                    co_await asio::co_spawn(transfer, [&nodes, entry, exit]() -> asio::awaitable<void> {
                        require(test_access::StreamPipeline_remote_pairs_(*test_access::RelayNode_tcp_pipeline_(*nodes[entry])).empty() &&
                                test_access::StreamPipeline_remote_pairs_(*test_access::RelayNode_tcp_pipeline_(*nodes[exit])).empty(),
                                "Master Flow failure left a data pair after its session drained");
                        co_return;
                    }, asio::use_awaitable);
                    for (auto &socket : sockets)
                    {
                        std::array<char, 1> byte{};
                        const auto [error, size] = co_await socket.async_read_some(asio::buffer(byte),
                            asio::cancel_after(1s, use_nothrow_awaitable));
                        require((error == asio::error::eof || error == asio::error::connection_reset) && size == 0,
                                "Master Flow failure retained an Agent data socket");
                    }
                }
            }
            // Unattached endpoints expire using each Node's own protocol setup timeout.
            // TCP expires at the ingress; TLS and UDP expire at the egress and close the ingress.
            for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp})
            {
                const auto request = 60 + static_cast<unsigned>(protocol);
                const auto started = std::chrono::steady_clock::now();
                channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                    njson{{"request_id", request}, {"service", "manual-" + std::string(relay_protocol_name(protocol))},
                          {"protocol", relay_protocol_name(protocol)}, {"epoch", epoch}, {"path", {"a", "b", "c"}}}));
                co_await receive(channels[1], CtrlCommand::RelayOpened);
                co_await receive(channels[3], CtrlCommand::RelayOffer);
                const auto expired = co_await receive(channels[1], CtrlCommand::RelayError);
                require(expired.params->at("request_id") == request && expired.params->at("stage") == "prepare" &&
                        expired.params->at("reason") == "relay establishment timed out" &&
                        std::chrono::steady_clock::now() - started >= 2s,
                        "Node did not expire its local establishment timeout or propagate peer closure");
                co_await receive(channels[3], CtrlCommand::RelayClosed);
            }
            // Consistent duplicates reuse the endpoint; conflicting parameters do not create another flow.
            auto duplicate = njson{{"request_id", 40}, {"service", "manual-tcp"}, {"protocol", "tcp"},
                {"path", {"a", "b", "c"}}, {"epoch", epoch}};
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen, duplicate));
            const auto original = co_await receive(channels[1], CtrlCommand::RelayOpened);
            co_await receive(channels[3], CtrlCommand::RelayOffer);
            // Saturate admission after installing the original instance: retries must bypass it.
            const auto saved_capacity = co_await asio::co_spawn(control,
                [node = nodes[1]]() -> asio::awaitable<std::size_t> {
                    auto &limit = test_access::RelayNode_config_(*node).tcp.max_relays;
                    const auto saved = limit;
                    limit = 1;
                    co_return saved;
                }, asio::use_awaitable);
            auto extra = duplicate;
            extra["request_id"] = 400;
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen, extra));
            const auto full = co_await receive(channels[1], CtrlCommand::RelayError);
            require(full.params->at("request_id") == 400 && full.params->at("reason") == "relay capacity reached",
                    "New request bypassed the saturated relay quota");
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen, duplicate));
            const auto replay = co_await receive(channels[1], CtrlCommand::RelayOpened);
            require(*replay.params == *original.params, "Duplicate request changed endpoint identity or attachment tickets");
            duplicate["path"] = {"a", "master", "c"};
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen, duplicate));
            const auto conflict = co_await receive(channels[1], CtrlCommand::RelayError);
            require(conflict.params->at("reason") == "relay request conflicts with existing request" &&
                    conflict.params->at("stage") == "validate" && conflict.params->at("request_id") == 40,
                    "Conflicting duplicate changed its error response or reached capacity admission");
            co_await asio::co_spawn(control,
                [node = nodes[1], saved_capacity]() -> asio::awaitable<void> {
                    test_access::RelayNode_config_(*node).tcp.max_relays = saved_capacity;
                    co_return;
                }, asio::use_awaitable);
            channels[1]->send(CtrlMessage(CtrlCommand::RelayCancel,
                njson{{"uuid", original.params->at("uuid")}, {"reason", "test cancellation"}}));
            const auto cancelled = co_await receive(channels[1], CtrlCommand::RelayError);
            require(cancelled.params->at("reason") == "test cancellation", "Cancellation reason lost");
            co_await receive(channels[3], CtrlCommand::RelayClosed);
            co_await exercise(channels[0], channels[3], client_ssl, configs[0], configs[3], epoch, 41,
                              RelayProtocol::Tcp, {"master", "b", "c"});
            co_await exercise(channels[1], channels[3], client_ssl, configs[1], configs[3], epoch, 42,
                              RelayProtocol::Tcp, {"a", "master", "c"});
            co_await cancel_during_stream_limit(channels[1], channels[3], configs[1], configs[3], epoch);
            // Forked flows retain their shared link when one consumer disconnects.
            channels[4]->send(CtrlMessage(CtrlCommand::ServiceRegister,
                njson{{"request_id", 1}, {"service", "fork-tcp"}, {"protocol", "tcp"}}));
            co_await receive(channels[4], CtrlCommand::ServiceOk);
            auto other_consumer = co_await connect_control(client_ssl, configs[1]);
            channels.push_back(other_consumer);
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                njson{{"request_id", 43}, {"service", "manual-tcp"}, {"protocol", "tcp"},
                      {"path", {"a", "b", "c"}}, {"epoch", epoch}}));
            const auto fork1 = co_await receive(channels[1], CtrlCommand::RelayOpened);
            const auto fork1_offer = co_await receive(channels[3], CtrlCommand::RelayOffer);
            other_consumer->send(CtrlMessage(CtrlCommand::RelayOpen,
                njson{{"request_id", 43}, {"service", "fork-tcp"}, {"protocol", "tcp"},
                      {"path", {"a", "b", "d"}}, {"epoch", epoch}}));
            const auto fork2 = co_await receive(other_consumer, CtrlCommand::RelayOpened);
            const auto fork2_offer = co_await receive(channels[4], CtrlCommand::RelayOffer);
            require(fork1.params->at("flow_id") != fork2.params->at("flow_id") &&
                    fork1.params->at("uuid") != fork2.params->at("uuid"), "Sessions or forked flows share identity");
            const auto shared = co_await asio::co_spawn(control, test_node::ensure_link(nodes[0], "a", "b", RelayProtocol::Tcp), asio::use_awaitable);
            require(bool(shared), "Shared link not found");
            auto first_consumer = co_await attach_tcp(channels[1], *fork1.params, configs[1], RelayAttach::Consumer);
            auto first_producer = co_await attach_tcp(channels[3], *fork1_offer.params, configs[3], RelayAttach::Producer);
            auto second_consumer = co_await attach_tcp(other_consumer, *fork2.params, configs[1], RelayAttach::Consumer);
            auto second_producer = co_await attach_tcp(channels[4], *fork2_offer.params, configs[4], RelayAttach::Producer);
            co_await receive(channels[1], CtrlCommand::RelayReady);
            co_await receive(channels[3], CtrlCommand::RelayReady);
            co_await receive(other_consumer, CtrlCommand::RelayReady);
            co_await receive(channels[4], CtrlCommand::RelayReady);
            co_await asio::async_write(second_consumer, asio::buffer(bytes), asio::use_awaitable);
            co_await asio::async_read(second_producer, asio::buffer(echoed), asio::cancel_after(1s, asio::use_awaitable));
            require(echoed == bytes, "Forked active flow changed its payload");
            co_await other_consumer->async_disconnect();
            const auto lost_consumer = co_await receive(channels[4], CtrlCommand::RelayClosed);
            require(lost_consumer.params->at("reason") == "consumer control disconnected", "Control loss did not close endpoint");
            const auto still_shared = co_await asio::co_spawn(control, test_node::ensure_link(nodes[0], "a", "b", RelayProtocol::Tcp), asio::use_awaitable);
            require(still_shared.id == shared.id, "Closing a flow destroyed a shared NodeLink");
            co_await asio::async_write(first_consumer, asio::buffer(bytes), asio::use_awaitable);
            co_await asio::async_read(first_producer, asio::buffer(echoed), asio::cancel_after(1s, asio::use_awaitable));
            require(echoed == bytes, "Consumer disconnect closed a different session's active flow");
            // A NodeLink failure terminates active socket pumps immediately.
            co_await asio::co_spawn(control, test_node::close_link(nodes[0], shared.id), asio::use_awaitable);
            const auto broken = co_await receive(channels[1], CtrlCommand::RelayClosed);
            require(broken.params->at("uuid") == fork1.params->at("uuid") && !broken.params->contains("request_id") &&
                    broken.params->at("reason") != "relay establishment timed out",
                    "Broken NodeLink left the business transaction waiting");
            co_await receive(channels[3], CtrlCommand::RelayClosed);
            for (const bool producer_failure : {false, true})
            {
                channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                    njson{{"request_id", producer_failure ? 55 : 54}, {"service", "manual-tcp"}, {"protocol", "tcp"},
                          {"epoch", epoch}, {"path", {"a", "b", "c"}}}));
                const auto reset_opened = co_await receive(channels[1], CtrlCommand::RelayOpened);
                const auto reset_offer = co_await receive(channels[3], CtrlCommand::RelayOffer);
                auto reset_consumer = co_await attach_tcp(channels[1], *reset_opened.params, configs[1], RelayAttach::Consumer);
                auto reset_producer = co_await attach_tcp(channels[3], *reset_offer.params, configs[3], RelayAttach::Producer);
                co_await receive(channels[1], CtrlCommand::RelayReady);
                co_await receive(channels[3], CtrlCommand::RelayReady);
                auto &failed_socket = producer_failure ? reset_producer : reset_consumer;
                failed_socket.set_option(asio::socket_base::linger(true, 0));
                failed_socket.close();
                const auto reset = co_await receive(channels[1], CtrlCommand::RelayClosed);
                const auto reset_reason = asio::error_code(asio::error::connection_reset).message();
                require(reset.params->at("reason").get<std::string>().find(reset_reason) != std::string::npos,
                        "Socket failure did not preserve its RESET reason");
                co_await receive(channels[3], CtrlCommand::RelayClosed);
            }
            for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp})
            {
                channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                    njson{{"request_id", 30}, {"service", "auto-" + std::string(relay_protocol_name(protocol))},
                          {"protocol", relay_protocol_name(protocol)}, {"epoch", epoch}, {"path", {"a", "b", "master"}}}));
                const auto opened = co_await receive(channels[1], CtrlCommand::RelayOpened);
                const auto &p = *opened.params;
                auto attachment = RelayAttach::to_msg({RelayAttach::Consumer,
                    p.at("uuid").get<std::uint64_t>(), p.at("ticket").get<std::uint64_t>()});
                const auto frame = WireMessage::pack(std::move(attachment));
                tcp::socket socket(client);
                std::optional<TLSStream> tls;
                udp::socket datagram(client);
                std::optional<tcp::socket> app;
                if (protocol == RelayProtocol::Udp)
                {
                    datagram.open(udp::v4());
                    datagram.connect({asio::ip::make_address(configs[1].control.address), config::message_data_port(p)});
                    co_await datagram.async_send(asio::buffer(frame), asio::use_awaitable);
                }
                else
                {
                    co_await socket.async_connect({asio::ip::make_address(configs[1].control.address), config::message_data_port(p)}, asio::use_awaitable);
                    co_await attach_stream_control(socket, channels[1],
                        {RelayAttach::Consumer, p.at("uuid").get<std::uint64_t>(), p.at("ticket").get<std::uint64_t>()},
                        p.at("node_id").get<std::string>());
                }
                co_await receive(channels[1], CtrlCommand::RelayReady);
                asio::ssl::context business_ssl(asio::ssl::context::tls);
                if (protocol == RelayProtocol::Tls)
                {
                    configure_tls_rpk(business_ssl, client_ssl);
                    tls.emplace(std::move(socket), business_ssl);
                    co_await tls->async_handshake(asio::ssl::stream_base::client, asio::use_awaitable);
                    const std::string service = "auto-tls";
                    const auto header = encode_tls_data_size(service.size());
                    const std::array<asio::const_buffer, 2> request{asio::buffer(header), asio::buffer(service)};
                    co_await asio::async_write(*tls, request, asio::use_awaitable);
                    std::array<std::uint8_t, 1> accepted;
                    co_await asio::async_read(*tls, asio::buffer(accepted), asio::use_awaitable);
                    require(accepted[0] == 1, "TLS service confirmation failed");
                }
                if (protocol != RelayProtocol::Udp)
                {
                    app.emplace(co_await target.async_accept(asio::cancel_after(1s, asio::use_awaitable)));
                    const std::array<std::uint8_t, 3> bytes{1, 2, 3};
                    co_await asio::async_write(*app, asio::buffer(bytes), asio::use_awaitable);
                }
                if (protocol == RelayProtocol::Udp)
                {
                    const auto header = DatagramHeader::encode(p.at("session_id").get<std::uint64_t>());
                    const std::array<std::uint8_t, 3> bytes{3, 4, 5};
                    const std::array buffers{asio::buffer(header), asio::buffer(bytes)};
                    co_await datagram.async_send(buffers, asio::use_awaitable);
                    udp::endpoint sender;
                    std::array<std::uint8_t, 32> data;
                    const auto n = co_await udp_target.async_receive_from(asio::buffer(data), sender,
                        asio::cancel_after(1s, asio::use_awaitable));
                    require(n == bytes.size() && std::equal(bytes.begin(), bytes.end(), data.begin()),
                            "Real producer Agent did not deliver UDP to its service");
                    co_await udp_target.async_send_to(asio::buffer(bytes), sender, asio::use_awaitable);
                    const auto returned = co_await datagram.async_receive(asio::buffer(data),
                        asio::cancel_after(1s, asio::use_awaitable));
                    require(returned == header.size() + bytes.size(), "Real producer UDP return path failed");
                }
                else
                {
                    BytesBuf data(3);
                    if (tls)
                    {
                        std::array<std::uint8_t, 4> header{};
                        co_await asio::async_read(*tls, asio::buffer(header), asio::use_awaitable);
                        require(decode_tls_data_size(header) == data.size(), "TLS return DATA length changed");
                        co_await asio::async_read(*tls, asio::buffer(data), asio::use_awaitable);
                    }
                    else
                    {
                        co_await asio::async_read(socket, asio::buffer(data), asio::cancel_after(1s, asio::use_awaitable));
                    }
                    require(data == BytesBuf{1, 2, 3}, "Real Agent business return payload changed");
                }
                channels[1]->send(CtrlMessage(CtrlCommand::RelayCancel, njson{{"uuid", p.at("uuid")}}));
                co_await receive(channels[1], CtrlCommand::RelayClosed);
            }
            // The producer Agent's timeout expires before either Node's stream setup timeout.
            // Leave the consumer unattached so readiness cannot complete.
            const auto producer_started = std::chrono::steady_clock::now();
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                njson{{"request_id", 31}, {"service", "auto-tls"}, {"protocol", "tls"},
                      {"epoch", epoch}, {"path", {"a", "b", "master"}}}));
            co_await receive(channels[1], CtrlCommand::RelayOpened);
            const auto [target_error, pending_target] = co_await target.async_accept(
                asio::cancel_after(150ms, use_nothrow_awaitable));
            require(target_error == asio::error::operation_aborted,
                    "TLS Producer connected its target before peer authentication");
            const auto producer_expired = co_await receive(channels[1], CtrlCommand::RelayError);
            require(producer_expired.params->at("request_id") == 31 && producer_expired.params->at("stage") == "prepare" &&
                    producer_expired.params->at("reason").get<std::string>().find("timed out") != std::string::npos &&
                    std::chrono::steady_clock::now() - producer_started >= 1s,
                    "Producer Agent did not enforce its own establishment timeout");
            // Full application -> consumer Agent -> three Nodes -> producer Agent -> service.
            // The consumer's primary d is outside a -> b -> master.
            AgentConfig consumer_config;
            consumer_config.host = configs[4].control.address;
            consumer_config.port = configs[4].control.port;
            consumer_config.server_name = "localhost";
            consumer_config.relay_open_timeout = 5s;
            consumer_config.channel.disconnect_timeout = 100ms;
            std::vector<std::uint16_t> ports;
            std::vector<std::uint16_t> fallback_ports;
            for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp})
            {
                const auto port = protocol == RelayProtocol::Udp ? udp_port(client) : tcp_port(client);
                ports.push_back(port);
                consumer_config.forwards.push_back({"auto-" + std::string(relay_protocol_name(protocol)),
                    "127.0.0.1", port, protocol, {"a", "b", "master"}});
                const auto fallback_port = protocol == RelayProtocol::Udp ? udp_port(client) : tcp_port(client);
                fallback_ports.push_back(fallback_port);
                consumer_config.forwards.push_back({"auto-" + std::string(relay_protocol_name(protocol)),
                    "127.0.0.1", fallback_port, protocol, {"missing", "master"}});
            }
            auto discovery_config = consumer_config;
            discovery_config.forwards.resize(1);
            discovery_config.forwards.front().listen_port = tcp_port(client);
            std::vector<std::uint16_t> self_ports;
            for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls})
            {
                const auto port = tcp_port(client);
                const auto name = "self-" + std::string(relay_protocol_name(protocol));
                self_ports.push_back(port);
                discovery_config.services.push_back({name, "127.0.0.1", target.local_endpoint().port(), protocol});
                discovery_config.forwards.push_back({name, "127.0.0.1", port, protocol});
            }
            start_agent(discovery_config);
            co_await asio::co_spawn(late_control, RelayAgentTestAccess::verify_primary_routing(
                *late_agent, late_control, epoch), asio::use_awaitable);
            for (const auto port : self_ports)
            {
                tcp::socket app(client);
                co_await app.async_connect({asio::ip::address_v4::loopback(), port}, asio::use_awaitable);
                auto service_socket = co_await target.async_accept(asio::cancel_after(2s, asio::use_awaitable));
                const std::array<std::uint8_t, 3> bytes{8, 2, 1};
                std::array<std::uint8_t, 3> received;
                co_await asio::async_write(app, asio::buffer(bytes), asio::use_awaitable);
                co_await asio::async_read(service_socket, asio::buffer(received), asio::cancel_after(1s, asio::use_awaitable));
                require(received == bytes, "Same-Agent Single request did not pass readiness");
                co_await asio::async_write(service_socket, asio::buffer(bytes), asio::use_awaitable);
                co_await asio::async_read(app, asio::buffer(received), asio::cancel_after(1s, asio::use_awaitable));
                require(received == bytes, "Same-Agent Single response did not pass readiness");
            }
            stop_agent();
            start_agent(consumer_config);
            std::size_t protocol_index = 0;
            for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp})
            {
                const ServiceKey service{"auto-" + std::string(relay_protocol_name(protocol)), protocol};
                co_await asio::co_spawn(late_control, RelayAgentTestAccess::select_configured_path(
                    *late_agent, late_control, service, epoch, {"a", "b", "master"}), asio::use_awaitable);
                if (protocol == RelayProtocol::Udp)
                {
                    udp::socket app(client, udp::v4());
                    app.connect({asio::ip::address_v4::loopback(), ports[protocol_index]});
                    const std::array<std::uint8_t, 4> bytes{7, 6, 5, 4};
                    std::array<std::uint8_t, 32> data;
                    udp::endpoint sender;
                    co_await app.async_send(asio::buffer(bytes), asio::use_awaitable);
                    const auto first_size = co_await udp_target.async_receive_from(asio::buffer(data), sender,
                        asio::cancel_after(3s, asio::use_awaitable));
                    require(first_size == bytes.size() && std::equal(bytes.begin(), bytes.end(), data.begin()),
                            "Consumer Agent lost or changed its one-shot first UDP packet");
                    auto monitor = co_await connect_control(client_ssl, configs[1]);
                    co_await verify_configured_flow(monitor, protocol);
                    co_await monitor->async_disconnect();
                    const auto original_sender = sender;
                    co_await udp_target.async_send_to(asio::buffer(bytes), sender, asio::use_awaitable);
                    const auto n = co_await app.async_receive(asio::buffer(data), asio::cancel_after(1s, asio::use_awaitable));
                    require(n == bytes.size() && std::equal(bytes.begin(), bytes.end(), data.begin()),
                            "Consumer Agent UDP reverse path failed");
                    // Distinct client endpoints get independent target sockets and fixed return routes.
                    udp::socket stranger(client, {asio::ip::make_address(alternate_udp_client), 0});
                    stranger.connect(app.remote_endpoint());
                    co_await stranger.async_send(asio::buffer(bytes), asio::use_awaitable);
                    const auto source_size = co_await udp_target.async_receive_from(asio::buffer(data), sender,
                        asio::cancel_after(3s, asio::use_awaitable));
                    require(source_size == bytes.size() && sender != original_sender,
                            "Additional UDP client did not obtain an independent target socket");
                    const auto stranger_sender = sender;
                    udp::socket replacement(client, udp::v4());
                    replacement.connect(app.remote_endpoint());
                    co_await replacement.async_send(asio::buffer(bytes), asio::use_awaitable);
                    const auto forwarded = co_await udp_target.async_receive_from(asio::buffer(data), sender,
                        asio::cancel_after(3s, asio::use_awaitable));
                    require(forwarded == bytes.size() && std::equal(bytes.begin(), bytes.end(), data.begin()) &&
                                sender != original_sender && sender != stranger_sender,
                            "Same-IP UDP clients shared a target socket");
                    // Reply to earlier requests after the newest endpoint has sent its packet.
                    co_await udp_target.async_send_to(asio::buffer(bytes), original_sender, asio::use_awaitable);
                    co_await udp_target.async_send_to(asio::buffer(bytes), stranger_sender, asio::use_awaitable);
                    co_await udp_target.async_send_to(asio::buffer(bytes), sender, asio::use_awaitable);
                    for (auto *receiver : {&app, &stranger, &replacement})
                    {
                        const auto returned = co_await receiver->async_receive(asio::buffer(data),
                            asio::cancel_after(1s, asio::use_awaitable));
                        require(returned == bytes.size() && std::equal(bytes.begin(), bytes.end(), data.begin()),
                                "Delayed UDP reply crossed client associations");
                    }

                    const BytesBuf maximum(LnkFrameHeader::maximum_payload, 0xa5);
                    BytesBuf large_data(maximum.size() + 1);
                    co_await replacement.async_send(asio::buffer(maximum), asio::use_awaitable);
                    const auto maximum_received = co_await udp_target.async_receive_from(
                        asio::buffer(large_data), sender, asio::cancel_after(1s, asio::use_awaitable));
                    require(maximum_received == maximum.size() &&
                                std::equal(maximum.begin(), maximum.end(), large_data.begin()),
                            "Consumer Agent rejected or changed the maximum routed UDP payload");
                    co_await udp_target.async_send_to(asio::buffer(maximum), sender, asio::use_awaitable);
                    const auto maximum_returned = co_await replacement.async_receive(
                        asio::buffer(large_data), asio::cancel_after(1s, asio::use_awaitable));
                    require(maximum_returned == maximum.size() &&
                                std::equal(maximum.begin(), maximum.end(), large_data.begin()),
                            "Consumer Agent maximum routed UDP return path failed");

                    const BytesBuf oversized(maximum.size() + 1, 0x5a);
                    co_await replacement.async_send(asio::buffer(oversized), asio::use_awaitable);
                    const auto [oversize_error, oversize_size] = co_await udp_target.async_receive_from(
                        asio::buffer(large_data), sender, asio::cancel_after(150ms, use_nothrow_awaitable));
                    require(oversize_error == asio::error::operation_aborted && oversize_size == 0,
                            "Consumer Agent forwarded an oversized routed UDP payload");

                    const BytesBuf empty;
                    co_await replacement.async_send(asio::buffer(empty), asio::use_awaitable);
                    const auto empty_received = co_await udp_target.async_receive_from(
                        asio::buffer(data), sender, asio::cancel_after(1s, asio::use_awaitable));
                    require(empty_received == 0, "Consumer Agent lost an empty routed UDP payload");
                    co_await udp_target.async_send_to(asio::buffer(empty), sender, asio::use_awaitable);
                    const auto empty_returned = co_await replacement.async_receive(
                        asio::buffer(data), asio::cancel_after(1s, asio::use_awaitable));
                    require(empty_returned == 0, "Consumer Agent empty routed UDP return path failed");
                }
                else
                {
                    tcp::socket app(client);
                    co_await app.async_connect({asio::ip::address_v4::loopback(), ports[protocol_index]}, asio::use_awaitable);
                    auto service_socket = co_await target.async_accept(asio::cancel_after(3s, asio::use_awaitable));
                    const BytesBuf bytes(8193, 0x5a);
                    co_await asio::async_write(app, asio::buffer(bytes), asio::use_awaitable);
                    app.shutdown(tcp::socket::shutdown_send);
                    BytesBuf data(bytes.size());
                    co_await asio::async_read(service_socket, asio::buffer(data), asio::cancel_after(2s, asio::use_awaitable));
                    require(data == bytes, "Consumer Agent stream forward payload changed");
                    auto monitor = co_await connect_control(client_ssl, configs[1]);
                    co_await verify_configured_flow(monitor, protocol);
                    co_await monitor->async_disconnect();
                    std::array<std::uint8_t, 1> byte;
                    const auto [eof, n] = co_await service_socket.async_read_some(asio::buffer(byte),
                        asio::cancel_after(1s, use_nothrow_awaitable));
                    require(eof == asio::error::eof, "Application FIN did not reach the service");
                    BytesBuf reply(2 * LnkFrameHeader::maximum_payload + 17);
                    for (std::size_t i = 0; i < reply.size(); ++i)
                    {
                        reply[i] = static_cast<std::uint8_t>(i);
                    }
                    co_await asio::async_write(service_socket, asio::buffer(reply), asio::use_awaitable);
                    service_socket.shutdown(tcp::socket::shutdown_send);
                    data.resize(reply.size());
                    co_await asio::async_read(app, asio::buffer(data), asio::cancel_after(2s, asio::use_awaitable));
                    require(data == reply, "Consumer Agent large stream reverse payload changed after FIN");
                    const auto [final_eof, final_size] = co_await app.async_read_some(asio::buffer(byte),
                        asio::cancel_after(1s, use_nothrow_awaitable));
                    require(final_eof == asio::error::eof, "Service FIN did not reach the application");
                }
                ++protocol_index;
            }
            protocol_index = 0;
            for (const auto protocol : {RelayProtocol::Tcp, RelayProtocol::Tls, RelayProtocol::Udp})
            {
                const std::array<std::uint8_t, 3> bytes{4, 2, 1};
                std::array<std::uint8_t, 3> data{};
                if (protocol == RelayProtocol::Udp)
                {
                    udp::socket app(client, udp::v4());
                    app.connect({asio::ip::address_v4::loopback(), fallback_ports[protocol_index]});
                    co_await app.async_send(asio::buffer(bytes), asio::use_awaitable);
                    udp::endpoint sender;
                    const auto size = co_await udp_target.async_receive_from(asio::buffer(data), sender,
                        asio::cancel_after(3s, asio::use_awaitable));
                    require(size == bytes.size() && data == bytes, "Unavailable configured UDP path did not fall back");
                    co_await udp_target.async_send_to(asio::buffer(bytes), sender, asio::use_awaitable);
                    const auto returned = co_await app.async_receive(asio::buffer(data),
                        asio::cancel_after(1s, asio::use_awaitable));
                    require(returned == bytes.size() && data == bytes, "Fallback UDP response changed");
                }
                else
                {
                    tcp::socket app(client);
                    co_await app.async_connect({asio::ip::address_v4::loopback(), fallback_ports[protocol_index]},
                        asio::use_awaitable);
                    auto service_socket = co_await target.async_accept(asio::cancel_after(3s, asio::use_awaitable));
                    co_await asio::async_write(app, asio::buffer(bytes), asio::use_awaitable);
                    co_await asio::async_read(service_socket, asio::buffer(data), asio::cancel_after(1s, asio::use_awaitable));
                    require(data == bytes, "Unavailable configured stream path did not fall back");
                    co_await asio::async_write(service_socket, asio::buffer(bytes), asio::use_awaitable);
                    co_await asio::async_read(app, asio::buffer(data), asio::cancel_after(1s, asio::use_awaitable));
                    require(data == bytes, "Fallback stream response changed");
                }
                ++protocol_index;
            }
            stop_agent();
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                njson{{"request_id", 50}, {"service", "auto-bad"}, {"protocol", "tcp"},
                      {"epoch", epoch}, {"path", {"a", "b", "master"}}}));
            co_await receive(channels[1], CtrlCommand::RelayOpened);
            const auto rejected = co_await receive(channels[1], CtrlCommand::RelayError);
            const auto refused_reason = asio::error_code(asio::error::connection_refused).message();
            require(rejected.params->at("stage") == "prepare" &&
                    rejected.params->at("reason").get<std::string>().find(refused_reason) != std::string::npos,
                    "Producer target failure did not preserve the original error");
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                njson{{"request_id", 51}, {"service", "auto-tcp"}, {"protocol", "tcp"},
                      {"epoch", epoch}, {"path", {"a", "b", "master"}}}));
            co_await receive(channels[1], CtrlCommand::RelayOpened);
            agent->stop();
            const auto producer_lost = co_await receive(channels[1], CtrlCommand::RelayError);
            require(producer_lost.params->at("reason") == "producer control disconnected",
                    "Producer control loss did not wake the consumer");
            // Leave a real pending transaction for Node::stop() to cancel and drain.
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                njson{{"request_id", 52}, {"service", "manual-tcp"}, {"protocol", "tcp"},
                      {"epoch", epoch}, {"path", {"a", "b", "c"}}}));
            co_await receive(channels[1], CtrlCommand::RelayOpened);
            co_await receive(channels[3], CtrlCommand::RelayOffer);
            channels[1]->send(CtrlMessage(CtrlCommand::RelayOpen,
                njson{{"request_id", 53}, {"service", "manual-tcp"}, {"protocol", "tcp"},
                      {"epoch", epoch}, {"path", {"a", "b", "c"}}}));
            const auto live = co_await receive(channels[1], CtrlCommand::RelayOpened);
            const auto live_offer = co_await receive(channels[3], CtrlCommand::RelayOffer);
            live_sockets.push_back(co_await attach_tcp(channels[1], *live.params, configs[1], RelayAttach::Consumer));
            live_sockets.push_back(co_await attach_tcp(channels[3], *live_offer.params, configs[3], RelayAttach::Producer));
            co_await receive(channels[1], CtrlCommand::RelayReady);
            co_await receive(channels[3], CtrlCommand::RelayReady);
            agent->stop();
            stop_agent();
        };
        auto future = asio::co_spawn(client, scenario(), asio::use_future);
        future.get();
    }
    catch (...)
    {
        failure = std::current_exception();
        auto cleanup = [&]() -> asio::awaitable<void> {
            for (auto &channel : channels)
            {
                co_await channel->async_disconnect();
            }
            agent->stop();
            stop_agent();
        };
        auto stopped = asio::co_spawn(client, cleanup(), asio::use_future);
        stopped.get();
    }
    for (auto &node : nodes)
    {
        node->stop();
    }
    cw.reset();
    tw.reset();
    uw.reset();
    dw.reset();
    aw.reset();
    atw.reset();
    client_work.reset();
    client.stop();
    client_thread.join();
    control.stop();
    transfer.stop();
    udp_io.stop();
    data.stop();
    agent_control.stop();
    agent_transfer.stop();
    c.join();
    t.join();
    u.join();
    d.join();
    ac.join();
    at.join();
    if (failure)
    {
        std::rethrow_exception(failure);
    }
}
}

int main()
{
    try
    {
        integration();
        std::cout << "[PASS] Routed relay control, TCP/TLS/UDP business transfer and half-close\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
