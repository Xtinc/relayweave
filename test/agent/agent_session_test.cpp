#include "node_address_fixture.h"
#include "tls_test_config.h"
#include "test_data.h"
#include "stream_session.h"
#include "datagram_session.h"
#include "relay_agent.h"
#include <array>
#include <future>
#include <iostream>
#include <string_view>

#include "member_access.h"
TEST_MEMBER(RelayAgent, streams_)
TEST_MEMBER(RelayAgent, datagrams_)
TEST_MEMBER(RelayAgent, control_)
TEST_MEMBER(AgentControl, running_)
TEST_MEMBER(RelayAgent, connection_)
TEST_MEMBER(NodeConnection, generation_)
TEST_MEMBER(Forwarder, revocations_)
TEST_MEMBER(Forwarder, relays_)
TEST_MEMBER(AgentSession, authorize)
TEST_MEMBER(AgentSession, expected_peer)
TEST_MEMBER(AgentSession, expiry)
TEST_MEMBER(AgentSession, target)
TEST_MEMBER(AgentSession, server)
TEST_MEMBER(AgentSession, endpoint)
TEST_MEMBER(StreamSession, sockets)
TEST_MEMBER(DatagramSession, sockets)
TEST_MEMBER(AgentSession, phase)
TEST_MEMBER(AgentSession, node_closed)
TEST_MEMBER(AgentSession, reason)
TEST_MEMBER(AgentSession, handle)

namespace
{
struct AgentSessionTestAccess
{
    static std::shared_ptr<AgentSession> producer(StreamForwarder &owner, const AgentServiceConfig &service,
                                                 std::uint16_t entry_port)
    {
        auto session = std::make_shared<StreamSession>(owner, AgentSession::Start{7, ServiceKey{"drain-test", RelayProtocol::Tcp},
                                                     std::string{}, std::chrono::steady_clock::now() + std::chrono::seconds(2)});
        test_access::AgentSession_target(*session) = &service;
        test_access::AgentSession_handle(*session, CtrlCommand::RelayOpened,
            njson{{"network_ports", test_node_address("127.0.0.1").to_params().at("network_ports")}, {"uuid", std::uint64_t{1}}, {"ticket", std::uint64_t{2}},
                  {"flow_id", std::uint64_t{3}}, {"data_port", entry_port}});
        return session;
    }

    static void ready(AgentSession &session)
    {
        test_access::AgentSession_handle(session, CtrlCommand::RelayReady, njson::object());
    }

    static void closed(AgentSession &session)
    {
        test_access::AgentSession_handle(session, CtrlCommand::RelayClosed, njson{{"reason", "stream complete"}});
    }

    static void check_terminal(AgentSession &session, auto &socket, RelayProtocol protocol,
                               CtrlCommand command, const char *field)
    {
        test_access::AgentSession_endpoint(session).emplace().uuid = 1;
        auto &phase = test_access::AgentSession_phase(session);
        phase = std::remove_reference_t<decltype(phase)>::Ready;
        const njson valid{{"reason", "stream complete"}, {"stage", "transfer"}};
        auto invalid = valid;
        invalid[field] = 1;
        bool rejected = false;
        try
        {
            test_access::AgentSession_handle(session, command, invalid);
        }
        catch (const std::invalid_argument &)
        {
            rejected = true;
        }
        if (!rejected || test_access::AgentSession_node_closed(session) || !test_access::AgentSession_reason(session).empty() || !socket.is_open())
        {
            throw std::runtime_error("Invalid terminal metadata changed the session or closed its socket");
        }

        test_access::AgentSession_handle(session, command, valid);
        if (!test_access::AgentSession_node_closed(session))
        {
            throw std::runtime_error("Invalid metadata prevented a later valid terminal notification");
        }
        if (command == CtrlCommand::RelayClosed && protocol == RelayProtocol::Tcp)
        {
            if (!test_access::AgentSession_reason(session).empty() || !socket.is_open())
            {
                throw std::runtime_error("Normal stream completion stopped local data draining");
            }
        }
        else if (test_access::AgentSession_reason(session) != "transfer: stream complete" || socket.is_open())
        {
            throw std::runtime_error("UDP closure or relay error did not cancel the session and close I/O");
        }
    }

    static void validate_close_messages(RelayAgent &agent)
    {
        for (const auto command : {CtrlCommand::RelayClosed, CtrlCommand::RelayError})
        {
            for (const auto field : {"reason", "stage"})
            {
                const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
                StreamSession stream(test_access::RelayAgent_streams_(agent), {7, {"close-test", RelayProtocol::Tcp}, {}, deadline});
                auto &tcp = test_access::StreamSession_sockets(stream).transfer;
                tcp.open(asio::ip::tcp::v4());
                check_terminal(stream, tcp, RelayProtocol::Tcp, command, field);

                DatagramSession datagram(test_access::RelayAgent_datagrams_(agent), {8, {"close-test", RelayProtocol::Udp}, {}, deadline});
                auto &udp = test_access::DatagramSession_sockets(datagram).transfer;
                udp.open(asio::ip::udp::v4());
                check_terminal(datagram, udp, RelayProtocol::Udp, command, field);
            }

            StreamSession cancelled(test_access::RelayAgent_streams_(agent), {9, {"cancelled", RelayProtocol::Tcp}, {}, {}});
            cancelled.cancel("local cancellation");
            test_access::AgentSession_handle(cancelled, command, njson::object());
            if (!test_access::AgentSession_node_closed(cancelled) ||
                test_access::AgentSession_reason(cancelled) != "local cancellation")
            {
                throw std::runtime_error("Late terminal reply lost the cancellation or was not acknowledged");
            }
        }
    }

    static void validate_endpoint(StreamForwarder &owner)
    {
        auto session = std::make_shared<StreamSession>(owner, AgentSession::Start{7, ServiceKey{"endpoint-test", RelayProtocol::Tcp},
                                                     std::string{}, std::chrono::steady_clock::now()});
        bool rejected = false;
        try
        {
            test_access::AgentSession_handle(*session, CtrlCommand::RelayOpened,
                njson{{"network_ports", test_node_address("127.0.0.1").to_params().at("network_ports")}, {"uuid", 1U}, {"ticket", 2U}, {"data_port", 0U}});
        }
        catch (const std::invalid_argument &error)
        {
            rejected = std::string_view(error.what()) == "data_port is outside the valid range";
        }
        if (!rejected || test_access::AgentSession_endpoint(*session))
        {
            throw std::runtime_error("Invalid attachment changed endpoint state or hid its original error");
        }
    }

    static void verify(const AgentSession &session, std::string_view expected_reason, bool failed)
    {
        if (!test_access::AgentSession_node_closed(session))
        {
            throw std::runtime_error("Node completion lost the local transfer result");
        }
        if (failed && test_access::AgentSession_reason(session).find(asio::error::make_error_code(asio::error::connection_reset).message()) ==
                          std::string::npos)
        {
            throw std::runtime_error("Drain failure lost the original socket error: " + test_access::AgentSession_reason(session));
        }
        if (!failed && test_access::AgentSession_reason(session) != expected_reason)
        {
            throw std::runtime_error("Expected cancellation was replaced by a drain failure");
        }
    }
};

using tcp = asio::ip::tcp;
using namespace std::chrono_literals;

// Apply only the business policy. No control channel can cause a collateral disconnect.
void peer_revocation(asio::ssl::context &ssl)
{
    asio::io_context control(1);
    asio::io_context transfer(1);
    asio::io_context udp_io(1);
    RelayAgent agent(control, transfer, udp_io, ssl, {});
    auto &streams = test_access::RelayAgent_streams_(agent);
    auto &datagrams = test_access::RelayAgent_datagrams_(agent);
    auto &ctrl = test_access::RelayAgent_control_(agent);
    test_access::AgentControl_running_(ctrl) = true;
    auto seed = []<class Session>(auto &owner, RelayProtocol protocol) {
        auto &relays = test_access::Forwarder_relays_(owner);
        for (char key : {'a', 'b'})
        {
            const auto request = relays.size() + 1;
            auto relay = std::make_shared<Session>(owner, AgentSession::Start{request, {"echo", protocol},
                                                   "node", std::chrono::steady_clock::now() + 1s});
            relays.emplace(request, relay);
            test_access::AgentSession_expected_peer(*relay) = "producer";
            test_access::AgentSession_authorize(*relay, PeerIdentity{PeerRole::Producer, "producer",
                std::string(64, key), std::chrono::system_clock::now() + 1h});
        }
    };
    seed.operator()<StreamSession>(streams, RelayProtocol::Tls);
    seed.operator()<DatagramSession>(datagrams, RelayProtocol::Dtls);
    const njson policy{{"version", 2U}, {"disabled_ids", njson::array()},
                       {"revoked_fingerprints", {std::string(64, 'a')}}};
    auto apply = [&](bool retire = false, bool stop = false) {
        auto applied = asio::co_spawn(control, ctrl.apply_revocations(policy), asio::use_future);
        control.restart();
        control.poll();
        transfer.restart();
        transfer.poll();
        control.poll();
        if (applied.wait_for(0ms) == std::future_status::ready)
        {
            throw std::runtime_error("Policy acknowledged without UDP");
        }
        if (retire)
        {
            ++test_access::NodeConnection_generation_(test_access::RelayAgent_connection_(agent));
        }
        if (stop)
        {
            ctrl.stop();
        }
        udp_io.restart();
        udp_io.poll();
        control.run();
        try
        {
            applied.get();
            if (retire || stop)
            {
                throw std::runtime_error("Stale or stopped control accepted policy acknowledgements");
            }
        }
        catch (const asio::system_error &error)
        {
            if ((!retire && !stop) || error.code() != asio::error::operation_aborted)
            {
                throw;
            }
        }
    };
    auto old = test_access::Forwarder_revocations_(datagrams);
    apply();
    test_access::Forwarder_revocations_(datagrams) = old;
    apply(true);
    apply();
    apply(false, true);
    if (test_access::Forwarder_revocations_(datagrams) != test_access::Forwarder_revocations_(streams))
    {
        throw std::runtime_error("Stale UDP policy survived reconnect");
    }
    for (Forwarder *owner : std::array<Forwarder *, 2>{&streams, &datagrams})
    {
        for (const auto &[request, relay] : test_access::Forwarder_relays_(*owner))
        {
            if (test_access::AgentSession_reason(*relay) != (request % 2 ? "peer revoked" : ""))
            {
                throw std::runtime_error("Business revocation did not isolate the matching certificate");
            }
        }
    }
}

void certificate_expiry(asio::ssl::context &ssl)
{
    asio::io_context control(1);
    asio::io_context transfer(1);
    asio::io_context udp_io(1);
    RelayAgent agent(control, transfer, udp_io, ssl, {});
    auto &owner = test_access::RelayAgent_streams_(agent);
    const auto make_session = [&] {
        auto relay = std::make_shared<StreamSession>(owner, AgentSession::Start{7, ServiceKey{"echo", RelayProtocol::Tls},
                                                    "node", std::chrono::steady_clock::now() + 1s});
        test_access::AgentSession_expected_peer(*relay) = "producer";
        return relay;
    };

    // Both waits become ready together. Dispatch only one before retiring the other session.
    const PeerIdentity peer{PeerRole::Producer, "producer", "fingerprint", std::chrono::system_clock::now() + 100ms};
    auto expired = make_session();
    auto pending = make_session();
    test_access::AgentSession_authorize(*expired, peer);
    test_access::AgentSession_authorize(*pending, peer);
    transfer.run_one();
    if (test_access::AgentSession_reason(*expired).empty())
        std::swap(expired, pending);
    if (test_access::AgentSession_reason(*expired) != "peer certificate expired" ||
        !test_access::AgentSession_reason(*pending).empty() ||
        test_access::AgentSession_expiry(*pending).cancel() != 0)
        throw std::runtime_error("Expected one expired session and one queued expiry");

    std::weak_ptr<AgentSession> retired = pending;
    pending.reset();
    if (!retired.expired())
        throw std::runtime_error("Queued expiry kept the session alive");
    retired.reset();
    auto replacement = make_session();
    if (transfer.run() != 1 || !test_access::AgentSession_reason(*replacement).empty())
        throw std::runtime_error("Late certificate expiry affected a replacement session");

    transfer.restart();
    test_access::AgentSession_authorize(*replacement,
        PeerIdentity{PeerRole::Producer, "producer", "fingerprint", std::chrono::system_clock::now() + 1h});
    replacement->cancel("local stop");
    if (transfer.poll() != 1 || !transfer.stopped() || test_access::AgentSession_reason(*replacement) != "local stop")
        throw std::runtime_error("Stopping a session did not drain its certificate wait");
}

enum class End
{
    Normal,
    LateNodeClose,
    SlowGreeting,
    ControlClosed,
    Reset,
    Cancel,
    CancelEmpty,
};

asio::awaitable<void> exchange(AgentSession &session, tcp::acceptor &target, tcp::acceptor &entry, End end,
                               const bool &session_finished, const std::shared_ptr<TLSChannel> &control,
                               std::shared_ptr<TLSChannel> &channel)
{
    auto application = co_await target.async_accept(asio::cancel_after(1s, asio::use_awaitable));
    auto node = co_await entry.async_accept(asio::cancel_after(1s, asio::use_awaitable));
    if (end == End::SlowGreeting)
    {
        asio::steady_timer greeting(co_await asio::this_coro::executor, 1200ms);
        co_await greeting.async_wait(asio::use_awaitable);
    }
    RelayAttach::ConnectionId id{};
    id[0] = 13;
    co_await asio::async_write(node, asio::buffer(id), asio::use_awaitable);
    const auto attachment = RelayAttach::from_msg(co_await control->async_receive(1s));
    if (!attachment.connection_id || *attachment.connection_id != id || attachment.role != RelayAttach::Producer ||
        attachment.uuid != 1 || attachment.ticket != 2)
    {
        throw std::runtime_error("Agent control attachment changed");
    }
    if (end == End::ControlClosed)
    {
        // Withhold relay.ready while the old primary is drained and released.
        channel->disconnect();
        control->disconnect();
        channel.reset();
        const auto &retired = test_access::AgentSession_server(session).channel;
        const auto deadline = std::chrono::steady_clock::now() + 1s;
        asio::steady_timer timer(co_await asio::this_coro::executor);
        while (!retired.expired() && !session_finished && std::chrono::steady_clock::now() < deadline)
        {
            timer.expires_after(1ms);
            co_await timer.async_wait(asio::use_awaitable);
        }
        if (session_finished || !retired.expired())
            throw std::runtime_error("Pending attachment retained the closed primary channel");
        session.cancel("test stop");
        AgentSessionTestAccess::closed(session);
        co_return;
    }
    AgentSessionTestAccess::ready(session);

    if (end == End::Normal || end == End::LateNodeClose || end == End::SlowGreeting)
    {
        const std::array<std::uint8_t, 3> payload{1, 2, 3};
        co_await asio::async_write(node, asio::buffer(payload), asio::use_awaitable);
        if (end != End::LateNodeClose)
        {
            AgentSessionTestAccess::closed(session);
        }
        node.shutdown(tcp::socket::shutdown_send);
        std::array<std::uint8_t, 3> received;
        co_await asio::async_read(application, asio::buffer(received), asio::cancel_after(1s, asio::use_awaitable));
        if (received != payload)
        {
            throw std::runtime_error("Node completion stopped local data draining");
        }
        std::array<std::uint8_t, 1> byte;
        const auto [error, size] = co_await application.async_read_some(
            asio::buffer(byte), asio::cancel_after(1s, use_nothrow_awaitable));
        if (error != asio::error::eof)
        {
            throw std::runtime_error("Node FIN did not finish the local direction");
        }
        application.shutdown(tcp::socket::shutdown_send);
        if (end == End::LateNodeClose)
        {
            const auto [node_error, node_size] = co_await node.async_read_some(
                asio::buffer(byte), asio::cancel_after(1s, use_nothrow_awaitable));
            if (node_error != asio::error::eof)
            {
                throw std::runtime_error("Local FIN did not reach the Node");
            }
            asio::steady_timer observe(co_await asio::this_coro::executor, 20ms);
            co_await observe.async_wait(asio::use_awaitable);
            if (!session_finished)
            {
                throw std::runtime_error("Completed data transfer waited for an unnecessary control notification");
            }
            AgentSessionTestAccess::closed(session);
        }
    }
    else if (end == End::CancelEmpty)
    {
        session.cancel("");
        AgentSessionTestAccess::closed(session);
    }
    else
    {
        AgentSessionTestAccess::closed(session);
        if (end == End::Reset)
        {
            application.set_option(asio::socket_base::linger(true, 0));
            application.close();
        }
        else
        {
            session.cancel("test stop");
        }
    }
}

asio::awaitable<void> exercise(asio::io_context &control, asio::io_context &transfer,
                               asio::ssl::context &ssl, End end)
{
    AgentConfig config;
    config.channel.handshake_timeout = 1s;
    config.connect_timeout = 1s;
    config.relay_open_timeout = 2s;
    asio::io_context udp_io(1);
    RelayAgent agent(control, transfer, udp_io, ssl, config);
    auto &owner = test_access::RelayAgent_streams_(agent);
    owner.start();
    if (end == End::Normal)
    {
        AgentSessionTestAccess::validate_close_messages(agent);
        AgentSessionTestAccess::validate_endpoint(owner);
    }
    tcp::acceptor target(transfer, {asio::ip::address_v4::loopback(), 0});
    tcp::acceptor entry(transfer, {asio::ip::address_v4::loopback(), 0});
    const AgentServiceConfig service{"drain-test", "127.0.0.1", target.local_endpoint().port()};
    auto session = AgentSessionTestAccess::producer(owner, service, entry.local_endpoint().port());
    asio::ssl::context server_ssl(asio::ssl::context::tls);
    const auto files = test_data::directory();
    server_ssl.use_certificate_chain_file((files / "tls_channel_test_server.pem").string());
    server_ssl.use_private_key_file((files / "tls_channel_test_server.key").string(), asio::ssl::context::pem);
    server_ssl.load_verify_file((files / "tls_channel_test_client_ca.pem").string());
    tcp::acceptor control_listener(transfer, {asio::ip::address_v4::loopback(), 0});
    tcp::socket control_socket(transfer);
    co_await control_socket.async_connect(control_listener.local_endpoint(), asio::use_awaitable);
    auto peer = std::make_shared<TLSChannel>(co_await control_listener.async_accept(asio::use_awaitable),
                                           server_ssl, TLSChannelRole::S, test_tls::defaults);
    auto channel = std::make_shared<TLSChannel>(std::move(control_socket), ssl, TLSChannelRole::C, test_tls::defaults);
    co_await await_transfers(peer->start({}), channel->start("localhost"));
    test_access::AgentSession_server(*session) = ServerRoute{channel, "test-node"};
    bool session_finished = false;
    const auto run_session = [&]() -> asio::awaitable<void> {
        co_await session->run({});
        session_finished = true;
    };
    co_await await_transfers(run_session(), exchange(*session, target, entry, end, session_finished, peer, channel));
    if (end != End::Normal && end != End::LateNodeClose && end != End::SlowGreeting)
    {
        session->cancel("late cancellation");
    }
    const auto expected_reason = end == End::Cancel || end == End::ControlClosed
                                     ? "test stop"
                                     : (end == End::CancelEmpty ? "relay cancelled" : "");
    AgentSessionTestAccess::verify(*session, expected_reason, end == End::Reset);
    owner.stop();
    if (channel)
        channel->disconnect();
    peer->disconnect();
}

} // namespace

int main()
{
    try
    {
        asio::ssl::context ssl(asio::ssl::context::tls_client);
        const auto files = test_data::directory();
        ssl.use_certificate_chain_file((files / "tls_channel_test_client.pem").string());
        ssl.use_private_key_file((files / "tls_channel_test_client.key").string(), asio::ssl::context::pem);
        ssl.load_verify_file((files / "tls_channel_test_ca.pem").string());
        peer_revocation(ssl);
        certificate_expiry(ssl);
        std::cout << "[PASS] Certificate expiry, queued callback after destruction and early cancellation\n";
        for (const auto end : {End::Normal, End::LateNodeClose, End::SlowGreeting, End::ControlClosed,
                               End::Reset, End::Cancel, End::CancelEmpty})
        {
            asio::io_context control(1);
            asio::io_context transfer(1);
            auto result = asio::co_spawn(transfer, exercise(control, transfer, ssl, end), asio::use_future);
            transfer.run();
            result.get();
        }
        std::cout << "[PASS] Node completion retains local drain success, failure and first cancellation cause\n";
        std::cout << "[PASS] Invalid terminal metadata preserves state and permits a later valid notification\n";
        std::cout << "[PASS] Establishment deadline preserves the original attachment failure\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
