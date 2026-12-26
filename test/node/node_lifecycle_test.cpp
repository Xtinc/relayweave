#include "node_test_config.h"
#include "member_access.h"
#include <thread>
#include <iostream>
#include <stdexcept>
#include <string>
#include <type_traits>

static_assert(!std::is_copy_constructible_v<RelayNode>);
static_assert(!std::is_copy_assignable_v<RelayNode>);
static_assert(!std::is_move_constructible_v<RelayNode>);
static_assert(!std::is_move_assignable_v<RelayNode>);

TEST_MEMBER(RelayNode, config_)
static_assert(std::is_same_v<decltype(test_access::RelayNode_config_(std::declval<RelayNode &>())), const NodeConfig &>);

TEST_MEMBER(RelayNode, journal_)
TEST_MEMBER(RelayNode, registry_)
TEST_MEMBER(RegistryMgr, sessions_)
TEST_MEMBER(RelayNode, tcp_pipeline_)
TEST_MEMBER(StreamPipeline, unbound_)

namespace
{
using namespace std::chrono_literals;
void require(bool condition, const std::string &message)
{
    if (!condition)
        throw std::runtime_error(message);
}

using tcp = asio::ip::tcp;

std::uint16_t unused_port(asio::io_context &io)
{
    tcp::acceptor acceptor(io, tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    return acceptor.local_endpoint().port();
}

void verify_server_start_lifecycle(asio::ssl::context &server_context)
{
    {
        asio::io_context control_io(1);
        asio::io_context transfer_io(1);
        TestClusterDataIO cluster_data;
        NodeConfig config = make_test_node_config();
        config.control.address = "127.0.0.1";
        config.control.port = 1;
        config.tcp.address = "127.0.0.1";
        config.tcp.port = 1;
        config.datagram.address = "127.0.0.1";
        config.datagram.port = 1;

        bool failed = false;
        try
        {
            [[maybe_unused]] RelayNode server(control_io, transfer_io, transfer_io, cluster_data.io, server_context, std::move(config));
        }
        catch (const std::invalid_argument &)
        {
            failed = true;
        }
        require(failed, "Server accepted a shared TCP/UDP transfer io_context");
    }

    {
        asio::io_context control_io(1);
        asio::io_context transfer_tcp_io(1);
        asio::io_context transfer_udp_io(1);
        TestClusterDataIO cluster_data;
        const auto control_port = unused_port(control_io);

        NodeConfig config = make_test_node_config();
        config.control.address = "127.0.0.1";
        config.control.port = control_port;
        config.tcp.address = "invalid-address";
        config.tcp.port = unused_port(transfer_tcp_io);
        config.datagram.address = "127.0.0.1";
        config.datagram.port = config.tcp.port;
        RelayNode server(control_io, transfer_tcp_io, transfer_udp_io, cluster_data.io, server_context,
                         std::move(config));

        bool failed = false;
        try
        {
            server.start();
        }
        catch (const std::exception &)
        {
            failed = true;
        }
        require(failed, "Server start unexpectedly succeeded with an invalid data listener");
        tcp::acceptor control_probe(control_io, tcp::endpoint(asio::ip::address_v4::loopback(), control_port));
    }

    {
        asio::io_context control_io(1);
        asio::io_context transfer_tcp_io(1);
        asio::io_context transfer_udp_io(1);
        TestClusterDataIO cluster_data;
        const auto control_port = unused_port(control_io);
        auto transfer_port = unused_port(transfer_tcp_io);
        while (transfer_port == control_port)
        {
            transfer_port = unused_port(transfer_tcp_io);
        }

        NodeConfig config = make_test_node_config();
        config.control.address = "127.0.0.1";
        config.control.port = control_port;
        config.tcp.address = "127.0.0.1";
        config.tcp.port = transfer_port;
        config.datagram.address = "127.0.0.1";
        config.datagram.port = transfer_port;
        RelayNode server(control_io, transfer_tcp_io, transfer_udp_io, cluster_data.io, server_context,
                         std::move(config));
        server.start();

        // Leave the control handshake incomplete and one greeted data socket unclaimed.
        asio::io_context client(1);
        tcp::socket handshaking(client);
        handshaking.connect({asio::ip::address_v4::loopback(), control_port});
        const auto &sessions = test_access::RegistryMgr_sessions_(test_access::RelayNode_registry_(server));
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        while (sessions.empty() && control_io.run_one_until(deadline) != 0)
        {
        }
        std::weak_ptr<ControlSession> session;
        if (!sessions.empty())
            session = sessions.begin()->second.session;
        const bool accepted = !session.expired();
        tcp::socket pending(client);
        pending.connect({asio::ip::address_v4::loopback(), transfer_port});
        auto control_work = asio::make_work_guard(control_io);
        std::thread control_thread([&control_io]() { control_io.run(); });
        std::thread transfer_tcp_thread([&transfer_tcp_io]() { transfer_tcp_io.run(); });
        std::thread transfer_udp_thread([&transfer_udp_io]() { transfer_udp_io.run(); });
        RelayAttach::ConnectionId greeting;
        asio::error_code greeting_error;
        asio::read(pending, asio::buffer(greeting), greeting_error);
        const bool stopped = server.stop();
        // Model a final data handler posting to control_io while the workers drain.
        auto &journal = test_access::RelayNode_journal_(server);
        asio::post(cluster_data.io, [&journal] {
            journal.post_blacklist("nodelink-tcp", asio::ip::make_address_v4("192.0.2.1"),
                                   PeerBlacklist::Result::Banned);
        });
        transfer_tcp_thread.join();
        transfer_udp_thread.join();
        cluster_data.join();
        control_work.reset();
        control_thread.join();
        require(stopped, "Node shutdown failed");
        require(accepted && session.expired(), "Control worker did not release a handshaking session");
        require(!greeting_error, "Unclaimed connection did not receive its greeting");
        const auto &pipeline = test_access::RelayNode_tcp_pipeline_(server);
        require(test_access::StreamPipeline_unbound_(pipeline).empty(), "TCP worker left an unclaimed connection");
        const auto report = journal.report(njson::object(), "node");
        require(report.at("entries").back().at("code") == "blacklist.ban", "Shutdown lost the last data event");
    }
}

} // namespace

int main()
{
    try
    {
        asio::ssl::context context(asio::ssl::context::tls_server);
        const auto config = make_test_node_config();
        context.use_certificate_chain_file(config.certificate_chain.string());
        context.use_private_key_file(config.private_key.string(), asio::ssl::context::pem);
        context.load_verify_file((test_data::directory() / "tls_channel_test_client_ca.pem").string());
        verify_server_start_lifecycle(context);
        std::cout << "[PASS] Node execution domains, listener rollback and shutdown ownership\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
