#include "node_address_fixture.h"
#include "tls_test_config.h"
#include "platform.h"
#include "test_data.h"
#include "agent_network_check.h"
#include "node_test_config.h"
#include "relay_agent.h"
#include "forwarder.h"
#include "member_access.h"
#include "relay_node.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <filesystem>
#include <future>
#include <iostream>
#include <openssl/ssl.h>
#include <stdexcept>
#include <thread>

TEST_MEMBER(AgentControl, service_locations_)
TEST_MEMBER(RelayAgent, control_)
TEST_MEMBER(RelayNode, relay_sessions_)
TEST_MEMBER(RelayNode, registry_)

namespace
{
using namespace std::chrono_literals;
using tcp = asio::ip::tcp;
using udp = asio::ip::udp;

void require(bool condition, const std::string &message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

struct Certificates
{
    std::filesystem::path server_ca;
    std::filesystem::path server_certificate;
    std::filesystem::path server_private_key;
    std::filesystem::path client_ca;
    std::filesystem::path client_certificate;
    std::filesystem::path client_private_key;
};

Certificates certificates()
{
    const auto directory = test_data::directory();
    return {directory / "tls_channel_test_ca.pem",     directory / "tls_channel_test_server.pem",
            directory / "tls_channel_test_server.key", directory / "tls_channel_test_client_ca.pem",
            directory / "tls_channel_test_client.pem", directory / "tls_channel_test_client.key"};
}

void configure_server(asio::ssl::context &context, const Certificates &files)
{
    context.use_certificate_chain_file(files.server_certificate.string());
    context.use_private_key_file(files.server_private_key.string(), asio::ssl::context::pem);
    context.load_verify_file(files.client_ca.string());
    require(SSL_CTX_check_private_key(context.native_handle()) == 1, "Server certificate and key do not match");
}

void configure_client(asio::ssl::context &context, const Certificates &files)
{
    context.load_verify_file(files.server_ca.string());
    context.use_certificate_chain_file(files.client_certificate.string());
    context.use_private_key_file(files.client_private_key.string(), asio::ssl::context::pem);
    require(SSL_CTX_check_private_key(context.native_handle()) == 1, "Client certificate and key do not match");
}

std::uint16_t unused_tcp_port(asio::io_context &io)
{
    tcp::acceptor socket(io, tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    return socket.local_endpoint().port();
}

std::uint16_t unused_udp_port(asio::io_context &io)
{
    udp::socket socket(io, udp::endpoint(asio::ip::address_v4::loopback(), 0));
    return socket.local_endpoint().port();
}

AgentConfig client_config(std::uint16_t control_port)
{
    AgentConfig config;
    config.host = "127.0.0.1";
    config.port = control_port;
    config.connect_timeout = 1s;
    config.reconnect_initial_delay = 50ms;
    config.reconnect_max_delay = 200ms;
    // Establishment and UDP business idle have independent deadlines.
    config.relay_open_timeout = 1s;
    config.channel = test_tls::fast;
    return config;
}

asio::awaitable<void> udp_echo(udp::socket &socket)
{
    std::array<std::uint8_t, 65535> buffer{};
    for (;;)
    {
        udp::endpoint source;
        auto [read_error, size] =
            co_await socket.async_receive_from(asio::buffer(buffer), source, use_nothrow_awaitable);
        if (read_error)
        {
            co_return;
        }
        auto [write_error, sent] =
            co_await socket.async_send_to(asio::buffer(buffer.data(), size), source, use_nothrow_awaitable);
        if (write_error || sent != size)
        {
            co_return;
        }
    }
}

void wait_service(asio::io_context &control, asio::io_context &transfer, RelayAgent &agent, std::string name,
                  RelayProtocol protocol)
{
    for (int attempt = 0; attempt < 800; ++attempt)
    {
        const bool available = asio::co_spawn(control, [&agent, name, protocol]() -> asio::awaitable<bool> {
            const auto &locations = test_access::AgentControl_service_locations_(test_access::RelayAgent_control_(agent));
            const auto location = locations.find(ServiceKey{name, protocol});
            co_return location != locations.end() && !location->second.node.empty();
        }, asio::use_future).get();
        if (available)
        {
            // Drain the service availability post before sending a one-shot first packet.
            asio::co_spawn(transfer, []() -> asio::awaitable<void> { co_return; }, asio::use_future).get();
            return;
        }
        std::this_thread::sleep_for(10ms);
    }
    throw std::runtime_error("UDP service was not discovered");
}

void expect_round_trip(udp::socket &socket, const BytesBuf &payload)
{
    // Exactly one send: retries would hide a missing first-packet cache.
    socket.send(asio::buffer(payload));
    for (int poll = 0; poll < 200; ++poll)
    {
        std::array<std::uint8_t, 65535> received{};
        asio::error_code error;
        const auto size = socket.receive(asio::buffer(received), 0, error);
        if (!error)
        {
            require(size == payload.size() && std::equal(payload.begin(), payload.end(), received.begin()),
                    "UDP relay payload mismatch");
            return;
        }
        if (error != asio::error::would_block && error != asio::error::try_again)
            throw asio::system_error(error, "UDP relay receive failed");
        std::this_thread::sleep_for(10ms);
    }
    throw std::runtime_error("One-shot UDP request did not receive a reply");
}

void expect_drop(udp::socket &socket, const BytesBuf &payload)
{
    socket.send(asio::buffer(payload));
    for (int poll = 0; poll < 30; ++poll)
    {
        std::array<std::uint8_t, 65535> received{};
        asio::error_code error;
        socket.receive(asio::buffer(received), 0, error);
        if (!error)
        {
            throw std::runtime_error("UDP datagram expected to be dropped was forwarded");
        }
        if (error != asio::error::would_block && error != asio::error::try_again)
        {
            throw asio::system_error(error, "UDP relay drop check failed");
        }
        std::this_thread::sleep_for(10ms);
    }
}

} // namespace

int main(int argc, char **argv)
{
    try
    {
        const auto protocol = argc == 2 ? parse_relay_protocol(argv[1]) : RelayProtocol::Udp;
        const auto files = certificates();

        asio::ssl::context server_context(asio::ssl::context::tls_server);
        asio::ssl::context producer_context(asio::ssl::context::tls_client);
        asio::ssl::context consumer_context(asio::ssl::context::tls_client);
        configure_server(server_context, files);
        configure_client(producer_context, files);
        configure_client(consumer_context, files);

        asio::io_context port_io;
        const auto control_port = unused_tcp_port(port_io);
        const auto tcp_data_port = unused_tcp_port(port_io);
        const auto udp_data_port = unused_udp_port(port_io);
        const auto target_port = unused_udp_port(port_io);
        const auto forward_port = unused_udp_port(port_io);
        auto second_forward_port = unused_udp_port(port_io);
        while (second_forward_port == udp_data_port || second_forward_port == target_port ||
               second_forward_port == forward_port)
        {
            second_forward_port = unused_udp_port(port_io);
        }

        asio::io_context server_control_io(1);
        asio::io_context server_transfer_tcp_io(1);
        asio::io_context server_transfer_udp_io(1);
        TestClusterDataIO cluster_data;
        asio::io_context consumer_control_io(1);
        asio::io_context consumer_transfer_io(1);
        asio::io_context producer_control_io(1);
        asio::io_context producer_transfer_io(1);
        asio::io_context echo_io(1);

        udp::socket echo_socket(echo_io, udp::endpoint(asio::ip::address_v4::loopback(), target_port));
        asio::co_spawn(echo_io, udp_echo(echo_socket), asio::detached);
        std::thread echo_thread([&echo_io]() { echo_io.run(); });

        NodeConfig settings = make_test_node_config();
        settings.control.address = "127.0.0.1";
        settings.control.port = control_port;
        settings.tcp.address = "127.0.0.1";
        settings.tcp.port = tcp_data_port;
#if RELAYWEAVE_PLATFORM_LINUX
        settings.datagram.address = "127.0.0.3";
#else
        settings.datagram.address = "127.0.0.1";
#endif
        const auto relay_address = settings.datagram.address;
        settings.cluster.network_ports = test_node_address({{"default", "127.0.0.2"}, {"lo:host-a", relay_address}});
        settings.datagram.port = udp_data_port;
        settings.tcp.max_relays = 8;
        settings.datagram.max_relays = 8;
        settings.tcp.setup_timeout = 1s;
        settings.datagram.setup_timeout = 1s;
        settings.channel = test_tls::fast;
        settings.datagram.traffic.rx_bytes_per_second = 100000000;
        settings.datagram.traffic.rx_burst_bytes = DatagramHeader::maximum_user_payload;
        settings.datagram.traffic.tx_bytes_per_second = 100000000;
        settings.datagram.traffic.tx_burst_bytes = DatagramHeader::maximum_user_payload;
        RelayNode server(server_control_io, server_transfer_tcp_io,
                         server_transfer_udp_io, cluster_data.io, server_context, std::move(settings));
        server.start();
        auto control_work = asio::make_work_guard(server_control_io);
        std::thread server_control_thread([&server_control_io]() { server_control_io.run(); });
        std::thread server_transfer_tcp_thread([&server_transfer_tcp_io]() { server_transfer_tcp_io.run(); });
        std::thread server_transfer_udp_thread([&server_transfer_udp_io]() { server_transfer_udp_io.run(); });

        auto consumer_settings = client_config(control_port);
        consumer_settings.network_label = "lo:host-a";
        consumer_settings.udp_idle_timeout = 500ms;
        consumer_settings.forwards.push_back(
            AgentForwardConfig{"udp-echo", "127.0.0.1", forward_port, protocol});
        consumer_settings.forwards.push_back(
            AgentForwardConfig{"udp-echo", "127.0.0.1", second_forward_port, protocol});
        const auto self_forward_port = unused_udp_port(port_io);
        consumer_settings.services.push_back({"udp-self", "127.0.0.1", target_port, protocol});
        consumer_settings.forwards.push_back({"udp-self", "127.0.0.1", self_forward_port, protocol});
        RelayAgent consumer(consumer_control_io, consumer_transfer_io, consumer_context,
                                                    std::move(consumer_settings));
        auto consumer_control_work = asio::make_work_guard(consumer_control_io);
        auto consumer_transfer_work = asio::make_work_guard(consumer_transfer_io);
        consumer.start();
        std::thread consumer_control_thread([&consumer_control_io]() { consumer_control_io.run(); });
        std::thread consumer_transfer_thread([&consumer_transfer_io]() { consumer_transfer_io.run(); });

        auto producer_settings = client_config(control_port);
        producer_settings.network_label = "lo:host-a";
        producer_settings.services.push_back(
            AgentServiceConfig{"udp-echo", "127.0.0.1", target_port, protocol});
        RelayAgent producer(producer_control_io, producer_transfer_io, producer_context,
                                                    std::move(producer_settings));
        std::this_thread::sleep_for(200ms);
        auto producer_control_work = asio::make_work_guard(producer_control_io);
        auto producer_transfer_work = asio::make_work_guard(producer_transfer_io);
        producer.start();
        std::thread producer_control_thread([&producer_control_io]() { producer_control_io.run(); });
        std::thread producer_transfer_thread([&producer_transfer_io]() { producer_transfer_io.run(); });

        asio::io_context probe_io;
        udp::socket probe(probe_io, udp::endpoint(asio::ip::address_v4::loopback(), 0));
        probe.connect(udp::endpoint(asio::ip::address_v4::loopback(), forward_port));
        probe.non_blocking(true);
        udp::socket second_probe(probe_io, udp::endpoint(asio::ip::address_v4::loopback(), 0));
        second_probe.connect(udp::endpoint(asio::ip::address_v4::loopback(), second_forward_port));
        second_probe.non_blocking(true);

        udp::socket self_probe(probe_io, udp::endpoint(asio::ip::address_v4::loopback(), 0));
        self_probe.connect(udp::endpoint(asio::ip::address_v4::loopback(), self_forward_port));
        self_probe.non_blocking(true);

        wait_service(consumer_control_io, consumer_transfer_io, consumer, "udp-echo", protocol);
        wait_service(consumer_control_io, consumer_transfer_io, consumer, "udp-self", protocol);
        const BytesBuf maximum_payload(DatagramHeader::maximum_user_payload, 0x5a);
        expect_round_trip(probe, maximum_payload);
        expect_round_trip(self_probe, maximum_payload);
        if (protocol == RelayProtocol::Dtls)
        {
            for (const std::size_t size : {1, 1280, 1400, 1500, 4096, 16376, 16377, 32768, 65467, 65499})
            {
                BytesBuf data(size);
                for (std::size_t i = 0; i < size; ++i)
                {
                    data[i] = static_cast<std::uint8_t>(i * 17 + i / 16376);
                }
                expect_round_trip(probe, data);
            }
        }
        asio::co_spawn(consumer_transfer_io, test_agent::check_network(consumer, relay_address), asio::use_future).get();
        asio::co_spawn(producer_transfer_io, test_agent::check_network(producer, relay_address), asio::use_future).get();

        const BytesBuf oversized_payload(DatagramHeader::maximum_user_payload + 1, 0x6b);
        expect_drop(probe, oversized_payload);

        const BytesBuf payload{'u', 'd', 'p', '-', 'r', 'e', 'l', 'a', 'y'};
        expect_round_trip(probe, payload);
        expect_round_trip(second_probe, payload);

        udp::socket same_ip(probe_io, udp::endpoint(asio::ip::address_v4::loopback(), 0));
        udp::socket other_client(probe_io, udp::endpoint(asio::ip::make_address(alternate_udp_client), 0));
        for (auto *client : {&same_ip, &other_client})
        {
            client->connect(probe.remote_endpoint());
            client->non_blocking(true);
            expect_round_trip(*client, BytesBuf{});
        }
        // Keep all three clients live and interleave them after the last sender changed.
        expect_round_trip(probe, payload);
        expect_round_trip(same_ip, BytesBuf{1, 3, 5});
        expect_round_trip(other_client, BytesBuf{2, 4, 6});
        expect_round_trip(probe, payload);

        // Idle cancellation must release the real Node pair and both Agent roles, including self-service.
        bool drained = false;
        for (int attempt = 0; attempt < 200; ++attempt)
        {
            std::this_thread::sleep_for(10ms);
            const auto node_empty = asio::co_spawn(server_control_io, [&]() -> asio::awaitable<bool> {
                co_return test_access::RelayNode_relay_sessions_(server).empty();
            }, asio::use_future).get();
            const auto consumer_empty = asio::co_spawn(consumer_transfer_io, [&]() -> asio::awaitable<bool> {
                co_return test_access::Forwarder_relays_(test_access::RelayAgent_forwarder_(consumer)).empty();
            }, asio::use_future).get();
            const auto producer_empty = asio::co_spawn(producer_transfer_io, [&]() -> asio::awaitable<bool> {
                co_return test_access::Forwarder_relays_(test_access::RelayAgent_forwarder_(producer)).empty();
            }, asio::use_future).get();
            if (node_empty && consumer_empty && producer_empty)
            {
                drained = true;
                break;
            }
        }
        require(drained, "UDP idle did not release both Agents and the Node pair");
        expect_round_trip(probe, payload);
        expect_round_trip(self_probe, payload);

        const auto original_probe_port = probe.local_endpoint().port();
        probe.close();
        auto rebound_probe_port = unused_udp_port(port_io);
        while (rebound_probe_port == original_probe_port)
        {
            rebound_probe_port = unused_udp_port(port_io);
        }
        probe.open(udp::v4());
        probe.bind(udp::endpoint(asio::ip::address_v4::loopback(), rebound_probe_port));
        probe.connect(udp::endpoint(asio::ip::address_v4::loopback(), forward_port));
        probe.non_blocking(true);
        expect_round_trip(probe, payload);

        const auto attach_shaped_payload = WireMessage::pack(RelayAttach::to_msg({RelayAttach::Producer, 7, 9}));
        expect_round_trip(probe, attach_shaped_payload);

        producer.stop();
        producer_transfer_work.reset();
        producer_transfer_thread.join();
        producer_control_work.reset();
        producer_control_thread.join();
        std::this_thread::sleep_for(300ms);

        asio::io_context replacement_control_io(1);
        asio::io_context replacement_transfer_io(1);
        asio::ssl::context replacement_context(asio::ssl::context::tls_client);
        configure_client(replacement_context, files);
        auto replacement_settings = client_config(control_port);
        replacement_settings.network_label = "lo:host-a";
        replacement_settings.services.push_back(
            AgentServiceConfig{"udp-echo", "127.0.0.1", target_port, protocol});
        RelayAgent replacement(replacement_control_io, replacement_transfer_io,
                                                       replacement_context, std::move(replacement_settings));
        auto replacement_control_work = asio::make_work_guard(replacement_control_io);
        auto replacement_transfer_work = asio::make_work_guard(replacement_transfer_io);
        replacement.start();
        std::thread replacement_control_thread([&replacement_control_io]() { replacement_control_io.run(); });
        std::thread replacement_transfer_thread([&replacement_transfer_io]() { replacement_transfer_io.run(); });
        // A cached service location is not a registration acknowledgement from the replacement Producer.
        bool registered = false;
        for (int attempt = 0; attempt < 200; ++attempt)
        {
            registered = asio::co_spawn(server_control_io, [&]() -> asio::awaitable<bool> {
                co_return test_access::RelayNode_registry_(server).find_service("udp-echo").has_value();
            }, asio::use_future).get();
            if (registered)
                break;
            std::this_thread::sleep_for(10ms);
        }
        require(registered, "Replacement UDP Producer did not register");
        wait_service(consumer_control_io, consumer_transfer_io, consumer, "udp-echo", protocol);
        expect_round_trip(probe, payload);
        expect_round_trip(second_probe, payload);

        replacement.stop();
        consumer.stop();
        server.stop();
        asio::post(echo_io, [&echo_socket]() {
            asio::error_code ignored;
            echo_socket.close(ignored);
        });
        replacement_transfer_work.reset();
        replacement_transfer_thread.join();
        replacement_control_work.reset();
        replacement_control_thread.join();
        consumer_transfer_work.reset();
        consumer_transfer_thread.join();
        consumer_control_work.reset();
        consumer_control_thread.join();
        server_transfer_tcp_thread.join();
        server_transfer_udp_thread.join();
        cluster_data.join();
        control_work.reset();
        server_control_thread.join();
        echo_thread.join();

        std::cout << "[PASS] " << relay_protocol_name(protocol) << " one-shot setup, client endpoints and lifecycle\n";
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return 1;
    }
}
