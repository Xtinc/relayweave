#include "tls_credentials.h"
#include "node_test_config.h"
#include "relay_node.h"
#include "relay_agent.h"

#include <array>
#include <chrono>
#include <future>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <thread>

namespace
{
using namespace std::chrono_literals;
using tcp = asio::ip::tcp;

void require(bool condition, const std::string &message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

std::uint16_t unused_port(asio::io_context &io)
{
    tcp::acceptor acceptor(io, tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    return acceptor.local_endpoint().port();
}

TLSChannelConfig channel_config()
{
    TLSChannelConfig config;
    config.handshake_timeout = 1s;
    config.disconnect_timeout = 1s;
    config.heartbeat_interval = 100ms;
    config.heartbeat_timeout = 2s;
    return config;
}

NodeConfig server_config(std::uint16_t control_port, std::uint16_t transfer_port)
{
    NodeConfig config = make_test_node_config();
    config.control.address = "127.0.0.1";
    config.control.port = control_port;
    config.tcp.address = "127.0.0.1";
    config.tcp.port = transfer_port;
    config.datagram.address = "127.0.0.1";
    config.datagram.port = transfer_port;
    config.tcp.setup_timeout = 1s;
    config.datagram.setup_timeout = 1s;
    config.channel = channel_config();
    return config;
}

AgentConfig client_config(std::uint16_t control_port)
{
    AgentConfig config;
    config.host = "127.0.0.1";
    config.port = control_port;
    config.connect_timeout = 500ms;
    config.reconnect_initial_delay = 50ms;
    config.reconnect_max_delay = 200ms;
    config.relay_open_timeout = 1s;
    config.channel = channel_config();
    return config;
}

asio::awaitable<void> echo_session(tcp::socket socket)
{
    std::array<std::uint8_t, 4096> buffer{};
    for (;;)
    {
        auto [read_error, length] = co_await socket.async_read_some(asio::buffer(buffer), use_nothrow_awaitable);
        if (read_error == asio::error::eof)
        {
            asio::error_code ignored;
            socket.shutdown(tcp::socket::shutdown_send, ignored);
            co_return;
        }
        if (read_error)
        {
            co_return;
        }
        auto [write_error, _] =
            co_await asio::async_write(socket, asio::buffer(buffer.data(), length), use_nothrow_awaitable);
        if (write_error)
        {
            co_return;
        }
    }
}

asio::awaitable<void> echo_accept_loop(tcp::acceptor &acceptor)
{
    for (;;)
    {
        auto [error, socket] = co_await acceptor.async_accept(use_nothrow_awaitable);
        if (error)
        {
            co_return;
        }
        asio::co_spawn(acceptor.get_executor(), echo_session(std::move(socket)), asio::detached);
    }
}

asio::awaitable<void> relay_round_trip(std::uint16_t forward_port)
{
    const auto executor = co_await asio::this_coro::executor;
    tcp::socket socket(executor);
    co_await socket.async_connect(tcp::endpoint(asio::ip::address_v4::loopback(), forward_port),
                                  asio::cancel_after(500ms, asio::use_awaitable));
    const std::string payload = "client reconnect payload";
    co_await asio::async_write(socket, asio::buffer(payload), asio::cancel_after(1s, asio::use_awaitable));
    std::string received(payload.size(), '\0');
    co_await asio::async_read(socket, asio::buffer(received), asio::cancel_after(1s, asio::use_awaitable));
    require(received == payload, "Relay round trip payload mismatch");
}

asio::awaitable<std::shared_ptr<tcp::socket>> open_active_relay(std::uint16_t forward_port)
{
    const auto executor = co_await asio::this_coro::executor;
    auto socket = std::make_shared<tcp::socket>(executor);
    co_await socket->async_connect(tcp::endpoint(asio::ip::address_v4::loopback(), forward_port),
                                   asio::cancel_after(500ms, asio::use_awaitable));
    const std::string payload = "active relay";
    co_await asio::async_write(*socket, asio::buffer(payload), asio::cancel_after(1s, asio::use_awaitable));
    std::string received(payload.size(), '\0');
    co_await asio::async_read(*socket, asio::buffer(received), asio::cancel_after(1s, asio::use_awaitable));
    require(received == payload, "Active relay setup payload mismatch");
    co_return socket;
}

asio::awaitable<void> require_relay_closed(const std::shared_ptr<tcp::socket> &socket)
{
    std::array<std::uint8_t, 1> byte{};
    auto [error, _] =
        co_await socket->async_read_some(asio::buffer(byte), asio::cancel_after(2s, use_nothrow_awaitable));
    require(error && error != asio::error::timed_out && error != asio::error::operation_aborted,
            "Active relay survived its control epoch");
}

void wait_for_round_trip(asio::io_context &io, std::uint16_t forward_port)
{
    std::string last_failure;
    for (int attempt = 0; attempt < 80; ++attempt)
    {
        auto result = asio::co_spawn(io, relay_round_trip(forward_port), asio::use_future);
        try
        {
            result.get();
            return;
        }
        catch (const std::exception &exception)
        {
            last_failure = exception.what();
            std::this_thread::sleep_for(100ms);
        }
    }
    throw std::runtime_error("Relay did not become ready: " + last_failure);
}
void exercise_reconnect(bool interrupt_start)
{
    struct Interrupted {};
    TestClusterDataIO agent_udp;
    std::thread control_thread;
    std::thread transfer_thread;
    std::thread server_udp_thread;
    try
    {
        auto server_context = test_tls::endpoint("server", test_tls::client_ca);
        auto producer_context = test_tls::endpoint("producer");
        auto consumer_context = test_tls::endpoint("client");
        asio::io_context control_io(1);
        asio::io_context transfer_io(1);
        asio::io_context server_udp_io(1);
        TestClusterDataIO cluster_data;
        auto control_work = asio::make_work_guard(control_io);
        auto transfer_work = asio::make_work_guard(transfer_io);
        const auto control_port = unused_port(control_io);
        auto transfer_port = unused_port(transfer_io);
        while (transfer_port == control_port)
        {
            transfer_port = unused_port(transfer_io);
        }
        auto target_port = unused_port(transfer_io);
        while (target_port == control_port || target_port == transfer_port)
        {
            target_port = unused_port(transfer_io);
        }
        auto forward_port = unused_port(transfer_io);
        while (forward_port == control_port || forward_port == transfer_port || forward_port == target_port)
        {
            forward_port = unused_port(transfer_io);
        }

        tcp::acceptor echo_acceptor(transfer_io, tcp::endpoint(asio::ip::address_v4::loopback(), target_port));
        asio::co_spawn(transfer_io, echo_accept_loop(echo_acceptor), asio::detached);

        RelayNode server(control_io, transfer_io, server_udp_io, cluster_data.io, server_context,
                         server_config(control_port, transfer_port));
        std::optional<RelayNode> replacement;

        auto producer_settings = client_config(control_port);
        producer_settings.services.push_back(AgentServiceConfig{"echo", "127.0.0.1", target_port});
        RelayAgent producer(control_io, transfer_io, agent_udp.io, producer_context, std::move(producer_settings));
        auto consumer_settings = client_config(control_port);
        consumer_settings.forwards.push_back(AgentForwardConfig{"echo", "127.0.0.1", forward_port});
        RelayAgent consumer(control_io, transfer_io, agent_udp.io, consumer_context, std::move(consumer_settings));
        ScopeGuard thread_cleanup([&]() noexcept {
            control_io.stop();
            transfer_io.stop();
            server_udp_io.stop();
            cluster_data.io.stop();
            agent_udp.io.stop();
            if (transfer_thread.joinable())
            {
                transfer_thread.join();
            }
            if (server_udp_thread.joinable())
            {
                server_udp_thread.join();
            }
            cluster_data.join();
            agent_udp.join();
            if (control_thread.joinable())
            {
                control_thread.join();
            }
        });
        // Simulate partial startup while the fixture's UDP worker is already live.
        if (interrupt_start)
            throw Interrupted{};
        server.start();
        producer.start();
        consumer.start();
        control_thread = std::thread([&control_io]() { control_io.run(); });
        transfer_thread = std::thread([&transfer_io]() { transfer_io.run(); });
        server_udp_thread = std::thread([&server_udp_io]() { server_udp_io.run(); });
        wait_for_round_trip(control_io, forward_port);

        auto active_relay_result =
            asio::co_spawn(control_io, open_active_relay(forward_port), asio::use_future);
        auto active_relay = active_relay_result.get();
        server.stop();
        server_udp_thread.join();
        auto active_relay_closed =
            asio::co_spawn(control_io, require_relay_closed(active_relay), asio::use_future);
        active_relay_closed.get();
        active_relay.reset();
        server_udp_io.restart();
        replacement.emplace(control_io, transfer_io, server_udp_io, cluster_data.io,
                            server_context, server_config(control_port, transfer_port));
        asio::post(control_io, asio::use_future([&] { replacement->start(); })).get();
        server_udp_thread = std::thread([&server_udp_io]() { server_udp_io.run(); });
        wait_for_round_trip(control_io, forward_port);

        consumer.stop();
        producer.stop();
        replacement->stop();
        asio::post(transfer_io, [&echo_acceptor]() {
            asio::error_code ignored;
            echo_acceptor.close(ignored);
        });
        transfer_work.reset();
        server_udp_thread.join();
        transfer_thread.join();
        cluster_data.join();
        agent_udp.join();
        control_work.reset();
        control_thread.join();
        thread_cleanup.dismiss();
    }
    catch (const Interrupted &)
    {
        require(agent_udp.io.stopped() && !agent_udp.thread.joinable(),
                "Exception cleanup left the Agent UDP worker running");
    }
}
} // namespace

int main()
{
    try
    {
        exercise_reconnect(true);
        exercise_reconnect(false);
        std::cout << "[PASS] Client forwarding survives control server restart\n";
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return 1;
    }
}
