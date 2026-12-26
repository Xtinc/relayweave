#pragma once

#include "tls_test_config.h"
#include <algorithm>

namespace test_control
{
using namespace std::chrono_literals;
using tcp = asio::ip::tcp;

inline const njson &params_of(const CtrlMessage &message)
{
    return config::message_params(message);
}

inline asio::awaitable<std::shared_ptr<TLSChannel>> connect_control(asio::ssl::context &context, std::uint16_t port)
{
    const auto executor = co_await asio::this_coro::executor;
    tcp::socket socket(executor);
    co_await socket.async_connect(tcp::endpoint(asio::ip::address_v4::loopback(), port),
                                  asio::cancel_after(1s, asio::use_awaitable));
    auto channel = std::make_shared<TLSChannel>(std::move(socket), context, TLSChannelRole::C, test_tls::fast);
    co_await channel->start("127.0.0.1");
    co_await test_tls::identify(*channel);
    co_return channel;
}

inline asio::awaitable<CtrlMessage> receive_command(
    const std::shared_ptr<TLSChannel> &channel, std::string expected,
    std::chrono::steady_clock::duration timeout = std::chrono::steady_clock::duration::max())
{
    auto message = co_await channel->async_receive(timeout);
    if (message.command != expected)
        throw std::runtime_error("Expected " + expected + ", received " + message.command);
    co_return message;
}

// Socket reads can precede send completion and the next bandwidth sample.
inline asio::awaitable<njson> wait_for_traffic(const std::shared_ptr<TLSChannel> &monitor,
                                               std::string service, std::string protocol,
                                               std::uint64_t expected_rx, std::uint64_t expected_tx)
{
    using clock = std::chrono::steady_clock;
    asio::steady_timer retry(co_await asio::this_coro::executor);
    const auto deadline = clock::now() + 2s;
    for (unsigned request = 10000; clock::now() < deadline; ++request)
    {
        monitor->send(CtrlMessage{"server.traffic", njson{{"request_id", request}}});
        const auto reply = co_await receive_command(monitor, "server.traffic.reported", deadline - clock::now());
        const auto &params = params_of(reply);
        if (params.at("request_id") != request)
            throw std::runtime_error("Traffic request correlation lost");
        const auto &services = params.at("services");
        const auto stats = std::ranges::find_if(services, [&](const njson &item) {
            return item.at("service") == service && item.at("protocol") == protocol;
        });
        if (stats == services.end())
            throw std::runtime_error("Missing traffic for " + service);
        const auto rx = stats->at("rx_bytes").get<std::uint64_t>();
        const auto tx = stats->at("tx_bytes").get<std::uint64_t>();
        if (rx > expected_rx || tx > expected_tx)
            throw std::runtime_error("Payload bytes overcounted for " + service);
        if (rx == expected_rx && tx == expected_tx && stats->at("rx_bytes_per_second").get<std::uint64_t>() > 0 &&
            stats->at("tx_bytes_per_second").get<std::uint64_t>() > 0)
            co_return services;

        retry.expires_after(50ms);
        co_await retry.async_wait(asio::use_awaitable);
    }
    throw std::runtime_error("Missing payload totals or bandwidth sample for " + service);
}
} // namespace test_control
