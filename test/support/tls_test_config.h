#pragma once

#include "tls_channel.h"
#include <chrono>
#include <stdexcept>

namespace test_tls
{
using namespace std::chrono_literals;

// A channel can outlive the helper coroutine that connects it.
inline constexpr TLSChannelConfig defaults{};
inline constexpr TLSChannelConfig fast{
    .handshake_timeout = 2s,
    .disconnect_timeout = 2s,
    .heartbeat_interval = 100ms,
    .heartbeat_timeout = 2s,
};
inline constexpr TLSChannelConfig cluster{
    .handshake_timeout = 1s,
    .disconnect_timeout = 200ms,
    .heartbeat_interval = 100ms,
    .heartbeat_timeout = 2s,
};

inline asio::awaitable<void> identify(TLSChannel &channel)
{
    channel.send(CtrlMessage{CtrlCommand::ServerIdentify, njson::object()});
    if ((co_await channel.async_receive(2s)).type() != CtrlCommand::ServerIdentified)
        throw std::runtime_error("Expected server.identified");
}

inline asio::awaitable<void> expect_closed(TLSChannel &channel, std::chrono::steady_clock::duration timeout)
{
    try
    {
        co_await channel.async_receive(timeout);
    }
    catch (const asio::system_error &error)
    {
        if (error.code() == asio::experimental::error::channel_closed ||
            error.code() == asio::experimental::error::channel_cancelled)
            co_return;
        throw;
    }
    throw std::runtime_error("Received a control message instead of channel closure");
}
} // namespace test_tls
