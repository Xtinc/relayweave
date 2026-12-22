#pragma once

#include "proxy_request.h"
#include <array>
#include <span>

namespace socks5
{
// Both TCP replies and UDP packets have three prefix bytes before ATYP.
struct Header
{
    std::array<std::uint8_t, 22> bytes{};
    std::size_t size = 0;
};

Header encode(const asio::ip::address &address, std::uint16_t port);
std::optional<ProxyTarget> decode(std::span<const std::uint8_t> &address_and_payload);
std::uint8_t reply_for(const asio::error_code &error);
asio::awaitable<bool> reply(asio::ip::tcp::socket &client, std::uint8_t code, ProxyDeadline deadline,
                            asio::ip::tcp::endpoint bound = {});
asio::awaitable<std::optional<ProxyRequest>> negotiate(asio::ip::tcp::socket &client,
                                                       ProxyDeadline deadline);
}
