#ifndef RELAYWEAVE_SOCKS5_H
#define RELAYWEAVE_SOCKS5_H

#include "proxy_request.h"
#include "socks5_auth.h"
#include <array>
#include <span>

namespace socks5
{
/** @brief Own a numeric SOCKS5 header with three prefix bytes reserved before ATYP. */
struct Header
{
    std::array<std::uint8_t, 22> bytes{};
    std::size_t size = 0;
};

/**
 * @brief Encode a numeric endpoint for TCP replies or UDP packets.
 * @param address IPv4 or IPv6 address.
 * @param port Host-order port.
 * @return Header with a zero prefix and the encoded length.
 */
Header encode(const asio::ip::address &address, std::uint16_t port);

/**
 * @brief Read an address and port beginning at ATYP.
 * @param address_and_payload Input span advanced past the port on success.
 * @return Decoded target or an empty result for invalid or truncated input.
 */
std::optional<ProxyTarget> decode(std::span<const std::uint8_t> &address_and_payload);

/**
 * @brief Map an upstream failure to a SOCKS5 reply.
 * @param error DNS or connection error.
 * @return SOCKS5 failure code.
 */
std::uint8_t reply_for(const asio::error_code &error);

/**
 * @brief Write a SOCKS5 command reply.
 * @param client Borrowed client socket.
 * @param code SOCKS5 reply code, zero for success.
 * @param deadline Absolute write deadline.
 * @param bound Local endpoint to advertise.
 * @return True if the complete reply was written.
 */
asio::awaitable<bool> reply(asio::ip::tcp::socket &client, std::uint8_t code, ProxyDeadline deadline,
                            asio::ip::tcp::endpoint bound = {});

/**
 * @brief Negotiate the configured authentication method and read a CONNECT or UDP ASSOCIATE command.
 * @param client Borrowed client socket on the proxy executor.
 * @param deadline Shared deadline for method selection, authentication and the command.
 * @param auth Server credentials, consulted after reading the complete password.
 * @param username Session identity, set before sending a successful RFC 1929 reply.
 * @return Accepted request or an empty result on protocol rejection.
 */
asio::awaitable<std::optional<ProxyRequest>> negotiate(asio::ip::tcp::socket &client,
                                                       ProxyDeadline deadline, const Socks5Auth &auth,
                                                       std::string &username);
}

#endif
