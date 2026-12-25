#ifndef RELAYWEAVE_PROXY_CONFIG_H
#define RELAYWEAVE_PROXY_CONFIG_H

#include "socks5_auth.h"
#include <asio/ip/tcp.hpp>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <set>
#include <string>

/** @brief Configure a numeric TCP listener. Port zero marks an omitted listener internally. */
struct ProxyListenerConfig
{
    std::string address;
    std::uint16_t port = 0;
};

/** @brief Bound the HTTP header and chunk parsing buffer for this listener. */
struct HttpProxyListenerConfig : ProxyListenerConfig
{
    std::size_t max_header_bytes = 32 * 1024;
};

/** @brief Store listener settings and limits shared by sessions of one proxy server. */
struct ProxyConfig
{
    std::size_t max_connections = 512;
    std::chrono::steady_clock::duration handshake_timeout = std::chrono::seconds(10);
    std::chrono::steady_clock::duration connect_timeout = std::chrono::seconds(10);
    std::size_t udp_max_targets = 256;
    std::chrono::steady_clock::duration udp_target_timeout = std::chrono::seconds(60);
    ProxyListenerConfig socks5;
    Socks5Auth socks5_auth;
    bool socks5_allow_udp = true;
    std::optional<std::set<asio::ip::tcp::endpoint>> socks5_targets;
    HttpProxyListenerConfig http;
};

/**
 * @brief Validate the proxy settings and initialize logging before starting the server.
 * @param path JSON configuration file.
 * @return Settings for at least one enabled listener.
 * @throws std::exception If the file cannot be read or the settings are invalid.
 */
ProxyConfig load_proxy_config(const std::filesystem::path &path);

/** @brief Select the negotiation protocol of a configured listener. */
enum class ProxyProtocol
{
    Http,
    Socks5,
};

/**
 * @brief Format the listener protocol for diagnostics.
 * @param protocol Negotiation protocol.
 * @return Static protocol name.
 */
const char *proxy_protocol_name(ProxyProtocol protocol) noexcept;

#endif
