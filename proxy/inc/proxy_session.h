#pragma once

#include "proxy_server.h"
#include "proxy_request.h"
#include "socks5_udp.h"

const char *proxy_protocol_name(ProxyProtocol protocol);

class ProxySession
{
  public:
    ProxySession(asio::ip::tcp::socket client, ProxyProtocol protocol, const ProxyConfig &config,
                 ProxyResolver &resolver);
    asio::awaitable<void> run();
    void cancel() noexcept;

  private:
    const char *protocol_name() const noexcept { return proxy_protocol_name(protocol_); }
    asio::awaitable<asio::error_code> connect_upstream(const ProxyTarget &target);
    asio::awaitable<asio::error_code> connect_addresses(const std::vector<asio::ip::address> &addresses,
                                                         std::uint16_t port, ProxyDeadline deadline);
    asio::awaitable<void> run_udp(const ProxyTarget &target);

    // Only the owning server moves a session's slot. Its heap address stays stable.
    friend class ProxyServer;
    std::size_t slot_ = 0;
    asio::ip::tcp::socket client_;
    asio::ip::tcp::socket upstream_;
    ProxyResolver &resolver_;
    asio::steady_timer timer_;
    std::optional<asio::ip::tcp::socket> alternative_;
    ProxyProtocol protocol_;
    const ProxyConfig &config_;
    std::string peer_;
    std::optional<Socks5UdpAssociation> datagrams_;
};
