#ifndef RELAYWEAVE_PROXY_SESSION_H
#define RELAYWEAVE_PROXY_SESSION_H

#include "proxy_config.h"
#include "proxy_resolver.h"
#include "proxy_request.h"
#include "socks5_udp.h"

/**
 * @brief Own one client and its TCP or UDP forwarding state on the server executor.
 * @details ProxyServer owns the session through completion. Only its slot index can change.
 */
class ProxySession
{
  public:
    /**
     * @brief Adopt an accepted TCP client.
     * @param client Connected socket transferred to this session.
     * @param protocol Negotiation protocol of the accepting listener.
     * @param config Server settings borrowed through completion.
     * @param resolver Server DNS cache borrowed through completion.
     */
    ProxySession(asio::ip::tcp::socket client, ProxyProtocol protocol, const ProxyConfig &config,
                 ProxyResolver &resolver);
    /** @brief Negotiate once and drain all forwarding tasks before returning. */
    asio::awaitable<void> run();
    /** @brief Cancel outstanding I/O without releasing the server slot. */
    void cancel() noexcept;

  private:
    const char *protocol_name() const noexcept { return proxy_protocol_name(protocol_); }
    std::string user_field() const { return username_.empty() ? std::string{} : " user=" + username_; }
    asio::awaitable<asio::error_code> connect_upstream(const ProxyTarget &target);
    /** @brief Race one socket per family, preserving address order and the shared deadline. */
    asio::awaitable<asio::error_code> connect_addresses(const std::vector<asio::ip::address> &addresses,
                                                         std::uint16_t port, ProxyDeadline deadline);
    asio::awaitable<void> run_udp(const ProxyTarget &target);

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
    std::string username_;
    std::optional<Socks5UdpAssociation> datagrams_;
};

#endif
