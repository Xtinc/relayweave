#ifndef RELAYWEAVE_SOCKS5_UDP_H
#define RELAYWEAVE_SOCKS5_UDP_H

#include "asio.hpp"
#include "lru_cache.h"
#include "proxy_request.h"
#include "proxy_resolver.h"
#include <deque>
#include <span>
#include <string>
#include <vector>

struct ProxyConfig;

/**
 * @brief Own one SOCKS5 UDP association, its sockets and bounded target caches on the Proxy executor.
 * @details ProxySession owns this object and the borrowed TCP control connection through run().
 * Client packets enter a dedicated relay socket; target replies enter separate outbound sockets.
 * Closing the TCP connection or cancelling the owner terminates and drains all receive tasks.
 */
class Socks5UdpAssociation
{
  public:
    /**
     * @brief Prepare an association without opening sockets.
     * @param control Borrowed negotiated TCP connection, valid through run().
     * @param resolver Server-wide address lookup cache.
     * @param config Proxy limits, copied where needed during construction.
     */
    Socks5UdpAssociation(asio::ip::tcp::socket &control, const ProxyConfig &config, ProxyResolver &resolver);
    /**
     * @brief Validate the expected client endpoint and bind UDP relay sockets.
     * @param target Expected client address and port. Zero permits the TCP peer or learns its UDP port.
     * @return SOCKS reply code; zero indicates that endpoint() is ready.
     */
    asio::awaitable<std::uint8_t> open(const ProxyTarget &target);
    /** @brief Read the relay address advertised to the client. @return Bound UDP endpoint. */
    asio::ip::udp::endpoint endpoint() const { return bound_; }
    /**
     * @brief Run independent TCP lifetime, client receive and target receive chains, draining siblings on exit.
     * @pre Called on the Proxy executor after open() succeeds; the owner remains alive until completion.
     */
    asio::awaitable<void> run();
    /** @brief Cancel resolution and close every UDP socket on the Proxy executor. */
    void cancel() noexcept;

  private:
    /** @brief Await TCP closure and cancel the associated datagram operations. */
    asio::awaitable<void> watch_control();
    /** @brief Validate client datagrams, resolve destinations and send their payloads. */
    asio::awaitable<void> receive_client();
    /** @brief Own one address family socket and wake its receiver after a successful bind. */
    struct Outbound
    {
        explicit Outbound(asio::any_io_executor executor)
            : socket(executor), ready(executor, asio::steady_timer::time_point::max()) {}
        asio::ip::udp::socket socket;
        asio::steady_timer ready;
        bool attempted = false;
        bool open(asio::ip::udp family);
    };
    asio::awaitable<void> receive_target(Outbound &outbound);

    /** @brief Send to a canonical address. The optional deferred retry borrows the payload until completion. */
    auto send_target(const asio::ip::address &address, std::uint16_t port, std::span<const std::uint8_t> payload);
    /** @brief Copy cache misses within both packet and byte limits. */
    void queue_lookup(const ProxyTarget &target, std::span<const std::uint8_t> payload);
    /**
     * @brief Resolve queued packets by host across ports while the relay is open.
     * @details Timer cancellation also signals new work. Recheck the queue after each suspended send.
     */
    asio::awaitable<void> resolve_pending();

    /** @brief Retain a DNS cache miss and its original deadline while queued. */
    struct PendingPacket
    {
        std::string domain;
        std::uint16_t port;
        std::vector<std::uint8_t> payload;
        std::chrono::steady_clock::time_point deadline;
    };

    asio::ip::tcp::socket &control_;
    asio::ip::udp::socket relay_;
    asio::ip::udp::endpoint bound_;
    asio::ip::address peer_address_;
    Outbound outbound_v4_;
    Outbound outbound_v6_;
    ProxyResolver &resolver_;
    asio::steady_timer wake_resolver_;
    std::deque<PendingPacket> pending_;
    std::size_t queued_bytes_ = 0;
    asio::ip::udp::endpoint client_;
    std::chrono::steady_clock::duration resolve_timeout_;
    LRUCache<std::string, asio::ip::address> resolved_;
    LRUCache<asio::ip::udp::endpoint, bool> targets_;
};

#endif
