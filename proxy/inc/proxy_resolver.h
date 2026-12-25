#ifndef RELAYWEAVE_PROXY_RESOLVER_H
#define RELAYWEAVE_PROXY_RESOLVER_H

#include "asio.hpp"
#include "lru_cache.h"
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

/**
 * @brief Share DNS queries and address caches across sessions on one server executor.
 * @details The server owns the resolver. Callers retain their ports and UDP reply authorizations.
 */
class ProxyResolver
{
  public:
    using Clock = std::chrono::steady_clock;
    /** @brief Copy a query outcome and its original completion time to each waiter. */
    struct Result
    {
        asio::error_code error;
        std::vector<asio::ip::address> addresses;
        Clock::time_point resolved_at{};
    };

    /**
     * @brief Initialize the positive and negative caches.
     * @param ttl Positive entry lifetime, capped at 30 seconds.
     */
    explicit ProxyResolver(Clock::duration ttl);

    /**
     * @brief Resolve a host or join its pending query on the server executor.
     * @param host Name borrowed until this call completes.
     * @param waiter Caller-owned timer reserved for this wait. Cancellation wakes only this caller.
     * @param deadline Absolute deadline for this caller.
     * @return Addresses in resolver order or an error, including timeout or cancellation.
     */
    asio::awaitable<Result> resolve(const std::string &host, asio::steady_timer &waiter, Clock::time_point deadline);

  private:
    struct Query;
    std::unordered_map<std::string, std::shared_ptr<Query>> pending_;
    LRUCache<std::string, Result> positive_;
    LRUCache<std::string, asio::error_code> negative_{128, std::chrono::seconds(2)};
};

#endif
