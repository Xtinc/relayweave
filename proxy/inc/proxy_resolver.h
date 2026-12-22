#pragma once

#include "asio.hpp"
#include "lru_cache.h"
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

// Accessed only on the server executor. Ports and UDP reply authorization are never shared.
class ProxyResolver
{
  public:
    using Clock = std::chrono::steady_clock;
    struct Result
    {
        asio::error_code error;
        std::vector<asio::ip::address> addresses;
        Clock::time_point resolved_at{};
    };

    explicit ProxyResolver(Clock::duration ttl);
    asio::awaitable<Result> resolve(const std::string &host, asio::steady_timer &waiter, Clock::time_point deadline);

  private:
    struct Query;
    std::unordered_map<std::string, std::shared_ptr<Query>> pending_;
    LRUCache<std::string, Result> positive_;
    LRUCache<std::string, asio::error_code> negative_{128, std::chrono::seconds(2)};
};
