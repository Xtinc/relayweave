#include "proxy_resolver.h"
#include "tls_channel.h"
#include <algorithm>
#include <list>

using tcp = asio::ip::tcp;

/**
 * @brief Share a resolver and borrowed timers until the last waiter detaches.
 * @details The completion holds only a weak reference because system DNS can outlive the server.
 */
struct ProxyResolver::Query
{
    explicit Query(asio::any_io_executor executor) : resolver(executor) {}
    tcp::resolver resolver;
    std::list<asio::steady_timer *> waiters;
    bool cached = false;
    Result result{asio::error::operation_aborted, {}};
};

ProxyResolver::ProxyResolver(Clock::duration ttl)
    : positive_(512, std::min(ttl, Clock::duration(std::chrono::seconds(30))))
{
}

asio::awaitable<ProxyResolver::Result> ProxyResolver::resolve(const std::string &host, asio::steady_timer &waiter,
                                                             Clock::time_point deadline)
{
    const auto now = Clock::now();
    if (now >= deadline)
    {
        co_return Result{asio::error::timed_out, {}};
    }
    if (auto hit = positive_.get(host, now))
    {
        co_return *hit;
    }
    if (auto error = negative_.get(host, now))
    {
        co_return Result{*error, {}};
    }

    auto &slot = pending_[host];
    if (!slot)
    {
        slot = std::make_shared<Query>(waiter.get_executor());
    }
    auto query = slot;
    if (query->result.resolved_at != Clock::time_point{})
    {
        co_return query->result;
    }
    const auto entry = query->waiters.insert(query->waiters.end(), &waiter);
    ScopeGuard detach([&] {
        query->waiters.erase(entry);
        if (query->waiters.empty())
        {
            pending_.erase(host);
        }
    });
    if (query->waiters.size() == 1)
    {
        auto complete = [weak = std::weak_ptr(query)](asio::error_code error, tcp::resolver::results_type entries) {
            if (auto active = weak.lock())
            {
                auto &result = active->result;
                result.error = error;
                result.resolved_at = Clock::now();
                for (const auto &address : entries)
                {
                    result.addresses.push_back(address.endpoint().address());
                }
                for (auto *timer : active->waiters)
                {
                    timer->cancel();
                }
            }
        };
        query->resolver.async_resolve(host, "0", std::move(complete));
    }

    waiter.expires_at(deadline);
    const auto [error] = co_await waiter.async_wait(use_nothrow_awaitable);
    if (!error)
    {
        co_return Result{asio::error::timed_out, {}};
    }
    const auto &result = query->result;
    if (!query->cached)
    {
        if (!result.error)
        {
            positive_.put(host, result, result.resolved_at);
            query->cached = true;
        }
        else if (result.error == asio::error::host_not_found)
        {
            negative_.put(host, result.error, result.resolved_at);
            query->cached = true;
        }
    }
    co_return result;
}
