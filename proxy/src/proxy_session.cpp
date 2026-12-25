#include "proxy_session.h"
#include "http_proxy.h"
#include "socks5.h"
#include "tls_channel.h"
#include "xfr_channel.h"
#include "asio/experimental/parallel_group.hpp"
#include <algorithm>

using tcp = asio::ip::tcp;
using Clock = std::chrono::steady_clock;

ProxySession::ProxySession(tcp::socket client, ProxyProtocol protocol, const ProxyConfig &config,
                           ProxyResolver &resolver)
    : client_(std::move(client)), upstream_(client_.get_executor()), resolver_(resolver),
      timer_(client_.get_executor()), protocol_(protocol), config_(config), peer_(socket_peer(client_))
{
    asio::error_code ignored;
    client_.set_option(tcp::no_delay(true), ignored);
}

void ProxySession::cancel() noexcept
{
    if (datagrams_)
    {
        datagrams_->cancel();
    }
    timer_.cancel();
    asio::error_code ignored;
    if (alternative_)
    {
        alternative_->close(ignored);
    }
    client_.close(ignored);
    upstream_.close(ignored);
}

asio::awaitable<asio::error_code> ProxySession::connect_upstream(const ProxyTarget &target)
{
    const auto deadline = Clock::now() + config_.connect_timeout;
    asio::error_code error;
    const bool restricted = protocol_ == ProxyProtocol::Socks5 && config_.socks5_targets.has_value();
    const auto denied = [&](const asio::ip::address &address) {
        return !config_.socks5_targets->contains({address, target.port});
    };
    if (target.domain.empty())
    {
        if (restricted && denied(target.address))
        {
            co_return asio::error::access_denied;
        }
        const auto [ec] = co_await upstream_.async_connect({target.address, target.port},
                                                          asio::cancel_at(deadline, use_nothrow_awaitable));
        error = ec;
    }
    else
    {
        auto result = co_await resolver_.resolve(target.domain, timer_, deadline);
        error = result.error;
        if (!error && client_.is_open())
        {
            if (restricted)
            {
                std::erase_if(result.addresses, denied);
                if (result.addresses.empty())
                {
                    co_return asio::error::access_denied;
                }
            }
            error = co_await connect_addresses(result.addresses, target.port, deadline);
        }
    }
    if (!client_.is_open())
    {
        co_return asio::error::operation_aborted;
    }
    if (error == asio::error::operation_aborted)
    {
        co_return asio::error::timed_out;
    }
    if (!error)
    {
        asio::error_code ignored;
        upstream_.set_option(tcp::no_delay(true), ignored);
    }
    co_return error;
}

asio::awaitable<asio::error_code> ProxySession::connect_addresses(const std::vector<asio::ip::address> &addresses,
                                                                   std::uint16_t port, ProxyDeadline deadline)
{
    std::vector<tcp::endpoint> first;
    std::vector<tcp::endpoint> second;
    for (const auto &address : addresses)
    {
        auto &family = address.is_v4() == addresses.front().is_v4() ? first : second;
        family.emplace_back(address, port);
    }
    auto connect = [&](tcp::socket &socket, const auto &endpoints) -> asio::awaitable<asio::error_code> {
        if (Clock::now() >= deadline)
        {
            co_return asio::error::timed_out;
        }
        const auto [error, endpoint] = co_await asio::async_connect(
            socket, endpoints, asio::cancel_at(deadline, use_nothrow_awaitable));
        co_return error;
    };
    if (second.empty())
    {
        co_return co_await connect(upstream_, first);
    }

    const auto executor = client_.get_executor();
    alternative_.emplace(executor);
    ScopeGuard release([this] { alternative_.reset(); });
    const auto now = Clock::now();
    timer_.expires_at(std::min(now + std::chrono::milliseconds(200), now + (deadline - now) / 2));
    tcp::socket *winner = nullptr;
    bool primary_finished = false;
    auto attempt = [&](bool primary) -> asio::awaitable<asio::error_code> {
        if (!primary && !primary_finished)
        {
            co_await timer_.async_wait(use_nothrow_awaitable);
        }
        if (winner || !client_.is_open())
        {
            co_return asio::error::operation_aborted;
        }
        auto &socket = primary ? upstream_ : *alternative_;
        const auto error = co_await connect(socket, primary ? first : second);
        if (primary)
        {
            primary_finished = true;
            timer_.cancel();
        }
        if (!error && !winner)
        {
            winner = &socket;
            asio::error_code ignored;
            (primary ? *alternative_ : upstream_).close(ignored);
        }
        co_return error;
    };
    const auto [order, ex1, ec1, ex2, ec2] = co_await asio::experimental::make_parallel_group(
        asio::co_spawn(executor, attempt(true), asio::deferred),
        asio::co_spawn(executor, attempt(false), asio::deferred))
        .async_wait(asio::experimental::wait_for_all(), asio::use_awaitable);
    if (ex1 || ex2)
    {
        std::rethrow_exception(ex1 ? ex1 : ex2);
    }
    if (!winner)
    {
        co_return order[1] == 0 ? ec1 : ec2;
    }
    if (winner == &*alternative_)
    {
        upstream_ = std::move(*alternative_);
    }
    co_return asio::error_code{};
}

asio::awaitable<void> ProxySession::run_udp(const ProxyTarget &target)
{
    datagrams_.emplace(client_, config_, resolver_);
    const auto code = co_await datagrams_->open(target);
    if (!client_.is_open())
    {
        co_return;
    }
    const auto bound = code ? asio::ip::udp::endpoint{} : datagrams_->endpoint();
    const auto user = user_field();
    if (code)
    {
        PROXY_ERROR_PRINT("Proxy UDP associate failed socks5 peer=%s%s code=%u", peer_.c_str(), user.c_str(),
                          static_cast<unsigned int>(code));
    }
    const auto deadline = Clock::now() + (code ? std::chrono::seconds(1) : config_.handshake_timeout);
    if (!(co_await socks5::reply(client_, code, deadline, {bound.address(), bound.port()})) || code)
    {
        co_return;
    }
    PROXY_INFO_PRINT("Proxy [+] socks5 udp peer=%s%s relay=%s", peer_.c_str(), user.c_str(), socket_peer(bound).c_str());
    ScopeGuard log_closed([&] { PROXY_INFO_PRINT("Proxy [x] socks5 udp peer=%s%s", peer_.c_str(), user.c_str()); });
    co_await datagrams_->run();
}

asio::awaitable<void> ProxySession::run()
{
    const bool http = protocol_ == ProxyProtocol::Http;
    const auto timeout = config_.handshake_timeout;
    const auto deadline = Clock::now() + timeout;
    std::optional<ProxyRequest> request;
    try
    {
        if (http)
        {
            request = co_await http_proxy::negotiate(client_, config_.http.max_header_bytes, deadline);
        }
        else
        {
            request = co_await socks5::negotiate(client_, deadline, config_.socks5_auth, username_);
        }
    }
    catch (const asio::system_error &failure)
    {
        const auto error = failure.code();
        if (error == asio::error::operation_aborted || error == asio::error::eof ||
            error == asio::error::connection_reset || error == asio::error::broken_pipe)
        {
            co_return;
        }
        throw;
    }
    if (!request || !client_.is_open())
    {
        co_return;
    }
    if (request->mode == ProxyRequest::Mode::UdpAssociate)
    {
        if (!config_.socks5_allow_udp)
        {
            PROXY_ERROR_PRINT("Proxy UDP associate denied socks5 peer=%s%s", peer_.c_str(), user_field().c_str());
            co_await socks5::reply(client_, 0x02, deadline);
            co_return;
        }
        co_await run_udp(request->target);
        co_return;
    }
    const auto &target = request->target;
    const auto user = user_field();
    if (auto error = co_await connect_upstream(target); error)
    {
        if (error == asio::error::operation_aborted)
        {
            co_return;
        }
        PROXY_ERROR_PRINT("Proxy connect failed %s%s -> %s:%u reason=%s", protocol_name(), user.c_str(),
                          target.host().c_str(), static_cast<unsigned int>(target.port), error.message().c_str());
        if (http)
        {
            co_await http_proxy::send_error(client_, error == asio::error::timed_out ? 504 : 502);
        }
        else
        {
            co_await socks5::reply(client_, socks5::reply_for(error), Clock::now() + std::chrono::seconds(1));
        }
        co_return;
    }

    const auto destination = target.host() + ":" + std::to_string(target.port);
    PROXY_INFO_PRINT("Proxy [+] %s peer=%s%s target=%s", protocol_name(), peer_.c_str(), user.c_str(), destination.c_str());
    ScopeGuard log_closed([&] {
        PROXY_INFO_PRINT("Proxy [x] %s peer=%s%s target=%s", protocol_name(), peer_.c_str(), user.c_str(), destination.c_str());
    });
    const auto reply_deadline = Clock::now() + timeout;
    if (request->mode == ProxyRequest::Mode::HttpForward)
    {
        co_await http_proxy::forward(client_, upstream_, std::move(request->http), reply_deadline);
        co_return;
    }
    if (http)
    {
        co_await http_proxy::establish(client_, upstream_, *request->http, reply_deadline);
    }
    else
    {
        asio::error_code error;
        const auto bound = upstream_.local_endpoint(error);
        if (!(co_await socks5::reply(client_, error ? 1 : 0, reply_deadline, bound)) || error)
        {
            co_return;
        }
    }
    request.reset();
    co_await relay_tcp(client_, upstream_);
}
