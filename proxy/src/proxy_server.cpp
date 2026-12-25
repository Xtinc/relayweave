#include "proxy_server.h"
#include "proxy_session.h"
#include "tls_channel.h"

using tcp = asio::ip::tcp;

ProxyServer::~ProxyServer() = default;

ProxyServer::ProxyServer(asio::io_context &io, ProxyConfig config)
    : executor_(io.get_executor()), config_(std::move(config)), resolver_(config_.udp_target_timeout)
{
}

void ProxyServer::start()
{
    if (started_)
    {
        throw std::logic_error("RelayWeave Proxy can only be started once");
    }
    std::vector<Listener> listeners;
    const auto listen = [&](const ProxyListenerConfig &config, ProxyProtocol protocol) {
        if (config.port)
        {
            tcp::acceptor acceptor(executor_, {asio::ip::make_address(config.address), config.port});
            listeners.push_back({std::move(acceptor), asio::steady_timer(executor_), protocol});
        }
    };
    listen(config_.socks5, ProxyProtocol::Socks5);
    listen(config_.http, ProxyProtocol::Http);
    if (listeners.empty())
    {
        throw std::logic_error("at least one proxy listener is required");
    }
    listeners_ = std::move(listeners);
    started_ = true;
    running_ = true;
    for (auto &listener : listeners_)
    {
        const auto protocol = listener.protocol;
        const auto &config = protocol == ProxyProtocol::Http ? config_.http : config_.socks5;
        PROXY_INFO_PRINT("Proxy listening %s %s:%u", proxy_protocol_name(protocol), config.address.c_str(),
                         static_cast<unsigned int>(config.port));
        asio::co_spawn(executor_, accept_loop(listener), [protocol](std::exception_ptr failure) {
            if (failure)
            {
                PROXY_ERROR_PRINT("Proxy accept stopped %s reason=%s", proxy_protocol_name(protocol),
                                  exception_description(failure).c_str());
            }
        });
    }
}

void ProxyServer::reload_socks5_auth()
{
    auto &auth = config_.socks5_auth;
    if (auth.file().empty())
    {
        return;
    }
    Socks5Auth next(auth.file());
    for (const auto &session : sessions_)
    {
        if (!session->username_.empty() && !auth.unchanged(session->username_, next))
        {
            session->cancel();
        }
    }
    auth = std::move(next);
    PROXY_INFO_PRINT("SOCKS5 credentials reloaded");
}

void ProxyServer::stop()
{
    if (!running_)
    {
        return;
    }
    running_ = false;
    asio::error_code ignored;
    for (auto &listener : listeners_)
    {
        listener.acceptor.close(ignored);
        listener.retry.cancel();
    }
    for (const auto &session : sessions_)
    {
        session->cancel();
    }
    PROXY_INFO_PRINT("Proxy stopping");
}

asio::awaitable<void> ProxyServer::accept_loop(Listener &listener)
{
    auto &[acceptor, retry, protocol] = listener;
    using Clock = std::chrono::steady_clock;
    Clock::time_point next_error{};
    Clock::time_point next_rejection{};
    const auto should_log = [](Clock::time_point &next) {
        const auto now = Clock::now();
        if (now < next)
        {
            return false;
        }
        next = now + std::chrono::seconds(1);
        return true;
    };
    while (running_)
    {
        auto [error, socket] = co_await acceptor.async_accept(asio::as_tuple(asio::use_awaitable));
        if (!running_)
        {
            co_return;
        }
        if (error)
        {
            if (should_log(next_error))
            {
                PROXY_ERROR_PRINT("Proxy accept failed %s reason=%s", proxy_protocol_name(protocol),
                                  error.message().c_str());
            }
            retry.expires_after(std::chrono::milliseconds(100));
            co_await retry.async_wait(use_nothrow_awaitable);
            continue;
        }
        if (sessions_.size() >= config_.max_connections)
        {
            if (should_log(next_rejection))
            {
                PROXY_ERROR_PRINT("Proxy rejected %s active=%zu limit=%zu", proxy_protocol_name(protocol),
                                  sessions_.size(), config_.max_connections);
            }
            continue;
        }

        auto owned = std::make_unique<ProxySession>(std::move(socket), protocol, config_, resolver_);
        auto *session = owned.get();
        session->slot_ = sessions_.size();
        sessions_.push_back(std::move(owned));
        ScopeGuard rollback([this] { sessions_.pop_back(); });
        asio::co_spawn(executor_, session->run(),
                       [this, session](std::exception_ptr failure) { session_finished(*session, failure); });
        rollback.dismiss();
    }
}

void ProxyServer::session_finished(ProxySession &session, std::exception_ptr failure)
{
    if (failure && session.client_.is_open())
    {
        PROXY_ERROR_PRINT("Proxy session failed %s peer=%s%s reason=%s", session.protocol_name(),
                          session.peer_.c_str(), session.user_field().c_str(), exception_description(failure).c_str());
    }
    const auto slot = session.slot_;
    if (slot + 1 != sessions_.size())
    {
        sessions_[slot].swap(sessions_.back());
        sessions_[slot]->slot_ = slot;
    }
    sessions_.pop_back();
}
