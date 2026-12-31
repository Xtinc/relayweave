#include "stream_session.h"
#include "stream_forwarder.h"
#include "icmp.h"

using Clock = std::chrono::steady_clock;

StreamSession::StreamSession(StreamForwarder &owner, Start start)
    : AgentSession(owner, std::move(start)), sockets(owner.executor())
{
}

StreamSession::StreamSession(StreamForwarder &owner, Start start, asio::ip::tcp::socket local)
    : StreamSession(owner, std::move(start))
{
    sockets.local = std::move(local);
}

void StreamSession::close_transport()
{
    sockets.resolver.cancel();
    asio::error_code ignored;
    sockets.local.close(ignored);
    if (sockets.tls)
    {
        sockets.tls->lowest_layer().close(ignored);
    }
    else
    {
        sockets.transfer.close(ignored);
    }
}

asio::awaitable<void> StreamSession::attach_transport(RelayAttach attachment, asio::any_io_executor probes)
{
    const auto timeout = owner.config.connect_timeout;
    if (target && service.protocol != RelayProtocol::Tls)
    {
        co_await connect_target();
    }
    {
        const auto endpoints = co_await sockets.resolver.async_resolve(
            asio::ip::tcp::v4(), endpoint->address, std::to_string(endpoint->port),
            asio::cancel_after(remaining(timeout), asio::use_awaitable));
        co_await connect_relay(sockets.transfer, endpoints, remaining(timeout), probes);
    }
    attachment.connection_id.emplace();
    co_await asio::async_read(sockets.transfer, asio::buffer(*attachment.connection_id),
                              asio::cancel_at(deadline, asio::use_awaitable));
    throw_if_cancelled();
    if (!send_control(RelayAttach::to_msg(attachment)))
    {
        throw std::runtime_error("primary control unavailable for attachment");
    }
    while (!tunnel_ready() && !cancelled())
    {
        if (Clock::now() >= deadline)
        {
            throw std::runtime_error("relay.ready timed out");
        }
        co_await changed.async_wait(use_nothrow_awaitable);
    }
}

asio::awaitable<void> StreamSession::connect_target()
{
    const auto timeout = owner.config.connect_timeout;
    const auto endpoints =
        co_await sockets.resolver.async_resolve(target->target_host, std::to_string(target->target_port),
                                                asio::cancel_after(remaining(timeout), asio::use_awaitable));
    co_await asio::async_connect(sockets.local, endpoints, asio::cancel_after(remaining(timeout), asio::use_awaitable));
}

asio::awaitable<void> StreamSession::establish()
{
    sockets.tls.emplace(std::move(sockets.transfer), static_cast<StreamForwarder &>(owner).tls_context());
    auto &tls = *sockets.tls;
    tls.next_layer().set_option(asio::ip::tcp::no_delay(true));
    const auto timeout = remaining(owner.config.channel.handshake_timeout);
    co_await tls.async_handshake(producer() ? asio::ssl::stream_base::server : asio::ssl::stream_base::client,
                                 asio::cancel_after(timeout, asio::use_awaitable));
    authorize(peer_identity(tls.native_handle()));
    std::array<std::uint8_t, 4> header;
    std::array<std::uint8_t, 1> confirmation{1};
    if (producer())
    {
        co_await asio::async_read(tls, asio::buffer(header), asio::cancel_at(deadline, asio::use_awaitable));
        const auto size = decode_tls_data_size(header);
        if (size != service.service.size())
        {
            throw std::runtime_error("TLS service mismatch");
        }
        std::string requested(size, '\0');
        co_await asio::async_read(tls, asio::buffer(requested), asio::cancel_at(deadline, asio::use_awaitable));
        if (requested != service.service)
        {
            throw std::runtime_error("TLS service mismatch");
        }
        co_await connect_target();
        co_await asio::async_write(tls, asio::buffer(confirmation), asio::cancel_at(deadline, asio::use_awaitable));
    }
    else
    {
        header = encode_tls_data_size(service.service.size());
        const std::array<asio::const_buffer, 2> request{asio::buffer(header), asio::buffer(service.service)};
        co_await asio::async_write(tls, request, asio::cancel_at(deadline, asio::use_awaitable));
        co_await asio::async_read(tls, asio::buffer(confirmation), asio::cancel_at(deadline, asio::use_awaitable));
        if (confirmation[0] != 1)
        {
            throw std::runtime_error("TLS service rejected");
        }
    }
}

asio::awaitable<void> StreamSession::finish_tls()
{
    auto &tls = *sockets.tls;
    const auto finish_deadline = Clock::now() + owner.config.channel.disconnect_timeout;
    co_await tls.async_shutdown(asio::cancel_at(finish_deadline, asio::use_awaitable));
    tls.next_layer().shutdown(asio::ip::tcp::socket::shutdown_send);
    std::array<std::uint8_t, 1> tail;
    const auto [error, size] = co_await tls.next_layer().async_read_some(
        asio::buffer(tail), asio::cancel_at(finish_deadline, use_nothrow_awaitable));
    if (error != asio::error::eof || size != 0 || SSL_pending(tls.native_handle()) != 0)
    {
        throw std::runtime_error("TLS carrier did not end cleanly");
    }
}

asio::awaitable<void> StreamSession::transfer_data(std::string &stage)
{
    if (sockets.tls)
    {
        co_await relay_tls(sockets.local, *sockets.tls);
        stage = "TLS shutdown";
        co_await finish_tls();
    }
    else
    {
        co_await relay_tcp(sockets.local, sockets.transfer);
    }
}
