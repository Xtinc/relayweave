#include "datagram_session.h"
#include "udp_receive_buffer.h"
#include "datagram_forwarder.h"
#include "icmp.h"
#include "platform.h"
#include <algorithm>
#include <cassert>

using Clock = std::chrono::steady_clock;

DatagramSession::DatagramSession(DatagramForwarder &owner, Start start)
    : AgentSession(owner, std::move(start)), datagram_(owner), sockets(datagram_.executor())
{
}

void DatagramSession::configure(const njson &params, bool multi)
{
    const auto header = DatagramHeader::encode(config::require_unsigned(params, "session_id", true));
    sockets.channel.configure(header, multi ? LnkFrameHeader::maximum_payload : DatagramHeader::maximum_user_payload);
}

void DatagramSession::activate(const njson &params)
{
    sockets.channel.activate(sockets.transfer, UdpLimits::read(params), producer());
}

void DatagramSession::on_start()
{
    if (!forward)
    {
        return;
    }
    auto &clients = datagram_.datagram_forwards_[*forward].clients;
    if (!clients.emplace(sockets.local_peer, this).second)
    {
        throw std::logic_error("duplicate UDP client");
    }
    ++datagram_.udp_opening_;
}

void DatagramSession::on_ready() noexcept
{
    if (forward)
    {
        release_opening();
    }
}

void DatagramSession::release_opening() noexcept
{
    assert(datagram_.udp_opening_ > 0);
    --datagram_.udp_opening_;
}

void DatagramSession::on_finish() noexcept
{
    if (!forward)
    {
        return;
    }
    auto &clients = datagram_.datagram_forwards_[*forward].clients;
    const auto client = clients.find(sockets.local_peer);
    if (client != clients.end() && client->second == this)
    {
        if (!ready())
        {
            release_opening();
        }
        clients.erase(client);
    }
    sockets.first_packet.reset();
}

void DatagramSession::close_transport()
{
    sockets.resolver.cancel();
    asio::error_code ignored;
    sockets.transfer.close(ignored);
    if (sockets.target)
    {
        sockets.target->close(ignored);
    }
}

asio::awaitable<void> DatagramSession::connect_udp_target()
{
    auto endpoints = co_await sockets.resolver.async_resolve(
        target->target_host, std::to_string(target->target_port),
        asio::cancel_after(remaining(datagram_.config_.connect_timeout), asio::use_awaitable));
    throw_if_cancelled();
    const auto address = endpoints.begin()->endpoint();
    sockets.target.emplace(datagram_.executor());
    sockets.target->open(address.protocol());
    udp_buffer::configure<udp_buffer::Role::Target>(*sockets.target);
    sockets.target->connect(address);
}

asio::awaitable<void> DatagramSession::attach_transport(RelayAttach attachment, asio::any_io_executor probes)
{
    const auto timeout = datagram_.config_.connect_timeout;
    if (target && service.protocol == RelayProtocol::Udp)
    {
        co_await connect_udp_target();
    }
    auto endpoints = co_await sockets.resolver.async_resolve(
        endpoint->address, std::to_string(endpoint->port),
        asio::cancel_after(remaining(timeout), asio::use_awaitable));
    throw_if_cancelled();

    const auto address = endpoints.begin()->endpoint();
    sockets.transfer.open(address.protocol());
    udp_buffer::configure<udp_buffer::Role::Transfer>(sockets.transfer);
    sockets.transfer.connect(address);
    auto message = RelayAttach::to_msg(attachment);
    if (address.address().is_v4())
    {
        auto mtu = co_await asio::co_spawn(probes, ICMP::estimate(address.address().to_v4(), deadline),
                                            asio::use_awaitable);
        throw_if_cancelled();
#if RELAYWEAVE_PLATFORM_LINUX
        int route_mtu = 0;
        socklen_t length = sizeof(route_mtu);
        if (::getsockopt(sockets.transfer.native_handle(), IPPROTO_IP, IP_MTU, &route_mtu, &length) == 0 &&
            route_mtu >= PathMTU::minimum && route_mtu < mtu)
        {
            mtu = static_cast<std::uint16_t>(route_mtu);
        }
#endif
        const auto access = UdpLimits::budget(mtu, false);
        UdpLimits{access, access}.write(*message.params);
    }
    const auto frame = WireMessage::pack(std::move(message));
    while (!tunnel_ready() && reason.empty())
    {
        if (Clock::now() >= deadline)
        {
            throw std::runtime_error("relay.ready timed out");
        }
        const auto sent = co_await sockets.transfer.async_send(asio::buffer(frame),
                                                              asio::cancel_at(deadline, asio::use_awaitable));
        if (sent != frame.size())
        {
            throw std::runtime_error("truncated relay.attach");
        }
        if (tunnel_ready() || !reason.empty())
        {
            break;
        }
        changed.expires_at(std::min(deadline, Clock::now() + std::chrono::milliseconds(500)));
        co_await changed.async_wait(use_nothrow_awaitable);
    }
}

asio::awaitable<void> DatagramSession::establish()
{
    sockets.dtls = std::make_unique<DtlsChannel>(*datagram_.dtls_context_, sockets.channel, producer(), service.service);
    const auto until = Clock::now() + datagram_.config_.channel.handshake_timeout;
    co_await sockets.dtls->handshake(sockets.transfer, deadline, until,
                                     [this](PeerIdentity identity) { authorize(std::move(identity)); });
    if (producer())
    {
        co_await connect_udp_target();
        co_await sockets.dtls->confirm(sockets.transfer, deadline);
    }
}

bool DatagramSession::active_datagram() const
{
    return ready() && reason.empty() && !sockets.first_packet;
}

asio::awaitable<void> DatagramSession::send_local_datagram(std::span<const std::uint8_t> payload)
{
    if (!active_datagram())
    {
        co_return;
    }
    try
    {
        if (co_await sockets.send(payload))
        {
            sockets.last_activity = Clock::now();
        }
    }
    catch (const std::exception &error)
    {
        fail("send relay datagram: " + std::string(error.what()));
    }
}

void DatagramSession::expire_datagram(Clock::time_point cutoff)
{
    if (active_datagram() && sockets.last_activity <= cutoff)
    {
        cancel("UDP idle timeout");
    }
}

asio::awaitable<void> DatagramSession::transfer_data(std::string &)
{
    if (sockets.dtls)
    {
        return relay_datagrams(*sockets.dtls);
    }
    return relay_datagrams(sockets.channel);
}

asio::awaitable<void> DatagramSession::relay_datagrams(auto &channel)
{
    if (producer())
    {
        co_await relay_udp_connected(*sockets.target, sockets.transfer, channel);
        co_return;
    }

    co_await channel.send(sockets.transfer, *sockets.first_packet);
    sockets.first_packet.reset();
    sockets.last_activity = Clock::now();

    while (reason.empty())
    {
        const auto payload = co_await channel.receive(sockets.transfer);
        if (!reason.empty())
        {
            co_return;
        }
        sockets.last_activity = Clock::now();
        const auto sent = co_await datagram_.send_local_reply(*forward, payload, sockets.local_peer);
        if (sent != payload.size())
        {
            throw std::runtime_error("truncated local datagram");
        }
    }
}
