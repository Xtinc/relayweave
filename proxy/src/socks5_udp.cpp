#include "socks5.h"
#include "platform.h"
#include "socks5_udp.h"
#include "proxy_config.h"
#include "tls_channel.h"
#include "asio/experimental/parallel_group.hpp"
#include <algorithm>
#include <array>
#include <optional>
#include <span>
#include <tuple>
#include <vector>

namespace
{
using udp = asio::ip::udp;
constexpr std::size_t maximum_datagram = 65507;
constexpr std::size_t maximum_pending_packets = 32;
constexpr std::size_t maximum_pending_bytes = 128 * 1024;

/**
 * @brief Retain one received packet until its send completes on the proxy executor.
 * @details Linux leases storage only after readiness and caches up to 16 idle buffers per thread.
 */
struct Datagram
{
    using Storage = std::array<std::uint8_t, maximum_datagram + 1>;
    using ReceiveResult = std::tuple<asio::error_code, std::size_t>;
    udp::endpoint source;
#if RELAYWEAVE_PLATFORM_LINUX
    inline static thread_local std::array<std::unique_ptr<Storage>, 16> pool;
    inline static thread_local std::size_t available = 0;
    std::unique_ptr<Storage> storage;
    ~Datagram()
    {
        if (storage && available < pool.size())
        {
            pool[available++] = std::move(storage);
        }
    }

    /** @brief Receive one packet and return the socket error and byte count together. */
    asio::awaitable<ReceiveResult> receive(udp::socket &socket)
    {
        const auto [wait_error] = co_await socket.async_wait(udp::socket::wait_read, use_nothrow_awaitable);
        if (wait_error)
        {
            co_return ReceiveResult{wait_error, 0};
        }
        storage = available ? std::move(pool[--available]) : std::make_unique_for_overwrite<Storage>();
        asio::error_code error;
        const auto size = socket.receive_from(asio::buffer(*storage), source, 0, error);
        co_return ReceiveResult{error, size};
    }
    const auto *data() const { return storage->data(); }
#else
    Storage storage;
    /** @brief Receive one packet and return the socket error and byte count together. */
    asio::awaitable<ReceiveResult> receive(udp::socket &socket)
    {
        co_return co_await socket.async_receive_from(asio::buffer(storage), source, use_nothrow_awaitable);
    }
    const auto *data() const { return storage.data(); }
#endif
};

/** @brief Try a nonblocking Linux send before waiting asynchronously for kernel queue space. */
template <class Buffers>
asio::awaitable<asio::error_code> send_datagram(udp::socket &socket, const Buffers &buffers, const udp::endpoint &target)
{
#if RELAYWEAVE_PLATFORM_LINUX
    asio::error_code error;
    socket.send_to(buffers, target, 0, error);
    if (error != asio::error::would_block)
    {
        co_return error;
    }
#endif
    const auto [send_error, sent] = co_await socket.async_send_to(buffers, target, use_nothrow_awaitable);
    co_return send_error;
}

/** @brief Normalize IPv4-mapped TCP peer addresses before checking client identity. */
asio::ip::address canonical_address(asio::ip::address address)
{
    if (address.is_v6() && address.to_v6().is_v4_mapped())
    {
        const auto bytes = address.to_v6().to_bytes();
        return asio::ip::address_v4({bytes[12], bytes[13], bytes[14], bytes[15]});
    }
    return address;
}

bool bind_udp(udp::socket &socket, const udp::endpoint &endpoint, bool v6_only = false)
{
    asio::error_code error;
    socket.open(endpoint.protocol(), error);
    if (error)
    {
        return false;
    }
    if (v6_only)
    {
        socket.set_option(asio::ip::v6_only(true), error);
    }
    if (!error)
    {
        socket.bind(endpoint, error);
    }
#if RELAYWEAVE_PLATFORM_LINUX
    if (!error)
    {
        socket.non_blocking(true, error);
    }
#endif
    if (error)
    {
        socket.close(error);
        return false;
    }
    return true;
}
} // namespace

bool Socks5UdpAssociation::Outbound::open(udp family)
{
    if (!attempted)
    {
        attempted = true;
        if (bind_udp(socket, {family, 0}, family == udp::v6()))
        {
            ready.cancel();
        }
    }
    return socket.is_open();
}

Socks5UdpAssociation::Socks5UdpAssociation(asio::ip::tcp::socket &control, const ProxyConfig &config,
                                         ProxyResolver &resolver)
    : control_(control), relay_(control.get_executor()), outbound_v4_(control.get_executor()),
      outbound_v6_(control.get_executor()), resolver_(resolver), wake_resolver_(control.get_executor()),
      resolve_timeout_(config.connect_timeout), resolved_(config.udp_max_targets, config.udp_target_timeout),
      targets_(config.udp_max_targets, config.udp_target_timeout)
{
}

asio::awaitable<std::uint8_t> Socks5UdpAssociation::open(const ProxyTarget &target)
{
    asio::error_code error;
    const auto peer = control_.remote_endpoint(error);
    if (error)
    {
        co_return 0x01;
    }
    peer_address_ = canonical_address(peer.address());
    client_ = {peer.address(), target.port};
    if (target.domain.empty())
    {
        if (!target.address.is_unspecified() && canonical_address(target.address) != peer_address_)
        {
            co_return 0x02;
        }
    }
    else
    {
        const auto result = co_await resolver_.resolve(
            target.domain, wake_resolver_, std::chrono::steady_clock::now() + resolve_timeout_);
        if (result.error || std::ranges::none_of(result.addresses, [this](const auto &address) {
                return canonical_address(address) == peer_address_;
            }))
        {
            co_return 0x02;
        }
    }
    const auto local = control_.local_endpoint(error);
    if (error || !bind_udp(relay_, {local.address(), 0}))
    {
        co_return 0x01;
    }
    bound_ = relay_.local_endpoint(error);
    if (error || (!outbound_v4_.open(udp::v4()) && !outbound_v6_.open(udp::v6())))
    {
        co_return 0x01;
    }
    co_return 0x00;
}

void Socks5UdpAssociation::cancel() noexcept
{
    wake_resolver_.cancel();
    if (!relay_.is_open())
    {
        return;
    }
    asio::error_code ignored;
    relay_.close(ignored);
    control_.cancel(ignored);
    for (auto *outbound : {&outbound_v4_, &outbound_v6_})
    {
        outbound->ready.cancel();
        outbound->socket.close(ignored);
    }
}

asio::awaitable<void> Socks5UdpAssociation::watch_control()
{
    std::array<std::uint8_t, 512> buffer;
    while (relay_.is_open())
    {
        const auto [error, size] = co_await control_.async_read_some(asio::buffer(buffer), use_nothrow_awaitable);
        if (error || size == 0)
        {
            co_return;
        }
    }
}

asio::awaitable<void> Socks5UdpAssociation::run()
{
    const auto supervise = [this](asio::awaitable<void> task) -> asio::awaitable<void> {
        ScopeGuard stop([this] { cancel(); });
        co_await std::move(task);
    };
    const auto spawn = [executor = control_.get_executor(), &supervise](asio::awaitable<void> task) {
        return asio::co_spawn(executor, supervise(std::move(task)), asio::deferred);
    };
    std::array receivers{spawn(watch_control()), spawn(resolve_pending()), spawn(receive_client()),
                         spawn(receive_target(outbound_v4_)), spawn(receive_target(outbound_v6_))};
    const auto [order, failures] = co_await asio::experimental::make_parallel_group(std::move(receivers))
        .async_wait(asio::experimental::wait_for_one(), asio::use_awaitable);
    for (const auto index : order)
    {
        if (!failures[index])
        {
            continue;
        }
        try
        {
            std::rethrow_exception(failures[index]);
        }
        catch (const asio::system_error &failure)
        {
            if (failure.code() != asio::error::operation_aborted && failure.code() != asio::error::bad_descriptor)
            {
                throw;
            }
        }
    }
}

asio::awaitable<void> Socks5UdpAssociation::receive_client()
{
    while (relay_.is_open())
    {
        Datagram packet;
        const auto [error, size] = co_await packet.receive(relay_);
        const auto &source = packet.source;
        if (error == asio::error::would_block || error == asio::error::message_size)
        {
            continue;
        }
        if (error)
        {
            throw asio::system_error(error);
        }
        if (size > maximum_datagram || canonical_address(source.address()) != peer_address_ ||
            (client_.port() != 0 && source.port() != client_.port()))
        {
            continue;
        }
        if (size < 4 || packet.data()[0] || packet.data()[1] || packet.data()[2])
        {
            continue;
        }
        std::span<const std::uint8_t> payload(packet.data() + 3, size - 3);
        const auto target = socks5::decode(payload);
        if (!target || !target->port)
        {
            continue;
        }
        client_ = source;
        const auto *address = target->domain.empty() ? &target->address : resolved_.get(target->domain);
        if (!address)
        {
            queue_lookup(*target, payload);
            continue;
        }
        co_await send_target({*address, target->port}, payload);
    }
}

asio::awaitable<void> Socks5UdpAssociation::send_target(udp::endpoint destination, std::span<const std::uint8_t> payload)
{
    destination.address(canonical_address(destination.address()));
    if (!relay_.is_open() || destination.address().is_unspecified() || destination.address().is_multicast())
    {
        co_return;
    }
    auto &outbound = destination.address().is_v4() ? outbound_v4_ : outbound_v6_;
    if (!outbound.open(destination.protocol()))
    {
        co_return;
    }
    targets_.put(destination, true);
    co_await send_datagram(outbound.socket, asio::buffer(payload.data(), payload.size()), destination);
}

void Socks5UdpAssociation::queue_lookup(const ProxyTarget &target, std::span<const std::uint8_t> payload)
{
    if (pending_.size() >= maximum_pending_packets || queued_bytes_ + payload.size() > maximum_pending_bytes)
    {
        return;
    }
    pending_.push_back({target.domain, target.port, {payload.begin(), payload.end()},
                        std::chrono::steady_clock::now() + resolve_timeout_});
    queued_bytes_ += payload.size();
    if (pending_.size() == 1)
    {
        wake_resolver_.cancel();
    }
}

asio::awaitable<void> Socks5UdpAssociation::resolve_pending()
{
    using Clock = std::chrono::steady_clock;
    while (relay_.is_open())
    {
        if (pending_.empty())
        {
            wake_resolver_.expires_at(Clock::time_point::max());
            co_await wake_resolver_.async_wait(use_nothrow_awaitable);
            continue;
        }
        if (pending_.front().deadline <= Clock::now())
        {
            queued_bytes_ -= pending_.front().payload.size();
            pending_.pop_front();
            continue;
        }
        const auto domain = pending_.front().domain;
        const auto result = co_await resolver_.resolve(domain, wake_resolver_, pending_.front().deadline);
        if (!relay_.is_open())
        {
            co_return;
        }
        if (result.error == asio::error::timed_out)
        {
            // Only the front packet's deadline elapsed. Recheck the queue before resolving again.
            continue;
        }
        std::optional<asio::ip::address> address;
        if (!result.error)
        {
            for (const auto &candidate : result.addresses)
            {
                const auto ip = canonical_address(candidate);
                if (ip.is_v4() && outbound_v4_.socket.is_open())
                {
                    address = ip;
                    break;
                }
                if (ip.is_v6() && !address)
                {
                    address = ip;
                }
            }
        }
        for (;;)
        {
            const auto found = std::ranges::find(pending_, domain, &PendingPacket::domain);
            if (found == pending_.end())
            {
                break;
            }
            auto packet = std::move(*found);
            pending_.erase(found);
            queued_bytes_ -= packet.payload.size();
            if (address && Clock::now() < packet.deadline)
            {
                co_await send_target({*address, packet.port}, packet.payload);
            }
        }
        if (address)
        {
            resolved_.put(domain, *address, result.resolved_at);
        }
    }
}

asio::awaitable<void> Socks5UdpAssociation::receive_target(Outbound &outbound)
{
    auto &socket = outbound.socket;
    if (!socket.is_open() && relay_.is_open())
    {
        co_await outbound.ready.async_wait(use_nothrow_awaitable);
    }
    while (socket.is_open())
    {
        Datagram payload;
        const auto [error, size] = co_await payload.receive(socket);
        const auto &source = payload.source;
        if (error == asio::error::would_block || error == asio::error::message_size ||
            error == asio::error::connection_refused ||
            error == asio::error::connection_reset || error == asio::error::network_unreachable ||
            error == asio::error::host_unreachable)
        {
            continue;
        }
        if (error)
        {
            throw asio::system_error(error);
        }
        if (!targets_.get(source))
        {
            continue;
        }
        const auto header = socks5::encode(source.address(), source.port());
        if (header.size + size > maximum_datagram)
        {
            continue;
        }
        const std::array<asio::const_buffer, 2> buffers{asio::buffer(header.bytes.data(), header.size),
                                                        asio::buffer(payload.data(), size)};
        const auto send_error = co_await send_datagram(relay_, buffers, client_);
        if (send_error == asio::error::operation_aborted || send_error == asio::error::bad_descriptor)
        {
            co_return;
        }
    }
}
