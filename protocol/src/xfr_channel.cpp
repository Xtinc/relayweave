#include "icmp.h"
#include "dtls_channel.h"
#include "platform.h"
#include "xfr_channel.h"
#include "asio/experimental/parallel_group.hpp"
#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>

#if RELAYWEAVE_PLATFORM_LINUX
#include <netinet/tcp.h>
#include <pthread.h>
#endif

using tcp = asio::ip::tcp;
using udp = asio::ip::udp;

void set_current_thread_name(const char *name)
{
#if RELAYWEAVE_PLATFORM_LINUX
    pthread_setname_np(pthread_self(), name);
#else
    (void)name;
#endif
}

asio::awaitable<asio::error_code> connect_relay_endpoint(tcp::socket &socket, tcp::endpoint peer,
                                                        std::chrono::steady_clock::time_point deadline,
                                                        asio::any_io_executor probes)
{
    asio::error_code error;
    socket.close(error);
    socket.open(peer.protocol(), error);
    if (error)
    {
        co_return error;
    }
    if (peer.address().is_v4())
    {
        const auto address = peer.address().to_v4();
        std::uint16_t mtu;
        if (probes)
        {
            mtu = co_await asio::co_spawn(probes, ICMP::estimate(address, deadline), asio::use_awaitable);
        }
        else
        {
            mtu = co_await ICMP::estimate(address, deadline);
        }
        if (!socket.is_open()) // Cancelled while switching executors.
        {
            co_return asio::error::operation_aborted;
        }
#if RELAYWEAVE_PLATFORM_LINUX
        const int mss = mtu - 40;
        if (::setsockopt(socket.native_handle(), IPPROTO_TCP, TCP_MAXSEG, &mss, sizeof(mss)) != 0)
        {
            throw std::system_error(errno, std::system_category(), "TCP_MAXSEG");
        }
        PROXY_DEBUG_PRINT("Relay TCP peer=%s mtu=%u TCP_MAXSEG=%d", socket_peer(peer).c_str(),
                          static_cast<unsigned>(mtu), mss);
#elif RELAYWEAVE_PLATFORM_WINDOWS && defined(IP_USER_MTU)
        // Winsock takes the full IPv4 packet size. TCP_MAXSEG is read-only.
        const DWORD limit = mtu;
        if (::setsockopt(socket.native_handle(), IPPROTO_IP, IP_USER_MTU,
                         reinterpret_cast<const char *>(&limit), sizeof(limit)) == SOCKET_ERROR)
        {
            PROXY_DEBUG_PRINT("IP_USER_MTU unavailable error=%d", ::WSAGetLastError());
        }
#endif
    }
    if (std::chrono::steady_clock::now() >= deadline)
    {
        co_return asio::error::timed_out;
    }
    auto [ec] = co_await socket.async_connect(peer, asio::cancel_at(deadline, use_nothrow_awaitable));
    co_return ec;
}

asio::awaitable<tcp::endpoint> connect_relay(tcp::socket &socket, const tcp::resolver::results_type &endpoints,
                                             std::chrono::steady_clock::duration timeout,
                                             asio::any_io_executor probes)
{
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    asio::error_code last = asio::error::host_not_found;
    for (const auto &entry : endpoints)
    {
        last = co_await connect_relay_endpoint(socket, entry.endpoint(), deadline, probes);
        if (!last)
        {
            co_return entry.endpoint();
        }
        if (last == asio::error::operation_aborted || std::chrono::steady_clock::now() >= deadline)
        {
            break;
        }
    }
    throw asio::system_error(last, "connect relay peer");
}

void TrafficCounter::add(std::size_t bytes) noexcept
{
    if (bytes == 0)
    {
        return;
    }
    const auto value = static_cast<std::uint64_t>(bytes);
    saturating_add(total_, value);
    saturating_add(interval_, value);
}

std::uint64_t TrafficCounter::total() const noexcept
{
    return total_.load(std::memory_order_relaxed);
}

std::uint64_t TrafficCounter::take_interval() noexcept
{
    return interval_.exchange(0, std::memory_order_relaxed);
}

void TrafficCounter::saturating_add(std::atomic<std::uint64_t> &counter, std::uint64_t value) noexcept
{
    auto current = counter.load(std::memory_order_relaxed);
    for (;;)
    {
        const auto maximum = std::numeric_limits<std::uint64_t>::max();
        const auto next = value > maximum - current ? maximum : current + value;
        if (counter.compare_exchange_weak(current, next, std::memory_order_relaxed))
        {
            return;
        }
    }
}

TokenBucket::TokenBucket(std::uint64_t bytes_per_second, std::uint64_t burst_bytes) noexcept
    : rate_(bytes_per_second), burst_(burst_bytes), tokens_(static_cast<double>(burst_bytes))
{
}

std::optional<TokenBucket::TimePoint> TokenBucket::reserve(std::size_t bytes, TimePoint now)
{
    if (rate_ == 0 || bytes == 0)
    {
        return std::nullopt;
    }

    refill(now);

    const auto requested = static_cast<double>(bytes);
    if (last_update_ <= now && tokens_ >= requested)
    {
        tokens_ -= requested;
        return std::nullopt;
    }

    const auto deficit = std::max(0.0, requested - tokens_);
    tokens_ = 0.0;
    last_update_ += duration_for(deficit);
    return last_update_;
}

bool TokenBucket::try_consume(std::size_t bytes)
{
    if (rate_ == 0 || bytes == 0)
    {
        return true;
    }
    refill(Clock::now());
    const auto requested = static_cast<double>(bytes);
    if (tokens_ < requested)
    {
        return false;
    }
    tokens_ -= requested;
    return true;
}

void TokenBucket::refill(TimePoint now) noexcept
{
    if (now > last_update_)
    {
        const auto elapsed = std::chrono::duration<double>(now - last_update_).count();
        tokens_ = std::min(static_cast<double>(burst_), tokens_ + elapsed * static_cast<double>(rate_));
        last_update_ = now;
    }
}

TokenBucket::Clock::duration TokenBucket::duration_for(double bytes) const noexcept
{
    const double nanoseconds = (bytes * 1000000000.0) / static_cast<double>(rate_);
    const auto rounded = static_cast<std::int64_t>(nanoseconds + 0.999999);
    return std::chrono::duration_cast<Clock::duration>(std::chrono::nanoseconds(rounded));
}

asio::awaitable<void> TokenBucket::wait_until(TimePoint deadline)
{
    if (!timer_)
    {
        timer_.emplace(co_await asio::this_coro::executor);
    }
    timer_->expires_at(deadline);
    co_await timer_->async_wait(asio::use_awaitable);
}

static void log_transfer_end(const asio::error_code &error, const char *operation,
                             const tcp::socket &from, const tcp::socket &to)
{
    if (error == asio::error::eof || error == asio::error::operation_aborted)
    {
        PROXY_DEBUG_PRINT("Transfer ended tcp %s %s -> %s reason=%s", operation, socket_peer(from).c_str(),
                          socket_peer(to).c_str(), error.message().c_str());
    }
    else
    {
        PROXY_ERROR_PRINT("Transfer failed tcp %s %s -> %s reason=%s", operation, socket_peer(from).c_str(),
                          socket_peer(to).c_str(), error.message().c_str());
    }
}

void StreamActivity::shutdown_send(tcp::socket &socket)
{
    asio::error_code error;
    socket.shutdown(tcp::socket::shutdown_send, error);
    if (error && error != asio::error::not_connected)
    {
        throw asio::system_error(error, "shutdown TCP send");
    }
}

asio::awaitable<void> relay_tcp(tcp::socket &left, tcp::socket &right, TokenBucket *left_to_right_limiter,
                                TokenBucket *right_to_left_limiter, TrafficCounter *left_to_right_traffic,
                                TrafficCounter *right_to_left_traffic)
{
    StreamActivity activity;
    auto transfer = [&activity](tcp::socket &from, tcp::socket &to, TokenBucket *limiter,
                                  TrafficCounter *traffic) -> asio::awaitable<void> {
        std::array<std::uint8_t, 32 * 1024> buffer{};
        for (;;)
        {
            auto [er, nr] = co_await from.async_read_some(asio::buffer(buffer), use_nothrow_awaitable);
            if (er)
            {
                log_transfer_end(er, "read", from, to);
                if (er != asio::error::eof)
                {
                    throw asio::system_error(er, "read TCP stream");
                }
                StreamActivity::shutdown_send(to);
                co_return;
            }

            if (limiter)
            {
                if (const auto deadline = limiter->reserve(nr))
                {
                    co_await limiter->wait_until(*deadline);
                }
            }

            auto [ew, nw] = co_await asio::async_write(
                to, asio::buffer(buffer.data(), nr), activity.write_completion(), use_nothrow_awaitable);
            if (traffic)
            {
                traffic->add(nw);
            }
            if (ew)
            {
                log_transfer_end(ew, "write", from, to);
                throw asio::system_error(ew, "write TCP stream");
            }
            if (nw != 0)
            {
                activity.record_progress();
            }
        }
    };
    co_await await_transfers(transfer(left, right, left_to_right_limiter, left_to_right_traffic),
                             transfer(right, left, right_to_left_limiter, right_to_left_traffic), &activity);
}

std::size_t decode_tls_data_size(std::span<const std::uint8_t, 4> header)
{
    std::uint32_t size = 0;
    for (const auto byte : header)
    {
        size = (size << 8) | byte;
    }
    if (size > tls_data_maximum_payload)
    {
        throw std::invalid_argument("Invalid TLS DATA length");
    }
    return size;
}

std::array<std::uint8_t, 4> encode_tls_data_size(std::size_t size)
{
    return {static_cast<std::uint8_t>(size >> 24), static_cast<std::uint8_t>(size >> 16),
            static_cast<std::uint8_t>(size >> 8), static_cast<std::uint8_t>(size)};
}

/** @brief Frame local TCP data and its send EOF inside the authenticated TLS stream. */
static asio::awaitable<void> send_tls(tcp::socket &from, TLSStream &to, StreamActivity &activity)
{
    BytesBuf buffer(32 * 1024);
    for (;;)
    {
        const auto [error, size] = co_await from.async_read_some(asio::buffer(buffer), use_nothrow_awaitable);
        if (error && error != asio::error::eof)
        {
            throw asio::system_error(error, "read local TCP stream");
        }
        const auto header = encode_tls_data_size(size);
        const std::array<asio::const_buffer, 2> buffers{asio::buffer(header), asio::buffer(buffer.data(), size)};
        co_await asio::async_write(to, buffers, activity.write_completion(), asio::use_awaitable);
        if (size == 0)
        {
            co_return;
        }
        activity.record_progress();
    }
}

/** @brief Decode bounded TLS DATA and translate business FIN into local TCP half-close. */
static asio::awaitable<void> receive_tls(TLSStream &from, tcp::socket &to, StreamActivity &activity)
{
    BytesBuf buffer(tls_data_maximum_payload);
    for (;;)
    {
        std::array<std::uint8_t, 4> header{};
        co_await asio::async_read(from, asio::buffer(header), asio::use_awaitable);
        const auto size = decode_tls_data_size(header);
        if (size == 0)
        {
            StreamActivity::shutdown_send(to);
            co_return;
        }
        co_await asio::async_read(from, asio::buffer(buffer.data(), size), asio::use_awaitable);
        co_await asio::async_write(
            to, asio::buffer(buffer.data(), size), activity.write_completion(), asio::use_awaitable);
        activity.record_progress();
    }
}

asio::awaitable<void> relay_tls(tcp::socket &left, TLSStream &right)
{
    StreamActivity activity;
    co_await await_transfers(send_tls(left, right, activity), receive_tls(right, left, activity), &activity);
}

static asio::awaitable<void> send_udp_payloads(udp::socket &local_socket, udp::socket &transfer_socket,
                                               auto &channel)
{
    std::array<std::uint8_t, DatagramHeader::maximum_user_payload + 1> payload;
    for (;;)
    {
        auto [er, nr] = co_await local_socket.async_receive(asio::buffer(payload), use_nothrow_awaitable);
        if (er)
        {
            if (er == asio::error::message_size)
            {
                continue;
            }
            throw asio::system_error(er, "receive target datagram");
        }

        co_await channel.send(transfer_socket, std::span(payload).first(nr));
    }
}

static asio::awaitable<void> receive_udp_payloads(udp::socket &transfer_socket, udp::socket &local_socket,
                                                  auto &receiver)
{
    for (;;)
    {
        const auto payload = co_await receiver.receive(transfer_socket);
        const auto sent = co_await local_socket.async_send(payload, asio::use_awaitable);
        if (sent != payload.size())
        {
            throw std::runtime_error("truncated target datagram");
        }
    }
}

asio::awaitable<void> relay_udp_connected(udp::socket &local_socket, udp::socket &transfer_socket,
                                          UdpChannel &channel)
{
    UdpChannel::Receiver receiver(channel);
    co_await await_transfers(send_udp_payloads(local_socket, transfer_socket, channel),
                             receive_udp_payloads(transfer_socket, local_socket, receiver));
}

asio::awaitable<void> relay_udp_connected(udp::socket &local_socket, udp::socket &transfer_socket,
                                          DtlsChannel &channel)
{
    return await_transfers(send_udp_payloads(local_socket, transfer_socket, channel),
                           receive_udp_payloads(transfer_socket, local_socket, channel));
}

asio::awaitable<void> await_transfers(asio::awaitable<void> outgoing, asio::awaitable<void> incoming,
                                      StreamActivity *activity)
{
    const auto executor = co_await asio::this_coro::executor;
    std::optional<asio::steady_timer> idle_timer;
    auto wait_after_fin = [&](asio::awaitable<void> transfer) -> asio::awaitable<void> {
        co_await std::move(transfer);
        auto &last_progress = activity->last_progress;
        auto &timer = *idle_timer;
        if (last_progress)
        {
            // The second FIN wakes the first direction's timer.
            last_progress.reset();
            timer.cancel();
            co_return;
        }

        last_progress = std::chrono::steady_clock::now();
        for (;;)
        {
            timer.expires_at(*last_progress + StreamActivity::idle_timeout);
            const auto [error] = co_await timer.async_wait(use_nothrow_awaitable);
            if (!last_progress)
            {
                co_return;
            }
            if (error)
            {
                throw asio::system_error(error);
            }
            // Progress updates the timestamp without rearming the timer on every write.
            if (std::chrono::steady_clock::now() >= *last_progress + StreamActivity::idle_timeout)
            {
                throw asio::system_error(asio::error::timed_out, "stream half-close idle timeout");
            }
        }
    };
    if (activity)
    {
        idle_timer.emplace(executor);
        outgoing = wait_after_fin(std::move(outgoing));
        incoming = wait_after_fin(std::move(incoming));
    }

    const auto [order, outgoing_error, incoming_error] =
        co_await asio::experimental::make_parallel_group(asio::co_spawn(executor, std::move(outgoing), asio::deferred),
                                                         asio::co_spawn(executor, std::move(incoming), asio::deferred))
            .async_wait(asio::experimental::wait_for_one_error(), asio::use_awaitable);
    // operator&& retains only the outgoing exception if both fail; that can hide the original I/O error.
    for (const auto index : order)
    {
        if (const auto error = index == 0 ? outgoing_error : incoming_error)
        {
            std::rethrow_exception(error);
        }
    }
}
