#include "xfr_channel.h"
#include "asio/experimental/parallel_group.hpp"
#include <algorithm>
#include <array>
#include <limits>
#include <stdexcept>

#if defined(__linux__)
#include <pthread.h>
#endif

using tcp = asio::ip::tcp;
using udp = asio::ip::udp;
using tls_stream = asio::ssl::stream<tcp::socket>;

constexpr auto use_nothrow_awaitable = asio::as_tuple(asio::use_awaitable);

void set_current_thread_name(const char *name)
{
#if defined(__linux__)
    pthread_setname_np(pthread_self(), name);
#else
    (void)name;
#endif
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
static asio::awaitable<void> send_tls(tcp::socket &from, tls_stream &to, StreamActivity &activity)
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
static asio::awaitable<void> receive_tls(tls_stream &from, tcp::socket &to, StreamActivity &activity)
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

asio::awaitable<void> relay_tls(tcp::socket &left, tls_stream &right)
{
    StreamActivity activity;
    co_await await_transfers(send_tls(left, right, activity), receive_tls(right, left, activity), &activity);
}

static asio::awaitable<void> send_udp_payloads(udp::socket &local_socket, udp::socket &transfer_socket,
                                               DatagramHeader::Buffer session_header)
{
    std::array<std::uint8_t, DatagramHeader::maximum_user_payload + 1> payload{};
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

        if (nr > DatagramHeader::maximum_user_payload)
        {
            continue;
        }

        const std::array buffers{asio::buffer(session_header), asio::buffer(payload.data(), nr)};
        auto [wr, nw] = co_await transfer_socket.async_send(buffers, use_nothrow_awaitable);
        if (wr)
        {
            throw asio::system_error(wr, "send relay datagram");
        }
        if (nw != session_header.size() + nr)
        {
            throw std::runtime_error("truncated relay datagram");
        }
    }
}

static asio::awaitable<void> receive_udp_payloads(udp::socket &transfer_socket, udp::socket &local_socket,
                                                  DatagramHeader::Buffer session_header)
{
    std::array<std::uint8_t, DatagramHeader::maximum_wire_payload + 1> datagram{};
    for (;;)
    {
        auto [er, nr] = co_await transfer_socket.async_receive(asio::buffer(datagram), use_nothrow_awaitable);
        if (er)
        {
            if (er == asio::error::message_size)
            {
                continue;
            }
            throw asio::system_error(er, "receive relay datagram");
        }

        if (nr < DatagramHeader::length || nr > DatagramHeader::maximum_wire_payload)
        {
            continue;
        }

        if (!std::equal(session_header.begin(), session_header.end(), datagram.begin()))
        {
            continue;
        }

        auto [ew, nw] = co_await local_socket.async_send(
            asio::buffer(datagram.data() + DatagramHeader::length, nr - DatagramHeader::length), use_nothrow_awaitable);
        if (ew)
        {
            throw asio::system_error(ew, "send target datagram");
        }
        if (nw != nr - DatagramHeader::length)
        {
            throw std::runtime_error("truncated target datagram");
        }
    }
}

asio::awaitable<void> relay_udp_connected(udp::socket &local_socket, udp::socket &transfer_socket,
                                          DatagramHeader::Buffer session_header)
{
    return await_transfers(send_udp_payloads(local_socket, transfer_socket, session_header),
                           receive_udp_payloads(transfer_socket, local_socket, session_header));
}

asio::awaitable<void> await_transfers(asio::awaitable<void> outgoing, asio::awaitable<void> incoming,
                                      StreamActivity *activity)
{
    constexpr auto idle_timeout = std::chrono::minutes(1);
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
            timer.expires_at(*last_progress + idle_timeout);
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
            if (std::chrono::steady_clock::now() >= *last_progress + idle_timeout)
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
