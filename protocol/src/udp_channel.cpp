#include "udp_channel.h"
#include "platform.h"
#include "tls_channel.h"

namespace
{
using Bytes = std::span<const std::uint8_t>;
static_assert(UdpLimits::routed_burst * UdpLimits::smallest >= DatagramHeader::maximum_user_payload);

std::uint16_t read16(Bytes frame, std::size_t offset)
{
    return (frame[offset] << 8) | frame[offset + 1];
}

std::uint32_t read32(Bytes frame)
{
    return (std::uint32_t(read16(frame, 0)) << 16) | read16(frame, 2);
}
}

std::array<std::uint8_t, UdpLimits::header> DatagramAssembly::encode(std::uint32_t id, std::uint16_t offset,
                                                                    std::uint16_t total)
{
    using Byte = std::uint8_t;
    return {Byte(id >> 24), Byte(id >> 16), Byte(id >> 8), Byte(id),
            Byte(offset >> 8), Byte(offset), Byte(total >> 8), Byte(total)};
}

void UdpChannel::configure(DatagramHeader::Buffer header, std::size_t limit)
{
    header_ = header;
    limit_ = limit;
}

void UdpChannel::activate(Socket &socket, const UdpLimits &limits, bool producer)
{
    const auto ceiling = UdpLimits::budget(PathMTU::maximum, limit_ == LnkFrameHeader::maximum_payload);
    send_budget_ = std::min(producer ? limits.reverse : limits.forward, ceiling);
    receive_budget_ = std::min(producer ? limits.forward : limits.reverse, ceiling);
    if (!send_budget_)
    {
        // Legacy peers use the unframed payload and the system fragmentation policy.
        return;
    }
#if RELAYWEAVE_PLATFORM_LINUX
    const int mode = IP_PMTUDISC_DO;
    if (::setsockopt(socket.native_handle(), IPPROTO_IP, IP_MTU_DISCOVER, &mode, sizeof(mode)) != 0)
    {
        throw std::system_error(errno, std::system_category(), "IP_MTU_DISCOVER");
    }
#endif
    PROXY_DEBUG_PRINT("UDP fragment budgets forward=%u reverse=%u", unsigned(limits.forward), unsigned(limits.reverse));
}

asio::awaitable<bool> UdpChannel::send(Socket &socket, Bytes payload, Clock::time_point until)
{
    if (payload.size() > limit_)
    {
        co_return false;
    }
    auto budget = payload.size();
    std::array<std::uint8_t, UdpLimits::header> fragment;
    std::array<asio::const_buffer, 3> buffers{asio::buffer(header_)};
    if (send_budget_)
    {
        if (++sequence_ == 0)
        {
            ++sequence_;
        }
        budget = send_budget_;
        buffers[1] = asio::buffer(fragment);
    }

    const auto id = sequence_;
    std::size_t offset = 0;
    do
    {
        const auto length = std::min(budget, payload.size() - offset);
        if (send_budget_)
        {
            fragment = DatagramAssembly::encode(id, offset, payload.size());
        }
        buffers[2] = asio::buffer(payload.subspan(offset).data(), length);
        asio::error_code error;
        std::size_t sent;
        if (until == Clock::time_point::max())
        {
            std::tie(error, sent) = co_await socket.async_send(buffers, use_nothrow_awaitable);
        }
        else
        {
            if (Clock::now() >= until)
            {
                throw asio::system_error(asio::error::timed_out, "send relay datagram");
            }
            std::tie(error, sent) = co_await socket.async_send(buffers, asio::cancel_at(until, use_nothrow_awaitable));
            if ((!error || (error == asio::error::operation_aborted && socket.is_open())) && Clock::now() >= until)
            {
                throw asio::system_error(asio::error::timed_out, "send relay datagram");
            }
        }
        if (error == asio::error::message_size)
        {
            co_return false;
        }
        if (error)
        {
            throw asio::system_error(error, "send relay datagram");
        }
        if (sent != header_.size() + buffers[1].size() + length)
        {
            throw std::runtime_error("truncated relay datagram");
        }
        offset += length;
    } while (offset < payload.size());
    co_return true;
}

std::optional<asio::const_buffer> DatagramAssembly::accept(Bytes frame, std::size_t budget, std::size_t limit)
{
    if (frame.size() < UdpLimits::header || budget < UdpLimits::smallest || limit > DatagramHeader::maximum_user_payload)
    {
        return {};
    }

    const auto id = read32(frame);
    const auto offset = read16(frame, 4);
    const auto total = read16(frame, 6);
    const auto payload = frame.subspan(UdpLimits::header);
    auto &last = completed_[id % completed_.size()];
    if (!id || last == id || total > limit)
    {
        return {};
    }

    // Only an already active ID may use the previous slot. New IDs always start in current_.
    auto &slot = id == previous_.id ? previous_ : current_;
    const auto distance = static_cast<std::int32_t>(id - current_.id);
    if (total <= budget)
    {
        if (offset || payload.size() != total || id == slot.id)
        {
            return {};
        }
        // Retire a stale fragment ID well before a long run of single packets crosses that boundary.
        if (distance > INT32_MAX / 2)
        {
            current_.id = previous_.id = 0;
        }
        last = id;
        return asio::buffer(payload.data(), payload.size());
    }

    // Validate the entire fragment before allowing it to displace an incomplete datagram.
    if (offset >= total || offset % budget || payload.size() != std::min<std::size_t>(budget, total - offset))
    {
        return {};
    }
    if (id != slot.id)
    {
        if (current_.id && distance < 0)
        {
            return {};
        }
        // Keep the preceding fragmented datagram only while it is incomplete.
        // Swap ownership, never the payload. In-order traffic reuses one buffer.
        if (current_.id && current_.received != current_.total)
        {
            std::swap(current_, previous_);
        }
        else
        {
            previous_.id = 0;
        }
        current_.id = id;
        current_.total = total;
        current_.received = 0;
        current_.fragments.reset();
    }

    const auto index = offset / budget;
    if (total != slot.total || slot.fragments[index])
    {
        return {};
    }
    slot.fragments[index] = true;
    auto &datagram = slot.buffer();
    std::copy(payload.begin(), payload.end(), datagram.begin() + offset);
    slot.received += payload.size();
    if (slot.received != total)
    {
        return {};
    }

    last = id;
    return asio::buffer(datagram, total);
}

asio::awaitable<asio::const_buffer> UdpChannel::Receiver::receive(Socket &socket)
{
    co_return *(co_await receive_until(socket, Clock::time_point::max()));
}

asio::awaitable<std::optional<asio::const_buffer>> UdpChannel::Receiver::receive_until(Socket &socket,
                                                                                       Clock::time_point until)
{
    const auto &header = channel_.header_;
    const bool framed = channel_.receive_budget_ != 0;
    auto *data = framed ? packet_.data() : assembly_.current_.buffer().data();
    const auto limit = header.size() + (framed ? UdpLimits::header + channel_.receive_budget_ : channel_.limit_);
    const auto buffer = asio::buffer(data, limit + 1);
    for (;;)
    {
        asio::error_code error;
        std::size_t size;
        if (until == Clock::time_point::max())
        {
            std::tie(error, size) = co_await socket.async_receive(buffer, use_nothrow_awaitable);
        }
        else
        {
            if (Clock::now() >= until)
            {
                co_return std::nullopt;
            }
            std::tie(error, size) = co_await socket.async_receive(buffer, asio::cancel_at(until, use_nothrow_awaitable));
            if (error == asio::error::operation_aborted && socket.is_open() && Clock::now() >= until)
            {
                co_return std::nullopt;
            }
        }
        if (error == asio::error::message_size)
        {
            continue;
        }
        if (error)
        {
            throw asio::system_error(error, "receive relay datagram");
        }
        if (size < header.size() || size > limit || !std::equal(header.begin(), header.end(), data))
        {
            continue;
        }

        const auto frame = Bytes(data, size).subspan(header.size());
        if (!framed)
        {
            co_return asio::buffer(frame.data(), frame.size());
        }
        if (auto complete = assembly_.accept(frame, channel_.receive_budget_, channel_.limit_))
        {
            co_return *complete;
        }
    }
}
