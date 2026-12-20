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

std::array<std::uint8_t, UdpLimits::header> UdpChannel::encode(std::uint32_t id, std::uint16_t offset,
                                                               std::uint16_t total)
{
    using Byte = std::uint8_t;
    return {Byte(id >> 24), Byte(id >> 16), Byte(id >> 8), Byte(id),
            Byte(offset >> 8), Byte(offset), Byte(total >> 8), Byte(total)};
}

asio::awaitable<bool> UdpChannel::send(Socket &socket, Bytes payload)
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
            ++sequence_;
        budget = send_budget_;
        buffers[1] = asio::buffer(fragment);
    }

    std::size_t offset = 0;
    do
    {
        const auto length = std::min(budget, payload.size() - offset);
        if (send_budget_)
            fragment = encode(sequence_, offset, payload.size());
        buffers[2] = asio::buffer(payload.subspan(offset).data(), length);
        auto [error, sent] = co_await socket.async_send(buffers, use_nothrow_awaitable);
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

std::optional<asio::const_buffer> UdpChannel::Receiver::accept(Bytes frame)
{
    if (frame.size() < UdpLimits::header)
        return {};

    const auto id = read32(frame);
    const auto offset = read16(frame, 4);
    const auto total = read16(frame, 6);
    const auto payload = frame.subspan(UdpLimits::header);
    const auto budget = channel_.receive_budget_;
    auto &last = completed_[id % completed_.size()];
    if (!id || last == id || total > channel_.limit_)
        return {};

    // Serial comparisons are valid within half the 32-bit sequence space.
    const auto distance = static_cast<std::int32_t>(id - id_);
    if (total <= budget)
    {
        if (offset || payload.size() != total || id == id_)
            return {};
        // Retire a stale fragment ID well before a long run of single packets crosses that boundary.
        if (distance > INT32_MAX / 2)
            id_ = 0;
        last = id;
        return asio::buffer(payload.data(), payload.size());
    }

    // Validate the entire fragment before allowing it to displace an incomplete datagram.
    if (offset >= total || offset % budget || payload.size() != std::min<std::size_t>(budget, total - offset))
        return {};
    if (id != id_)
    {
        if (id_ && distance < 0)
            return {};
        id_ = id;
        total_ = total;
        received_ = 0;
        fragments_.reset();
    }

    const auto index = offset / budget;
    if (total != total_ || fragments_[index])
        return {};
    fragments_[index] = true;
    std::copy(payload.begin(), payload.end(), datagram_.begin() + offset);
    received_ += payload.size();
    if (received_ != total)
        return {};

    last = id;
    return asio::buffer(datagram_, total);
}

asio::awaitable<asio::const_buffer> UdpChannel::Receiver::receive(Socket &socket)
{
    const auto &header = channel_.header_;
    const bool framed = channel_.receive_budget_ != 0;
    auto *data = framed ? packet_.data() : datagram_.data();
    const auto limit = header.size() + (framed ? UdpLimits::header + channel_.receive_budget_ : channel_.limit_);
    const auto buffer = asio::buffer(data, limit + 1);
    for (;;)
    {
        const auto [error, size] = co_await socket.async_receive(buffer, use_nothrow_awaitable);
        if (error == asio::error::message_size)
            continue;
        if (error)
            throw asio::system_error(error, "receive relay datagram");
        if (size < header.size() || size > limit || !std::equal(header.begin(), header.end(), data))
            continue;

        const auto frame = Bytes(data, size).subspan(header.size());
        if (!framed)
            co_return asio::buffer(frame.data(), frame.size());
        if (auto complete = accept(frame))
            co_return *complete;
    }
}
