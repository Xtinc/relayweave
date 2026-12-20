#include "udp_channel.h"
#include "platform.h"
#include "tls_channel.h"
#include <atomic>

namespace
{
using namespace std::chrono_literals;
using Bytes = std::span<const std::uint8_t>;
constexpr auto lifetime = 2s;
constexpr std::size_t global_limit = 32 * 1024 * 1024;
std::atomic_size_t allocated{0};

std::uint16_t read16(Bytes frame, std::size_t offset)
{
    return (frame[offset] << 8) | frame[offset + 1];
}

std::uint32_t read32(Bytes frame)
{
    return (std::uint32_t(read16(frame, 0)) << 16) | read16(frame, 2);
}
}

UdpChannel::Partial::Partial(std::size_t length, Clock::time_point now) : data(length), expires(now + lifetime)
{
}

UdpChannel::Partial::~Partial()
{
    allocated.fetch_sub(data.size(), std::memory_order_relaxed);
}

void UdpChannel::configure(DatagramHeader::Buffer header, std::size_t limit)
{
    header_ = header;
    limit_ = limit;
}

void UdpChannel::activate(Socket &socket, const UdpLimits &limits, bool producer)
{
    const auto ceiling = UdpLimits::budget(PathMTU::maximum, limit_ == LnkFrameHeader::maximum_payload);
    budget_ = std::min(producer ? limits.reverse : limits.forward, ceiling);
    if (!budget_)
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
    if (++sequence_ == 0)
    {
        ++sequence_;
    }
    std::size_t offset = 0;
    do
    {
        const auto length = budget_ ? std::min<std::size_t>(budget_, payload.size() - offset) : payload.size();
        const auto fragment = encode(sequence_, offset, payload.size());
        const auto body = payload.subspan(offset, length);
        const auto extra = budget_ ? UdpLimits::header : 0;
        const std::array<asio::const_buffer, 3> buffers{asio::buffer(header_), asio::buffer(fragment, extra),
                                                       asio::buffer(body.data(), body.size())};
        auto [error, sent] = co_await socket.async_send(buffers, use_nothrow_awaitable);
        if (error == asio::error::message_size)
        {
            co_return false;
        }
        if (error)
        {
            throw asio::system_error(error, "send relay datagram");
        }
        if (sent != header_.size() + extra + length)
        {
            throw std::runtime_error("truncated relay datagram");
        }
        offset += length;
    } while (offset < payload.size());
    co_return true;
}

void UdpChannel::expire(Clock::time_point now)
{
    if (now < next_expiry_)
    {
        return;
    }
    next_expiry_ = Clock::time_point::max();
    std::erase_if(pending_, [&](const auto &entry) {
        if (entry.second.expires <= now)
        {
            return true;
        }
        next_expiry_ = std::min(next_expiry_, entry.second.expires);
        return false;
    });
}

std::optional<std::size_t> UdpChannel::accept(Bytes frame, std::span<std::uint8_t> output, Clock::time_point now)
{
    expire(now);
    if (frame.size() < UdpLimits::header)
    {
        return {};
    }
    const auto id = read32(frame);
    const auto offset = read16(frame, 4);
    const auto total = read16(frame, 6);
    const auto payload = frame.subspan(UdpLimits::header);
    const auto end = offset + payload.size();
    auto &last = completed_[id % completed_.size()];
    if (!id || last == id || total > limit_ || total > output.size() || end > total ||
        payload.size() > UdpLimits::largest || (payload.empty() && total) ||
        (end != total && payload.size() < UdpLimits::smallest))
    {
        return {};
    }
    auto it = pending_.find(id);
    if (it == pending_.end())
    {
        if (payload.size() == total)
        {
            std::copy(payload.begin(), payload.end(), output.begin());
            last = id;
            return total;
        }
        if (pending_.size() >= 8)
        {
            return {};
        }
        // Reserve before allocation. Partial owns the reservation once construction succeeds.
        const auto used = allocated.fetch_add(total, std::memory_order_relaxed);
        ScopeGuard rollback([total] { allocated.fetch_sub(total, std::memory_order_relaxed); });
        if (used + total > global_limit)
        {
            return {};
        }
        it = pending_.try_emplace(id, total, now).first;
        rollback.dismiss();
        next_expiry_ = std::min(next_expiry_, it->second.expires);
    }
    auto &part = it->second;
    const auto next = part.ranges.lower_bound(offset);
    if (part.data.size() != total || (next != part.ranges.end() && next->first < end) ||
        (next != part.ranges.begin() && std::prev(next)->second > offset))
    {
        return {};
    }
    part.ranges.emplace_hint(next, offset, end);
    std::copy(payload.begin(), payload.end(), part.data.begin() + offset);
    part.received += payload.size();
    if (part.received != total)
    {
        return {};
    }
    std::copy(part.data.begin(), part.data.end(), output.begin());
    last = id;
    pending_.erase(it);
    if (pending_.empty())
    {
        next_expiry_ = Clock::time_point::max();
    }
    return total;
}

asio::awaitable<std::size_t> UdpChannel::receive(Socket &socket, std::span<std::uint8_t> output)
{
    DatagramHeader::Buffer header;
    std::array<std::uint8_t, UdpLimits::header + UdpLimits::largest> buffer;
    std::uint8_t excess;
    const std::array<asio::mutable_buffer, 3> buffers{
        asio::buffer(header), budget_ ? asio::buffer(buffer) : asio::buffer(output.data(), output.size()),
        asio::buffer(&excess, 1)};
    for (;;)
    {
        const auto deadline = next_expiry_;
        std::tuple<asio::error_code, std::size_t> result;
        if (pending_.empty())
        {
            result = co_await socket.async_receive(buffers, use_nothrow_awaitable);
        }
        else
        {
            result = co_await socket.async_receive(buffers, asio::cancel_at(deadline, use_nothrow_awaitable));
        }
        auto [error, size] = result;
        if (error == asio::error::message_size ||
            (error == asio::error::operation_aborted && socket.is_open() && Clock::now() >= deadline))
        {
            expire(Clock::now());
            continue;
        }
        if (error)
        {
            throw asio::system_error(error, "receive relay datagram");
        }
        if (size < header_.size() || header != header_)
        {
            continue;
        }
        const auto length = size - header_.size();
        if (!budget_)
        {
            if (length <= limit_ && length <= output.size())
            {
                co_return length;
            }
            continue;
        }
        if (length > buffer.size())
        {
            continue;
        }
        if (auto complete = accept(Bytes(buffer).first(length), output, Clock::now()))
        {
            co_return *complete;
        }
    }
}
