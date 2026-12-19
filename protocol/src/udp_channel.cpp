#include "udp_channel.h"
#include "tls_channel.h"
#include <atomic>

namespace
{
using namespace std::chrono_literals;
using Bytes = std::span<const std::uint8_t>;
constexpr auto lifetime = 2s;
constexpr auto probe_interval = 1s;
constexpr auto steady_interval = 3s;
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
    upper_ = UdpLimits::budget(pmtu::maximum, limit == LnkFrameHeader::maximum_payload);
}

void UdpChannel::offer(njson &params, const pmtu::Estimate &path)
{
    pending_mtu_ = path.pending;
    const auto access = UdpLimits::budget(path.mtu, false);
    UdpLimits{access, access}.write(params);
}

void UdpChannel::activate(Socket &socket, const UdpLimits &limits, bool producer)
{
    budget_ = std::min(producer ? limits.reverse : limits.forward, upper_);
    testing_ = budget_;
    if (!budget_)
    {
        // Legacy peers use the unframed payload and the system fragmentation policy.
        pending_mtu_.reset();
        return;
    }
#if defined(__linux__)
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

void UdpChannel::update_access()
{
    const auto mtu = pending_mtu_->load(std::memory_order_relaxed);
    if (mtu == pmtu::Estimate::probing)
    {
        return;
    }
    pending_mtu_.reset();
    if (!mtu)
    {
        return;
    }
    const auto access = UdpLimits::budget(mtu, false);
    if (access < budget_)
    {
        budget_ = testing_ = access;
        misses_ = 0;
        next_probe_ = {};
    }
    else if (!misses_ && access > budget_)
    {
        testing_ = std::min(access, upper_);
        next_probe_ = {};
    }
}

void UdpChannel::reduce_budget()
{
    const auto previous = budget_;
    if (testing_ > UdpLimits::smallest)
    {
        upper_ = testing_ - 1;
    }
    if (testing_ <= budget_)
    {
        budget_ = std::max<std::uint16_t>(UdpLimits::smallest, budget_ * 3 / 4);
    }
    if (budget_ != previous)
    {
        PROXY_DEBUG_PRINT("UDP fragment budget reduced from=%u to=%u", unsigned(previous), unsigned(budget_));
    }
    testing_ = budget_;
    misses_ = 0;
    next_probe_ = Clock::now() + probe_interval;
}

asio::awaitable<void> UdpChannel::probe(Socket &socket, Clock::time_point now)
{
    // A failed increase only rules out the larger candidate. Recheck the last working size.
    if (misses_ && testing_ > budget_ && budget_ != UdpLimits::smallest)
    {
        upper_ = testing_ - 1;
        testing_ = budget_;
        misses_ = 0;
    }
    if (misses_ >= 3)
    {
        reduce_budget();
        co_return;
    }
    // While confirming a possible size drop, keep traffic moving with the smallest fragments.
    if (misses_ && testing_ == budget_ && budget_ > UdpLimits::smallest)
    {
        PROXY_DEBUG_PRINT("UDP fragment budget unconfirmed=%u temporary=%u", unsigned(budget_),
                          unsigned(UdpLimits::smallest));
        budget_ = UdpLimits::smallest;
    }
    ++misses_;
    next_probe_ = now + probe_interval;
    const auto command = encode(0, 1, testing_);
    const auto token = encode(++token_, 0, 0);
    static constexpr std::array<std::uint8_t, UdpLimits::largest> padding{};
    const std::array<asio::const_buffer, 4> buffers{asio::buffer(header_), asio::buffer(command),
                                                   asio::buffer(token, 4), asio::buffer(padding, testing_ - 4)};
    const auto [error, sent] = co_await socket.async_send(buffers, use_nothrow_awaitable);
    if (error == asio::error::message_size)
    {
        reduce_budget();
    }
    else if (error)
    {
        throw asio::system_error(error, "UDP path probe");
    }
}

asio::awaitable<bool> UdpChannel::send(Socket &socket, Bytes payload)
{
    if (payload.size() > limit_)
    {
        co_return false;
    }
    if (pending_mtu_)
    {
        update_access();
    }
    if (budget_ && payload.size() > UdpLimits::smallest)
    {
        if (const auto now = Clock::now(); now >= next_probe_)
        {
            co_await probe(socket, now);
        }
    }
    if (++sequence_ == 0)
    {
        ++sequence_;
    }
    std::size_t offset = 0;
    unsigned count = 0;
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
            if (length <= UdpLimits::smallest || !budget_)
            {
                co_return false;
            }
            testing_ = budget_ = static_cast<std::uint16_t>(length);
            reduce_budget();
            continue;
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
        if (limit_ == LnkFrameHeader::maximum_payload && ++count % 4 == 0 && offset < payload.size())
        {
            asio::steady_timer pause(socket.get_executor(), 1ms);
            co_await pause.async_wait(asio::use_awaitable);
        }
    } while (offset < payload.size());
    co_return true;
}

asio::awaitable<void> UdpChannel::handle_probe(Socket &socket, Bytes frame)
{
    if (frame.size() < 12)
    {
        co_return;
    }
    const auto kind = read16(frame, 4);
    const auto size = read16(frame, 6);
    if (kind == 1 && size >= UdpLimits::smallest && size <= UdpLimits::largest &&
        frame.size() == UdpLimits::header + size)
    {
        const auto ack = encode(0, 2, size);
        const std::array<asio::const_buffer, 3> buffers{asio::buffer(header_), asio::buffer(ack),
                                                       asio::buffer(frame.data() + 8, 4)};
        auto [ec, sent] = co_await socket.async_send(buffers, use_nothrow_awaitable);
        if (ec && ec != asio::error::message_size)
        {
            throw asio::system_error(ec, "UDP path confirmation");
        }
    }
    else if (kind == 2 && frame.size() == 12 && misses_ && size == testing_ &&
             read32(frame.subspan(8)) == token_)
    {
        misses_ = 0;
        if (budget_ != size)
        {
            PROXY_DEBUG_PRINT("UDP fragment budget confirmed from=%u to=%u", unsigned(budget_), unsigned(size));
        }
        budget_ = size;
        if (upper_ > budget_)
        {
            testing_ = (upper_ + budget_ + 1) / 2;
            next_probe_ = Clock::now() + probe_interval;
        }
        else
        {
            upper_ = UdpLimits::budget(pmtu::maximum, limit_ == LnkFrameHeader::maximum_payload);
            next_probe_ = Clock::now() + steady_interval;
        }
    }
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
        const auto frame = Bytes(buffer).first(length);
        if (frame.size() >= UdpLimits::header && !read32(frame))
        {
            co_await handle_probe(socket, frame);
        }
        else if (auto complete = accept(frame, output, Clock::now()))
        {
            co_return *complete;
        }
    }
}
