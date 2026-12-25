#include "icmp.h"
#include "platform.h"
#include "tls_channel.h"
#include <algorithm>
#include <array>
#include <list>
#include <map>
#include <memory>
#include <random>
#include <span>

using namespace std::chrono_literals;
static constexpr auto failure_ttl = 5s;

std::span<const std::uint16_t> PathMTU::next(bool reachable, Clock::time_point now) noexcept
{
    static constexpr std::array<std::uint16_t, 7> sizes{maximum, 1400, 1300, 1200, 1100, 1024, minimum};
    constexpr unsigned refresh_interval = 60;
    const bool cold = !cached(now);
    if (!reachable || pending() || (!cold && !mtu_))
        return {};

    if (cold || transmitted_ >= refresh_interval)
    {
        transmitted_ %= refresh_interval;
        lower_ = hint_ = 0;
        upper_ = maximum;
    }
    if (cold)
    {
        mtu_ = 0;
        outstanding_ = sizes.size();
        return sizes;
    }
    if (lower_ >= upper_ || upper_ < minimum)
        return {};

    // Confirm a router hint first. Otherwise step down until a reply allows binary search.
    if (upper_ == hint_)
        candidate_ = hint_;
    else if (lower_)
        candidate_ = (upper_ + lower_ + 1) / 2;
    else
        candidate_ = *std::ranges::find_if(sizes, [this](auto size) { return size <= upper_; });

    outstanding_ = 1;
    return {&candidate_, 1};
}

bool PathMTU::record(std::uint16_t size, bool passed, std::uint16_t hint, Clock::time_point now) noexcept
{
    --outstanding_;
    if (lower_ == maximum) // Smaller replies after a confirmed maximum cannot change the result.
        return false;
    if (passed)
    {
        // A reply is stronger evidence than silence, even if the batch arrives out of order.
        lower_ = std::max(lower_, size);
    }
    else if (size > lower_)
    {
        upper_ = std::min<std::uint16_t>(upper_, size - 1);
        if (hint >= minimum && hint >= lower_ && hint <= upper_)
            upper_ = hint_ = hint;
    }
    // Publish the largest reply only once the batch has settled or reached the maximum.
    if (pending() && lower_ != maximum)
        return false;
    // A failed refresh must not extend the lifetime of an older measurement.
    if (passed || !mtu_)
    {
        mtu_ = lower_;
        expires_ = now + (mtu_ ? 120s : failure_ttl);
    }
    return true;
}

namespace
{
using Clock = ICMP::Clock;
using asio::ip::icmp;
using asio::ip::address_v4;
constexpr auto cold_echo_timeout = 250ms;

// Quality sampling and connection setup share this entry on the probe executor.
struct Peer
{
    PathMTU mtu;
    unsigned sampling = 0;
    // An ordinary Echo failure delays new lookups, but a successful RTT sample can still start a batch.
    Clock::time_point echo_retry{};
    std::list<asio::steady_timer> waiters;

    void wake()
    {
        for (auto &timer : waiters)
            timer.cancel();
    }
};

using Bytes = std::span<const std::uint8_t>;
std::uint16_t read16(Bytes bytes, std::size_t offset)
{
    return (bytes[offset] << 8) | bytes[offset + 1];
}

void write16(std::span<std::uint8_t> bytes, std::size_t offset, std::uint16_t value)
{
    bytes[offset] = value >> 8;
    bytes[offset + 1] = value & 255;
}

std::uint16_t checksum(Bytes bytes)
{
    std::uint32_t sum = 0;
    for (std::size_t i = 0; i < bytes.size(); i += 2)
    {
        sum += bytes[i] << 8;
        if (i + 1 < bytes.size())
        {
            sum += bytes[i + 1];
        }
    }
    while (sum >> 16)
    {
        sum = (sum & 65535) + (sum >> 16);
    }
    return static_cast<std::uint16_t>(~sum);
}

std::size_t header(Bytes bytes)
{
    if (bytes.size() < 20 || bytes[0] >> 4 != 4 || bytes[9] != 1 || (read16(bytes, 6) & 0x3fff))
    {
        return 0;
    }
    const auto length = (bytes[0] & 15U) * 4;
    return length >= 20 && bytes.size() >= length + 8 ? length : 0;
}

using Deadlines = std::multimap<Clock::time_point, std::uint32_t>;

struct Pending
{
    address_v4 destination;
    std::shared_ptr<Peer> peer;
    ICMP *sampler; // Only periodic RTT samples belong to a group. Removed before close returns.
    Clock::time_point sent;
    Deadlines::iterator expiry;
    BytesBuf request;
};
} // namespace

/** @brief One receiver and one timeout queue per serial probe executor. */
struct ICMP::Probes : asio::execution_context::service
{
    static inline asio::execution_context::id id;
    std::optional<icmp::socket> socket;
    std::optional<asio::steady_timer> timer;
    Deadlines deadlines;
    std::map<std::uint32_t, Pending> pending;
    std::map<address_v4, std::shared_ptr<Peer>> peers;
    std::mt19937 random{std::random_device{}()};
    std::uint32_t sequence = random();
    std::array<std::uint8_t, PathMTU::maximum + 128> input{};
    icmp::endpoint sender;
    unsigned groups = 0;
    bool df = false;
    bool receiving = false;

    explicit Probes(asio::execution_context &io) : service(io) {}
    void shutdown() override
    {
        timer.reset();
        socket.reset();
    }

    void open(asio::any_io_executor executor)
    {
        if (socket)
            return;
        icmp::socket raw(executor, icmp::endpoint(address_v4::any(), 0));
        raw.non_blocking(true);
        timer.emplace(executor, Clock::time_point::max());
        socket.emplace(std::move(raw));
#if RELAYWEAVE_PLATFORM_LINUX
        const int mode = IP_PMTUDISC_PROBE;
        df = ::setsockopt(socket->native_handle(), IPPROTO_IP, IP_MTU_DISCOVER, &mode, sizeof(mode)) == 0;
#elif defined(IP_DONTFRAGMENT)
        const int mode = 1;
        df = ::setsockopt(socket->native_handle(), IPPROTO_IP, IP_DONTFRAGMENT,
                         reinterpret_cast<const char *>(&mode), sizeof(mode)) == 0;
#endif
    }

    void dispatch(Bytes packet)
    {
        if (packet.size() < 8)
        {
            return;
        }
        if (packet.front() >> 4 == 4)
        {
            const auto ip = header(packet);
            if (!ip || read16(packet, 2) != packet.size())
            {
                return;
            }
            packet = packet.subspan(ip);
        }
        if (checksum(packet) != 0)
        {
            return;
        }
        const auto type_code = read16(packet, 0);
        const bool too_big = type_code == 0x0304;
        auto echo = packet;
        if (too_big)
        {
            const auto quoted = packet.subspan(8);
            const auto ip = header(quoted);
            if (!ip)
            {
                return;
            }
            echo = quoted.subspan(ip);
        }
        else if (type_code != 0)
        {
            return;
        }
        const auto key = (std::uint32_t(read16(echo, 4)) << 16) | read16(echo, 6);
        const auto found = pending.find(key);
        if (found == pending.end())
        {
            return;
        }
        auto &current = found->second;
        if (Clock::now() >= current.expiry->first)
        {
            return;
        }
        const auto &request = current.request;
        if (too_big)
        {
            const auto peer = current.destination.to_bytes();
            if (!std::equal(peer.begin(), peer.end(), packet.begin() + 24) ||
                !std::equal(request.begin(), request.begin() + 8, echo.begin()))
            {
                return;
            }
            finish(found, false, read16(packet, 6));
        }
        else if (sender.address() == current.destination &&
                 std::equal(echo.begin() + 4, echo.end(), request.begin() + 4, request.end()))
        {
            finish(found, true);
        }
    }

    void receive()
    {
        receiving = true;
        socket->async_receive_from(asio::buffer(input), sender, [this](asio::error_code ec, std::size_t count) {
            if (!ec)
                dispatch(Bytes(input).first(count));
            if ((groups || !pending.empty()) &&
                (!ec || ec == asio::error::operation_aborted || ec == asio::error::message_size))
                receive();
            else
                receiving = false;
        });
    }

    // Successful replies just remove their deadline. Only an earlier deadline needs a new wait.
    void arm()
    {
        if (deadlines.empty() || deadlines.begin()->first >= timer->expiry())
            return;
        timer->expires_at(deadlines.begin()->first);
        timer->async_wait([this](asio::error_code ec) {
            if (ec)
                return;
            const auto now = Clock::now();
            timer->expires_at(Clock::time_point::max());
            while (!deadlines.empty() && deadlines.begin()->first <= now)
                finish(pending.find(deadlines.begin()->second), false);
            arm();
        });
    }

    void idle()
    {
        if (groups || !pending.empty())
            return;
        timer->expires_at(Clock::time_point::max());
        asio::error_code ignored;
        socket->cancel(ignored);
    }

    void send(address_v4 address, const std::shared_ptr<Peer> &peer, std::uint16_t size,
              Clock::duration timeout, ICMP *sampler = nullptr)
    {
        do
        {
            ++sequence;
        } while (pending.contains(sequence));
        const auto key = sequence;
        BytesBuf request(size - 20);
        request[0] = 8;
        write16(request, 4, key >> 16);
        write16(request, 6, key & 65535);
        for (std::size_t pos = 8; pos < 20; pos += 2)
            write16(request, pos, random());
        write16(request, 2, checksum(request));

        // A probe must never block control_io or queue behind a congested sender.
        const auto sent = Clock::now();
        asio::error_code ec;
        socket->send_to(asio::buffer(request), icmp::endpoint(address, 0), 0, ec);
        auto expiry = deadlines.emplace(sent + timeout, key);
        const auto it = pending.emplace(key, Pending{address, peer, sampler, sent, expiry, std::move(request)}).first;
        if (ec)
        {
            finish(it, false);
            return;
        }
        if (!receiving)
            receive();
        arm();
    }

    void ping(address_v4 address, const std::shared_ptr<Peer> &peer, Clock::duration timeout, ICMP *sampler = nullptr)
    {
        if (peer)
        {
            ++peer->sampling;
            peer->mtu.sent();
        }
        send(address, peer, 40, timeout, sampler);
    }

    void finish(decltype(pending)::iterator it, bool passed, std::uint16_t hint = 0)
    {
        auto probe = std::move(it->second);
        deadlines.erase(probe.expiry);
        pending.erase(it);
        const auto now = Clock::now();
        const auto size = static_cast<std::uint16_t>(probe.request.size() + 20);
        auto &peer = probe.peer;
        if (auto *owner = probe.sampler)
        {
            auto &session = owner->sessions_.at(probe.destination);
            session.sampling = false;
            if (!owner->stopping_)
            {
                const std::chrono::duration<double, std::milli> rtt = now - probe.sent;
                session.state.quality.record(passed, rtt.count(), now);
            }
        }
        if (peer && size == 40)
        {
            --peer->sampling;
            const bool reachable = passed && df;
            const auto sizes = peer->mtu.next(reachable, now);
            for (const auto candidate : sizes)
                send(probe.destination, peer, candidate, 800ms);
            if (sizes.empty() && !peer->sampling && !peer->mtu.pending())
            {
                if (!reachable && (!probe.sampler || !probe.sampler->stopping_))
                    peer->echo_retry = now + failure_ttl;
                peer->wake();
            }
        }
        else if (peer && peer->mtu.record(size, passed, hint, now))
            peer->wake();
        idle();
    }

    void detach(ICMP &group)
    {
        for (auto it = pending.begin(); it != pending.end();)
        {
            auto current = it++;
            if (current->second.sampler == &group)
                finish(current, false);
        }
        --groups;
        idle();
    }

    std::shared_ptr<Peer> lookup(address_v4 address)
    {
        if (const auto it = peers.find(address); it != peers.end())
            return it->second;

        if (peers.size() >= 2048)
        {
            const auto now = Clock::now();
            const auto idle = std::ranges::find_if(peers, [now](const auto &entry) {
                return entry.second.use_count() == 1 && !entry.second->mtu.measured(now);
            });
            if (idle == peers.end())
                return {};
            peers.erase(idle);
        }
        auto peer = std::make_shared<Peer>();
        peers.emplace(address, peer);
        return peer;
    }

    // Return a cached or in-flight lookup. No peer means the caller should use the fallback.
    std::shared_ptr<Peer> ensure(asio::any_io_executor executor, address_v4 address, Clock::time_point now)
    {
        auto peer = lookup(address);
        if (!peer || peer->mtu.cached(now) || peer->mtu.pending())
            return peer;
        if (now < peer->echo_retry)
            return {};
        if (peer->sampling)
            return peer;

        try
        {
            open(executor);
        }
        catch (const asio::system_error &)
        {
            peer->echo_retry = now + failure_ttl;
            return {}; // Raw ICMP is optional for relay connections.
        }
        ping(address, peer, cold_echo_timeout);
        return peer->sampling ? peer : nullptr;
    }
};

static std::uint16_t mtu_or_fallback(const std::shared_ptr<Peer> &peer)
{
    const auto mtu = peer ? peer->mtu.measured(Clock::now()) : 0;
    return mtu ? mtu : PathMTU::fallback;
}

std::uint16_t ICMP::estimate_now(asio::any_io_executor executor, address_v4 address)
{
    return mtu_or_fallback(asio::use_service<Probes>(executor.context()).ensure(executor, address, Clock::now()));
}

asio::awaitable<std::uint16_t> ICMP::estimate(address_v4 address, Clock::time_point deadline)
{
    auto executor = co_await asio::this_coro::executor;
    const auto now = Clock::now();
    auto peer = asio::use_service<Probes>(executor.context()).ensure(executor, address, now);
    if (peer && !peer->mtu.cached(now))
    {
        // Each caller has its own deadline. Timing out never cancels the shared probes.
        const auto timer = peer->waiters.emplace(peer->waiters.end(), executor, deadline);
        ScopeGuard remove([&] { peer->waiters.erase(timer); });
        co_await timer->async_wait(use_nothrow_awaitable);
    }
    co_return mtu_or_fallback(peer);
}

ICMP::ICMP(asio::io_context &io_context, Duration interval, Duration timeout)
    : io_context_(io_context), interval_(interval), timeout_(timeout),
      tick_(io_context), finished_(io_context.get_executor())
{
    if (interval_ <= Duration::zero())
    {
        throw std::invalid_argument("ICMP interval must be positive");
    }
    if (timeout_ <= Duration::zero() || timeout_ >= interval_)
    {
        throw std::invalid_argument("ICMP timeout must be positive and shorter than the interval");
    }
}

void ICMP::run(std::vector<asio::ip::address_v4> destinations, const History &history)
{
    if (stopping_)
    {
        throw asio::system_error(asio::error::operation_aborted, "ICMP is closed");
    }

    if (!sessions_.empty())
    {
        throw std::logic_error("ICMP has already been started");
    }

    if (destinations.empty())
    {
        throw std::invalid_argument("ICMP requires at least one destination");
    }

    auto &probes = asio::use_service<Probes>(io_context_);
    try
    {
        for (const auto &destination : destinations)
        {
            if (destination.is_unspecified() || destination.is_multicast() || destination.to_uint() == 0xffffffffU)
            {
                throw std::invalid_argument("ICMP destination must be a unicast IPv4 address");
            }
            auto [entry, inserted] = sessions_.try_emplace(destination);
            if (!inserted)
            {
                throw std::invalid_argument("ICMP destinations must be unique");
            }
            if (const auto previous = history.find(destination); previous != history.end())
            {
                entry->second.state = previous->second;
            }
        }
        probes.open(io_context_.get_executor());
        asio::co_spawn(io_context_, schedule(), [this, &probes](std::exception_ptr) {
            stopping_ = true;
            probes.detach(*this);
            running_ = false;
            finished_.notify_all();
        });
        ++probes.groups;
        running_ = true;
    }
    catch (...)
    {
        sessions_.clear();
        throw;
    }
}

asio::awaitable<void> ICMP::schedule()
{
    auto &probes = asio::use_service<Probes>(io_context_);
    auto round = Clock::now();
    while (!stopping_)
    {
        // Space requests across the send window. Even the last peer gets its full timeout.
        const auto spacing = (interval_ - timeout_) / static_cast<Duration::rep>(sessions_.size());
        auto due = round;
        for (auto &[destination, session] : sessions_)
        {
            if (due > Clock::now())
            {
                tick_.expires_at(due);
                co_await tick_.async_wait(asio::use_awaitable);
            }
            if (stopping_)
                co_return;
            due += spacing;
            if (session.sampling)
                continue;
            session.sampling = true;
            ++session.state.transmitted;
            probes.ping(destination, probes.lookup(destination), timeout_, this);
        }
        do
        {
            round += interval_;
        } while (round <= Clock::now());
    }
}

std::optional<ICMP::Metrics> ICMP::metric(asio::ip::address_v4 destination, Clock::time_point now) const
{
    const auto found = sessions_.find(destination);
    if (found == sessions_.end())
    {
        return std::nullopt;
    }
    const auto &state = found->second.state;
    const auto &peers = asio::use_service<Probes>(io_context_).peers;
    const auto peer = peers.find(destination);
    const std::uint16_t mtu = peer == peers.end() ? 0 : peer->second->mtu.measured(now);
    return Metrics{state.transmitted, state.quality.assess(now), mtu};
}

ICMP::History ICMP::history() const
{
    History result;
    for (const auto &[destination, session] : sessions_)
    {
        result.emplace(destination, session.state);
    }
    return result;
}

void ICMP::stop()
{
    if (stopping_)
        return;
    stopping_ = true;
    if (running_)
        tick_.cancel();
}

asio::awaitable<void> ICMP::close()
{
    co_await asio::this_coro::reset_cancellation_state(asio::disable_cancellation());
    stop();
    if (running_)
        co_await finished_.wait();
}
