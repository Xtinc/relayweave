#include "path_mtu.h"
#include "platform.h"
#include "tls_channel.h"
#include <algorithm>
#include <array>
#include <map>
#include <random>
#include <span>
#if RELAYWEAVE_PLATFORM_LINUX
#include <netinet/tcp.h>
#endif

namespace pmtu
{
using namespace std::chrono_literals;
using asio::ip::icmp;
using asio::ip::tcp;
using asio::ip::address_v4;

void Search::record(bool passed, std::uint16_t hint) noexcept
{
    if (!candidate_)
    {
        return;
    }
    if (passed)
    {
        lower_ = candidate_;
    }
    else
    {
        upper_ = candidate_ - 1;
        if (hint >= minimum && hint > lower_ && hint <= upper_)
        {
            // A router hint selects the next test. Only a reply confirms the size.
            candidate_ = upper_ = hint;
            return;
        }
    }

    candidate_ = 0;
    if (lower_ >= upper_)
    {
        return;
    }
    if (lower_)
    {
        candidate_ = (upper_ + lower_ + 1) / 2;
        return;
    }
    // Find one working size before bisecting the remaining interval.
    for (auto size : {1400, 1300, 1200, 1024, 576})
    {
        if (size <= upper_)
        {
            candidate_ = size;
            break;
        }
    }
}

namespace
{
// Quality sampling and connection setup share this entry on the probe executor.
struct Path
{
    std::uint16_t mtu = 0;
    Clock::time_point expires{};
    Clock::time_point next{};
    Search bounds;
    unsigned misses = 0;

    std::uint16_t measured(Clock::time_point now) const { return now < expires ? mtu : 0; }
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

/** @brief Own one outstanding request and its independent deadline until its waiter drains. */
struct Pending
{
    Pending(asio::any_io_executor executor, address_v4 peer, Clock::time_point until, std::size_t length)
        : timer(executor, until), destination(peer), request(length) {}
    asio::steady_timer timer;
    address_v4 destination;
    BytesBuf request;
    std::optional<std::uint16_t> result;
};

constexpr std::uint16_t replied = maximum + 1;

/** @brief Dispatch all echo and MTU replies on one raw socket per serial I/O context.
 * Requests own their buffers in the map. The receive operation exists only while requests are pending. */
struct Probes : asio::execution_context::service
{
    static inline asio::execution_context::id id;
    std::optional<icmp::socket> socket;
    std::map<std::uint32_t, Pending> pending;
    std::map<address_v4, Path> paths;
    std::mt19937 random{std::random_device{}()};
    std::uint32_t sequence = random();
    std::array<std::uint8_t, maximum + 128> input{};
    icmp::endpoint sender;
    bool df = false;
    bool receiving = false;
    bool stopping = false;

    explicit Probes(asio::execution_context &io) : service(io) {}
    void shutdown() override
    {
        stopping = true;
        socket.reset();
    }

    void open(asio::any_io_executor executor)
    {
        if (socket)
        {
            return;
        }
        socket.emplace(executor, icmp::endpoint(address_v4::any(), 0));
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
        if (current.result || Clock::now() >= current.timer.expiry())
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
            current.result = std::min(read16(packet, 6), maximum);
        }
        else if (sender.address() == current.destination &&
                 std::equal(echo.begin() + 4, echo.end(), request.begin() + 4, request.end()))
        {
            current.result = replied;
        }
        if (current.result)
        {
            current.timer.cancel();
        }
    }

    asio::awaitable<void> receive()
    {
        ScopeGuard done([this]() { receiving = false; });
        while (!pending.empty())
        {
            auto [ec, count] = co_await socket->async_receive_from(asio::buffer(input), sender, use_nothrow_awaitable);
            if (!ec)
            {
                dispatch(Bytes(input).first(count));
            }
            else if (ec != asio::error::operation_aborted && ec != asio::error::message_size)
            {
                break;
            }
        }
    }

    asio::awaitable<std::optional<std::uint16_t>> exchange(address_v4 peer, std::uint16_t size,
                                                            Clock::time_point until)
    {
        const auto executor = socket->get_executor();
        while (pending.contains(++sequence))
        {
        }
        const auto key = sequence;
        auto &current = pending.try_emplace(key, executor, peer, until, size - 20).first->second;
        ScopeGuard erase([this, key]() {
            pending.erase(key);
            if (pending.empty() && receiving && !stopping)
            {
                asio::error_code ignored;
                socket->cancel(ignored);
            }
        });
        auto &request = current.request;
        request[0] = 8;
        write16(request, 4, key >> 16);
        write16(request, 6, key & 65535);
        for (std::size_t pos = 8; pos < 20; pos += 2)
        {
            write16(request, pos, random());
        }
        write16(request, 2, checksum(request));
        if (!receiving)
        {
            receiving = true;
            asio::co_spawn(executor, receive(), asio::detached);
        }
        const icmp::endpoint endpoint(peer, 0);
        auto [ec, sent] = co_await socket->async_send_to(asio::buffer(request), endpoint,
                                                       asio::cancel_at(until, use_nothrow_awaitable));
        if (ec == asio::error::message_size)
        {
            co_return 0;
        }
        if (!ec && sent == request.size() && !current.result)
        {
            co_await current.timer.async_wait(use_nothrow_awaitable);
        }
        co_return current.result;
    }

    // A quality tick lends its own deadline to the size search. A silent candidate
    // is retried on later ticks, never delaying the independent small echo.
    asio::awaitable<void> search(address_v4 peer, Path &path, Clock::time_point deadline, bool periodic)
    {
        ScopeGuard done([&] { path.next = Clock::now() + 5s; });
        try
        {
            open(co_await asio::this_coro::executor);
        }
        catch (const asio::system_error &)
        {
            co_return; // Raw ICMP is optional for relay connections.
        }
        if (!df)
        {
            co_return;
        }
        while (path.bounds.next() && Clock::now() < deadline)
        {
            const auto until = periodic ? deadline : std::min(deadline, Clock::now() + 70ms);
            const auto result = co_await exchange(peer, path.bounds.next(), until);
            if (!result && periodic && ++path.misses < 3)
            {
                continue;
            }
            path.misses = 0;
            path.bounds.record(result == replied, result.value_or(0));
        }
        if (periodic && path.bounds.next())
        {
            path.next = deadline; // Resume this search on the next tick.
            done.dismiss();
            co_return;
        }
        const auto mtu = path.bounds.confirmed();
        path.bounds = {};
        path.misses = 0;
        if (mtu)
        {
            path.mtu = mtu;
            const auto now = Clock::now();
            path.next = now + 60s;
            path.expires = now + 120s;
            done.dismiss();
        }
    }

    std::uint16_t refresh(asio::any_io_executor executor, address_v4 peer, Clock::time_point deadline, bool periodic)
    {
        const auto now = Clock::now();
        if (paths.size() >= 2048 && !paths.contains(peer))
        {
            // A running search pins its map entry with next == time_point::max().
            const auto idle = std::find_if(paths.begin(), paths.end(), [now](const auto &entry) {
                return entry.second.next <= now && entry.second.expires <= now;
            });
            if (idle == paths.end())
            {
                return 0;
            }
            paths.erase(idle);
        }
        auto &path = paths[peer];
        const auto mtu = path.measured(now);
        if (now >= path.next)
        {
            path.next = Clock::time_point::max();
            asio::co_spawn(executor, search(peer, path, deadline, periodic), asio::detached);
        }
        return mtu;
    }
};
}

void open_icmp(asio::any_io_executor executor)
{
    asio::use_service<Probes>(executor.context()).open(executor);
}

std::uint16_t measured(asio::io_context &io, address_v4 peer, Clock::time_point now)
{
    const auto &paths = asio::use_service<Probes>(io).paths;
    const auto it = paths.find(peer);
    return it == paths.end() ? 0 : it->second.measured(now);
}

asio::awaitable<bool> reachable(address_v4 peer, Clock::time_point deadline)
{
    auto executor = co_await asio::this_coro::executor;
    auto &probes = asio::use_service<Probes>(executor.context());
    probes.refresh(executor, peer, deadline, true);
    co_return (co_await probes.exchange(peer, 40, deadline)) == replied;
}

asio::awaitable<std::uint16_t> estimate(address_v4 peer)
{
    auto executor = co_await asio::this_coro::executor;
    auto &probes = asio::use_service<Probes>(executor.context());
    const auto mtu = probes.refresh(executor, peer, Clock::now() + 300ms, false);
    co_return mtu ? mtu : fallback;
}

asio::awaitable<asio::error_code> connect_one(tcp::socket &socket, tcp::endpoint peer, Clock::time_point deadline,
                                             asio::any_io_executor probes, std::uint16_t ceiling)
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
        const auto initial = co_await (probes ? asio::co_spawn(probes, estimate(address), asio::use_awaitable)
                                              : estimate(address));
        if (!socket.is_open()) // Cancelled while switching executors.
        {
            co_return asio::error::operation_aborted;
        }
        const auto mtu = std::min(ceiling, initial);
#if RELAYWEAVE_PLATFORM_LINUX
        const int mss = mtu - 40;
        if (::setsockopt(socket.native_handle(), IPPROTO_TCP, TCP_MAXSEG, &mss, sizeof(mss)) != 0)
        {
            throw std::system_error(errno, std::system_category(), "TCP_MAXSEG");
        }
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
    if (Clock::now() >= deadline)
    {
        co_return asio::error::timed_out;
    }
    auto [ec] = co_await socket.async_connect(peer, asio::cancel_at(deadline, use_nothrow_awaitable));
    co_return ec;
}

asio::awaitable<tcp::endpoint> connect(tcp::socket &socket, const tcp::resolver::results_type &endpoints,
                                       Clock::duration timeout, std::uint16_t ceiling, asio::any_io_executor probes)
{
    const auto deadline = Clock::now() + timeout;
    asio::error_code last = asio::error::host_not_found;
    for (const auto &entry : endpoints)
    {
        last = co_await connect_one(socket, entry.endpoint(), deadline, probes, ceiling);
        if (!last)
        {
            co_return entry.endpoint();
        }
        if (last == asio::error::operation_aborted || Clock::now() >= deadline)
        {
            break;
        }
    }
    throw asio::system_error(last, "connect relay peer");
}

asio::awaitable<void> start_control(TLSChannel &channel, std::uint16_t &ceiling, std::string host,
                                    std::optional<std::string> sni)
{
    try
    {
        co_await channel.start(std::move(host), std::move(sni));
        ceiling = maximum;
    }
    catch (const asio::system_error &error)
    {
        if (error.code() == asio::error::operation_aborted || error.code() == asio::error::timed_out)
        {
            ceiling = ceiling == maximum ? fallback : minimum;
        }
        throw;
    }
}
}
