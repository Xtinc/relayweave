#include "relay_workload.h"
#include "dtls_channel.h"
#include "test_data.h"
#include <asio/experimental/parallel_group.hpp>

namespace
{
using namespace relay_bench;

/** @brief Own both connected UDP relays and their application peers on one executor. */
struct Sockets
{
    asio::io_context io{1};
    const udp::endpoint loopback{asio::ip::address_v4::loopback(), 0};
    udp::socket left{io, loopback};
    udp::socket right{io, loopback};
    udp::socket local{io, loopback};
    udp::socket remote{io, loopback};
    udp::socket upstream{io, loopback};
    udp::socket downstream{io, loopback};
    UdpChannel consumer;
    UdpChannel producer;

    /** @brief Activate the two directional budgets before injecting application traffic. */
    Sockets()
    {
        auto pair = [](udp::socket &a, udp::socket &b) {
            a.connect(b.local_endpoint());
            b.connect(a.local_endpoint());
        };
        pair(left, local);
        pair(upstream, downstream);
        pair(remote, right);
        const auto header = DatagramHeader::encode(1);
        const UdpLimits limits{UdpLimits::largest, UdpLimits::largest};
        consumer.configure(header, DatagramHeader::maximum_user_payload);
        producer.configure(header, DatagramHeader::maximum_user_payload);
        consumer.activate(upstream, limits, false);
        producer.activate(downstream, limits, true);
    }

    /** @brief Cancel and join both relay loops after traffic finishes. */
    void run(asio::awaitable<void> traffic, bool encrypted, bench::Report *report = nullptr)
    {
        auto transfer = [&](auto &source, auto &sink) -> asio::awaitable<void> {
            const auto [order, left_error, right_error, traffic_error] =
                co_await asio::experimental::make_parallel_group(
                    asio::co_spawn(io, relay_udp_connected(local, upstream, source), asio::deferred),
                    asio::co_spawn(io, relay_udp_connected(remote, downstream, sink), asio::deferred),
                    asio::co_spawn(io, std::move(traffic), asio::deferred)
                ).async_wait(asio::experimental::wait_for_one(), asio::use_awaitable);
            if (order[0] != 2)
            {
                const auto error = order[0] == 0 ? left_error : right_error;
                if (error)
                {
                    std::rethrow_exception(error);
                }
                throw std::runtime_error("UDP relay exited before traffic completed");
            }
            if (traffic_error)
            {
                std::rethrow_exception(traffic_error);
            }
        };
        if (!encrypted)
        {
            relay_bench::run(io, transfer(consumer, producer));
            return;
        }
        asio::ssl::context identity(asio::ssl::context::tls);
        const auto dir = test_data::directory();
        identity.use_certificate_chain_file((dir / "tls_channel_test_client.pem").string());
        identity.use_private_key_file((dir / "tls_channel_test_client.key").string(), asio::ssl::context::pem);
        auto context = make_dtls_context(identity);
        DtlsChannel client(context, consumer, false, "echo");
        DtlsChannel server(context, producer, true, "echo");
        const auto deadline = bench::Clock::now() + 5s;
        auto accept = [&]() -> asio::awaitable<void> {
            co_await server.handshake(downstream, deadline);
            co_await server.confirm(downstream);
        };
        bench::Timer setup;
        relay_bench::run(io, client.handshake(upstream, deadline) && accept());
        setup.stop();
        if (report)
        {
            report->add("handshake/dtls12_rpk", 1, 0, setup, 1, {{"includes_service_confirmation", true}});
        }
        relay_bench::run(io, transfer(client, server));
    }
};

void roundtrip(bench::Report &report, std::size_t size, bool encrypted)
{
    Sockets sockets;
    auto traffic = [&]() -> asio::awaitable<void> {
        BytesBuf returned(size + 1);
        auto data = packet(size, 0, 0);
        std::vector<double> latency;
        latency.reserve(report.iterations);
        bench::Timer timer;
        for (std::uint64_t sequence = 0; sequence < report.iterations; ++sequence)
        {
            std::memcpy(data.data(), &sequence, sizeof(sequence));
            const auto began = bench::Clock::now();
            require(co_await sockets.left.async_send(asio::buffer(data), asio::use_awaitable) == size, "short UDP request");
            const auto count = co_await sockets.right.async_receive(asio::buffer(returned), asio::use_awaitable);
            require(count == size && std::equal(data.begin(), data.end(), returned.begin()), "UDP request changed");
            require(co_await sockets.right.async_send(asio::buffer(returned.data(), count), asio::use_awaitable) == size,
                    "short UDP reply");
            const auto received = co_await sockets.left.async_receive(asio::buffer(returned), asio::use_awaitable);
            require(received == size && std::equal(data.begin(), data.end(), returned.begin()), "UDP reply changed");
            latency.push_back(std::chrono::duration<double, std::micro>(bench::Clock::now() - began).count());
        }
        timer.stop();
        bench::Json details{{"packet_bytes", size}, {"in_flight", 1}, {"fragment_budget", UdpLimits::largest}};
        add_latency(details, latency);
        const std::string name = encrypted ? "relay/dtls/framed/roundtrip/" : "relay/udp/framed/roundtrip/";
        report.add(name + std::to_string(size), report.iterations,
                   report.iterations * size * 2, timer, report.iterations, std::move(details));
    };
    sockets.run(traffic(), encrypted, size == 1400 ? &report : nullptr);
}

/** @brief End timing at the later of the last injection and last delivery, excluding idle drain time. */
void saturation(bench::Report &report, bool encrypted)
{
    Sockets sockets;
    /** @brief Track unique deliveries for one direction until the drain window closes. */
    struct Direction
    {
        std::vector<bool> seen;
        std::uint64_t received = 0;
        std::uint64_t reordered = 0;
        std::uint64_t highest = 0;
    };
    std::array<Direction, 2> directions;
    for (auto &direction : directions)
    {
        direction.seen.resize(report.iterations);
    }

    bool draining = false;
    bench::Timer timer;
    double injection_seconds = 0;
    auto send = [&](udp::socket &socket, unsigned direction) -> asio::awaitable<void> {
        auto data = packet(1400, direction, 0);
        for (std::uint64_t sequence = 0; sequence < report.iterations; ++sequence)
        {
            std::memcpy(data.data(), &sequence, sizeof(sequence));
            require(co_await socket.async_send(asio::buffer(data), asio::use_awaitable) == data.size(),
                    "truncated UDP injection");
        }
    };
    auto receive = [&](udp::socket &socket, unsigned direction) -> asio::awaitable<void> {
        BytesBuf data(1401);
        auto &stats = directions[direction];
        const auto expected = packet(1400, direction, 0);
        for (;;)
        {
            const auto [error, size] = co_await socket.async_receive(asio::buffer(data), asio::as_tuple(asio::use_awaitable));
            if (error == asio::error::operation_aborted && draining)
            {
                co_return;
            }
            if (error)
            {
                throw asio::system_error(error);
            }
            require(size == expected.size(), "UDP saturation payload size changed");
            std::uint64_t sequence;
            std::memcpy(&sequence, data.data(), sizeof(sequence));
            require(sequence < report.iterations && !stats.seen[sequence], "UDP invalid or duplicate sequence");
            require(std::equal(expected.begin() + 8, expected.end(), data.begin() + 8), "UDP saturation payload changed");
            stats.seen[sequence] = true;
            if (stats.received && sequence < stats.highest)
            {
                ++stats.reordered;
            }
            stats.highest = std::max(stats.highest, sequence);
            ++stats.received;
            if (injection_seconds > 0)
            {
                timer.stop();
            }
            if (draining)
            {
                co_return;
            }
        }
    };
    auto inject_and_drain = [&]() -> asio::awaitable<void> {
        co_await (send(sockets.left, 0) && send(sockets.right, 1));
        timer.stop();
        injection_seconds = std::chrono::duration<double>(*timer.wall_end - timer.wall).count();
        asio::steady_timer drain(sockets.io, 200ms);
        co_await drain.async_wait(asio::use_awaitable);
        draining = true;
        sockets.left.cancel();
        sockets.right.cancel();
    };
    auto traffic = [&]() -> asio::awaitable<void> {
        timer = bench::Timer{};
        co_await (inject_and_drain() && receive(sockets.right, 0) && receive(sockets.left, 1));
        const auto received = directions[0].received + directions[1].received;
        require(directions[0].received > 0 && directions[1].received > 0, "UDP relay made no progress");
        const auto offered = report.iterations * 2;
        report.add(encrypted ? "relay/dtls/framed/saturation" : "relay/udp/framed/saturation",
                   received, received * 1400, timer, received,
                   {{"packet_bytes", 1400}, {"directions", 2}, {"offered_packets", offered},
                    {"fragment_budget", UdpLimits::largest}, {"received_packets", received},
                    {"lost_packets", offered - received}, {"loss_pct", (offered - received) * 100.0 / offered},
                    {"received_by_direction", {directions[0].received, directions[1].received}},
                    {"reordered_packets", directions[0].reordered + directions[1].reordered},
                    {"injection_seconds", injection_seconds}, {"offered_pps", offered / injection_seconds},
                    {"drain_ms", 200}, {"measurement_end", "last_injection_or_delivery"}});
    };
    sockets.run(traffic(), encrypted);
}
} // namespace

int main(int argc, char **argv)
{
    try
    {
        bench::Report report(argc, argv, 65536);
        for (unsigned i = 0; i < report.repeats; ++i)
        {
            for (const bool encrypted : {false, true})
            {
                roundtrip(report, 1400, encrypted);
                roundtrip(report, 4096, encrypted);
                saturation(report, encrypted);
            }
        }
        report.save();
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
