#ifndef RELAYWEAVE_BENCHMARK_RELAY_WORKLOAD_H
#define RELAYWEAVE_BENCHMARK_RELAY_WORKLOAD_H

#include "benchmark.h"
#include "xfr_channel.h"
#include <algorithm>
#include <array>
#include <asio/experimental/awaitable_operators.hpp>
#include <cstring>
#include <future>
#include <vector>

namespace relay_bench
{
using tcp = asio::ip::tcp;
using udp = asio::ip::udp;
using TLS = TLSStream;
using bench::require;
using namespace asio::experimental::awaitable_operators;
using namespace std::chrono_literals;

/** @brief Connect a pair of loopback sockets with Nagle disabled before timing. */
void connect(tcp::socket &client, tcp::socket &server)
{
    tcp::acceptor acceptor(client.get_executor(), {asio::ip::address_v4::loopback(), 0});
    client.connect(acceptor.local_endpoint());
    acceptor.accept(server);
    client.set_option(tcp::no_delay(true));
    server.set_option(tcp::no_delay(true));
}

/** @brief Create a datagram of at least eight bytes with an embedded sequence and direction marker. */
BytesBuf packet(std::size_t size, unsigned direction, std::uint64_t sequence)
{
    BytesBuf data(size, static_cast<std::uint8_t>(0x5a + direction));
    std::memcpy(data.data(), &sequence, sizeof(sequence));
    return data;
}

/** @brief Save nearest-rank RTT percentiles from a nonempty vector of microsecond samples. */
void add_latency(bench::Json &details, std::vector<double> &latency)
{
    std::sort(latency.begin(), latency.end());
    for (auto percent : {50, 95, 99})
    {
        details["rtt_p" + std::to_string(percent) + "_us"] = latency[(latency.size() * percent + 99) / 100 - 1];
    }
}

/** @brief Build a directional stream block with space for an eight-byte sequence. */
BytesBuf stream_pattern(std::size_t size, unsigned direction)
{
    BytesBuf data(size);
    for (std::size_t i = 8; i < size; ++i)
    {
        data[i] = static_cast<std::uint8_t>(i * 31 + direction * 67);
    }
    return data;
}

/** @brief Write the requested blocks without closing the stream. */
asio::awaitable<void> send(tcp::socket &stream, std::size_t chunks, std::size_t size, unsigned direction)
{
    auto data = stream_pattern(size, direction);
    for (std::uint64_t sequence = 0; sequence < chunks; ++sequence)
    {
        std::memcpy(data.data(), &sequence, sizeof(sequence));
        co_await asio::async_write(stream, asio::buffer(data), asio::use_awaitable);
    }
}

/** @brief Verify the exact byte count across arbitrary TCP read boundaries. */
asio::awaitable<void> receive(tcp::socket &stream, std::size_t chunks, std::size_t size, unsigned direction)
{
    BytesBuf data(tls_data_maximum_payload);
    auto expected = stream_pattern(size, direction);
    const auto total = chunks * size;
    for (std::size_t offset = 0; offset < total;)
    {
        const auto received = co_await stream.async_read_some(
            asio::buffer(data.data(), std::min(data.size(), total - offset)), asio::use_awaitable);
        for (std::size_t i = 0; i < received;)
        {
            const auto local = offset % size;
            if (local == 0)
            {
                const std::uint64_t sequence = offset / size;
                std::memcpy(expected.data(), &sequence, sizeof(sequence));
            }
            const auto count = std::min(size - local, received - i);
            require(std::memcmp(data.data() + i, expected.data() + local, count) == 0,
                    "relay corrupted or reordered business data");
            offset += count;
            i += count;
        }
    }
}

/** @brief Transfer and validate both directions concurrently on the application executor. */
asio::awaitable<void> exchange(tcp::socket &stream, std::size_t chunks, std::size_t size, unsigned direction)
{
    co_await (send(stream, chunks, size, direction) && receive(stream, chunks, size, 1 - direction));
}

/** @brief Half-close the application socket and reject any additional bytes before EOF. */
asio::awaitable<void> finish(tcp::socket &stream)
{
    stream.shutdown(tcp::socket::shutdown_send);
    std::array<std::uint8_t, 1> tail;
    const auto [error, bytes] = co_await stream.async_read_some(asio::buffer(tail), asio::as_tuple(asio::use_awaitable));
    require(error == asio::error::eof && !bytes, "expected clean EOF after business payload");
}

/** @brief Run one stream endpoint through payload transfer and half-close. */
asio::awaitable<void> business(tcp::socket &stream, std::size_t chunks, std::size_t size, unsigned direction)
{
    co_await exchange(stream, chunks, size, direction);
    co_await finish(stream);
}

/** @brief Run one bounded workload and propagate coroutine errors to the owner. */
void run(asio::io_context &io, asio::awaitable<void> task)
{
    io.restart();
    auto result = asio::co_spawn(io, std::move(task), asio::cancel_after(30s, asio::use_future));
    io.run();
    result.get();
}

} // namespace relay_bench

#endif
