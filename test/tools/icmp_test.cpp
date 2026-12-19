#include "icmp.h"
#include <charconv>
#include <exception>
#include <iomanip>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>

namespace
{
using ICMPProtocol = asio::ip::icmp;

asio::awaitable<asio::ip::address_v4> resolve_target(std::string target)
{
    asio::error_code address_error;
    const auto address = asio::ip::make_address_v4(target, address_error);
    if (!address_error)
    {
        co_return address;
    }

    const auto executor = co_await asio::this_coro::executor;
    ICMPProtocol::resolver resolver(executor);
    const auto endpoints =
        co_await resolver.async_resolve(ICMPProtocol::v4(), target, "", asio::use_awaitable);
    for (const auto &entry : endpoints)
    {
        if (entry.endpoint().address().is_v4())
        {
            co_return entry.endpoint().address().to_v4();
        }
    }
    throw std::runtime_error("no IPv4 address found for " + target);
}

std::size_t parse_count(std::string_view text)
{
    std::size_t count = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), count);
    if (error != std::errc{} || end != text.data() + text.size() || count == 0)
    {
        throw std::invalid_argument("ping count must be a positive integer");
    }
    return count;
}

void print_metrics(std::string_view target, const ICMP::Metrics &metrics)
{
    const auto &probe_metrics = metrics.assessment.metrics;
    std::cout << "\n--- " << target << " ping metrics ---\n"
              << metrics.transmitted << " packets transmitted, " << metrics.assessment.total_received << " received, "
              << std::fixed << std::setprecision(1) << probe_metrics.loss_rate * 100.0 << "% packet loss\n";
    std::cout << "PMTU = " << (metrics.mtu ? std::to_string(metrics.mtu) : "unknown") << '\n';
    if (const auto &rtt = probe_metrics.rtt)
    {
        std::cout << std::setprecision(3) << "rtt_ema_30s = " << rtt->mean_ms
                  << " ms, rtt_stddev_ema_30s = " << rtt->jitter_ms << " ms\n";
        if (metrics.assessment.quality.cost)
        {
            std::cout << "quality_cost = " << *metrics.assessment.quality.cost
                      << ", confidence = " << metrics.assessment.quality.confidence << '\n';
        }
    }
}

asio::awaitable<void> start(std::string target, asio::io_context &io_context,
                            std::size_t count, std::optional<ICMP> &icmp)
{
    const auto destination = co_await resolve_target(target);
    std::cout << "PING " << target << " (" << destination.to_string() << ")" << std::endl;
    icmp.emplace(io_context, std::chrono::seconds(1), LinkQuality::scoring_timeout);

    icmp->run({destination});
    asio::steady_timer wait(io_context);
    while (icmp->metric(destination).value().assessment.total_completed < count)
    {
        wait.expires_after(std::chrono::milliseconds(10));
        co_await wait.async_wait(asio::use_awaitable);
    }
    co_await icmp->close();
    print_metrics(target, icmp->metric(destination).value());
}
} // namespace

int main(int argc, char **argv)
{
    if (argc < 2 || argc > 3)
    {
        std::cerr << "usage: " << argv[0] << " <IPv4-or-hostname> [count]\n";
        return 2;
    }

    try
    {
        const auto count = argc == 3 ? parse_count(argv[2]) : 4;

        asio::io_context io_context(1);
        std::optional<ICMP> icmp;
        auto result = asio::co_spawn(io_context, start(argv[1], io_context, count, icmp), asio::use_future);
        io_context.run();
        result.get();
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "ping: " << error.what() << '\n';
        return 1;
    }
}
