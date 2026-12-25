#include "probe_set.h"
#include <iostream>

namespace
{
void require(bool condition, const char *message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

asio::awaitable<void> verify(asio::io_context &io, ProbeSet &probes)
{
    // Resolution and shutdown must work even when no raw socket can be opened.
    probes.set_targets({{"unsupported", "::1"}});
    require(co_await probes.refresh(), "Failed resolution did not finish its refresh");
    require(probes.metrics().empty(), "Unresolved target supplied fabricated measurements");
    asio::steady_timer timer(io, std::chrono::milliseconds(5));
    co_await timer.async_wait(asio::use_awaitable);
    require(co_await probes.refresh(), "Resolution failure could not be retried");

    probes.set_targets({{"obsolete", "localhost"}});
    asio::post(io, [&probes] { probes.set_targets({{"current", "::1"}}); });
    require(!co_await probes.refresh(), "DNS committed an obsolete configuration");
    require(co_await probes.refresh(), "The replacement configuration was not applied");

    probes.set_targets({{"entry", "localhost"}});
    asio::post(io, [&probes] { probes.stop(); });
    require(co_await probes.refresh(), "Stopping during DNS requested another refresh");
    require(probes.metrics().empty() && !probes.metric("entry"), "Stopped probes exposed measurements");
    probes.stop();
    require(co_await probes.refresh(), "A stopped probe set requested a retry");
}
}

int main()
{
    try
    {
        asio::io_context io(1);
        ProbeSet probes(io);
        auto result = asio::co_spawn(io, verify(io, probes), asio::use_future);
        io.run();
        result.get();
        std::cout << "[PASS] ProbeSet failed DNS retry, configuration revision and stop during refresh\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
