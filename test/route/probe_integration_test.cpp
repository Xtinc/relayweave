#include "node_address_fixture.h"
#include "path_mtu.h"
#include "platform.h"
#include "agent_routing.h"
#include "link_quality.h"
#include "member_access.h"

TEST_MEMBER(AgentRouting, best_path)
#include <asio/experimental/awaitable_operators.hpp>

#include <algorithm>
#include <cmath>
#if RELAYWEAVE_PLATFORM_LINUX
#include <filesystem>
#include <netinet/tcp.h>
#endif
#include <iostream>
#include <stdexcept>

namespace
{
using namespace std::chrono_literals;
void require(bool condition, const char *message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

std::optional<RouteGraph::Path> best_candidate(const AgentRouting &routing, std::string_view destination)
{
    return test_access::AgentRouting_best_path(routing, std::string(destination), AgentRouting::Clock::now());
}

asio::awaitable<void> wait(std::chrono::milliseconds duration)
{
    asio::steady_timer timer(co_await asio::this_coro::executor, duration);
    co_await timer.async_wait(asio::use_awaitable);
}

#if RELAYWEAVE_PLATFORM_LINUX
std::size_t raw_icmp_count()
{
    std::size_t count = 0;
    for (const auto &file : std::filesystem::directory_iterator("/proc/self/fd"))
    {
        const auto fd = std::stoi(file.path().filename().string());
        int protocol = 0;
        socklen_t length = sizeof(protocol);
        if (::getsockopt(fd, SOL_SOCKET, SO_PROTOCOL, &protocol, &length) == 0 && protocol == IPPROTO_ICMP)
        {
            ++count;
        }
    }
    return count;
}
#endif

#if RELAYWEAVE_PLATFORM_LINUX || (RELAYWEAVE_PLATFORM_WINDOWS && defined(IP_USER_MTU))
asio::awaitable<void> verify_tcp_mss(asio::io_context &io)
{
    using asio::ip::tcp;
    const auto peer = asio::ip::address_v4::loopback();
    tcp::acceptor listener(io, {peer, 0});
    const auto connect = [&](tcp::socket &client, std::uint16_t ceiling = pmtu::maximum) -> asio::awaitable<tcp::socket> {
        const auto ec = co_await pmtu::connect_one(client, listener.local_endpoint(), pmtu::Clock::now() + 1s, {}, ceiling);
        require(!ec, "TCP connection failed during PMTU bootstrap");
        co_return co_await listener.async_accept(asio::use_awaitable);
    };
    const auto mss = [](tcp::socket &socket) {
        int value = 0;
        socklen_t length = sizeof(value);
        require(::getsockopt(socket.native_handle(), IPPROTO_TCP, TCP_MAXSEG,
                             reinterpret_cast<char *>(&value), &length) == 0,
                "Could not read effective TCP MSS");
        return value;
    };
    tcp::socket first(io), second(io);
    auto first_peer = co_await connect(first);
    const auto initial = mss(first);
    require(initial > 0 && initial <= pmtu::fallback - 40, "Cold connection ignored the conservative MSS");
#if RELAYWEAVE_PLATFORM_LINUX
    require(mss(first_peer) <= pmtu::fallback - 40, "Cold connection did not advertise the conservative MSS");
#endif
    // Observe the search started by connect_one without starting another one.
    const auto deadline = pmtu::Clock::now() + 1s;
    while (pmtu::measured(io, peer, pmtu::Clock::now()) != pmtu::maximum)
    {
        require(pmtu::Clock::now() < deadline, "TCP probe did not finish");
        co_await wait(1ms);
    }
    const std::array<char, 1> payload{'x'};
    co_await asio::async_write(first, asio::buffer(payload), asio::use_awaitable);
    co_await asio::async_write(first_peer, asio::buffer(payload), asio::use_awaitable);
    require(mss(first) == initial, "A later PMTU measurement changed an established connection");
    auto second_peer = co_await connect(second);
    require(mss(second) > initial, "New connection ignored cached PMTU");
#if RELAYWEAVE_PLATFORM_LINUX
    require(mss(second_peer) > initial, "New connection did not advertise the cached MSS");
#else
    require(mss(second) == pmtu::maximum - 40, "Windows ignored the cached IPv4 limit");
    tcp::socket retry(io);
    auto retry_peer = co_await connect(retry, pmtu::minimum);
    require(mss(retry) == pmtu::minimum - 40, "Windows ignored the retry ceiling");
#endif
}
#endif

asio::awaitable<void> verify(asio::io_context &io)
{
    const auto loopback = asio::ip::make_address_v4("127.0.0.1");
    const auto other = asio::ip::make_address_v4("127.0.0.2");
    ICMP probes(io, 100ms, 80ms);
    ICMP concurrent(io, 100ms, 80ms);
#if RELAYWEAVE_PLATFORM_LINUX
    const auto before_open = raw_icmp_count();
#endif
#if RELAYWEAVE_PLATFORM_LINUX || (RELAYWEAVE_PLATFORM_WINDOWS && defined(IP_USER_MTU))
    co_await verify_tcp_mss(io);
#endif
    probes.run({loopback, other});
    concurrent.run({loopback});
    while (probes.metric(loopback)->assessment.total_received < 3 || probes.metric(other)->assessment.total_received < 3 ||
           concurrent.metric(loopback)->assessment.total_received < 3)
    {
        co_await wait(1ms);
    }
#if RELAYWEAVE_PLATFORM_LINUX
    require(raw_icmp_count() == before_open + 1,
            "Concurrent quality and PMTU probes must share a single ICMP socket per context");
#endif
#if RELAYWEAVE_PLATFORM_WINDOWS || RELAYWEAVE_PLATFORM_LINUX
    require(probes.metric(loopback)->mtu == 1500 && probes.metric(other)->mtu == 1500 &&
                concurrent.metric(loopback)->mtu == 1500,
            "Shared ICMP socket failed to distinguish PMTU probes from quality echoes");
    require(co_await pmtu::estimate(other) == 1500, "Relay lookup ignored the quality sampler's PMTU");
#endif
    require(probes.metric(loopback, ICMP::Clock::now() + 121s)->mtu == 0, "Expired MTU still reported");
    co_await probes.close();
    const auto received_before_close = concurrent.metric(loopback)->assessment.total_received;
    while (concurrent.metric(loopback)->assessment.total_received == received_before_close)
    {
        co_await wait(1ms);
    }
    co_await concurrent.close();
    require(concurrent.metric(loopback)->assessment.total_received >= 3,
            "Concurrent ICMP instances interfered with one another");
    for (const auto address : {loopback, other})
    {
        const auto metric = probes.metric(address).value();
        require(metric.transmitted >= 3 && metric.assessment.total_received >= 3 &&
                    metric.assessment.total_completed == metric.assessment.total_received,
                "Concurrent loopback probes did not complete successfully");
        require(metric.assessment.quality.usable && metric.assessment.quality.cost && *metric.assessment.quality.cost < 10.0,
                "Real replies did not produce usable quality");
    }

    const auto history = probes.history();
    const auto &previous = history.at(loopback);
    const auto previous_metrics = probes.metric(loopback).value();
    ICMP resumed(io, 100ms, 80ms);
    resumed.run({loopback}, history);
    while (resumed.metric(loopback)->assessment.total_received < previous_metrics.assessment.total_received + 2)
        co_await wait(1ms);
    co_await resumed.close();
    require(resumed.metric(loopback)->mtu == previous_metrics.mtu,
            "Rebuilding a fresh target repeated its PMTU search");
    const auto restored = resumed.metric(loopback).value();
    require(restored.transmitted >= previous.transmitted + 2 &&
                restored.assessment.total_completed >= previous_metrics.assessment.total_completed + 2 &&
                restored.assessment.total_received == restored.assessment.total_completed,
            "Rebuilding probes lost EMA history or reset completed measurements");

    // Two cancelled sends distinguish retained history from a single new probe in flight.
    // co_spawn may start the next send inline when run() is called on the probe executor.
    auto cancelled_send_history = history;
    cancelled_send_history.at(loopback).transmitted += 2;
    ICMP retained_sends(io, 100ms, 80ms);
    retained_sends.run({loopback}, cancelled_send_history);
    const auto initial = retained_sends.metric(loopback).value();
    while (retained_sends.metric(loopback)->assessment.total_received < previous_metrics.assessment.total_received + 1)
        co_await wait(1ms);
    co_await retained_sends.close();
    const auto retained = retained_sends.metric(loopback).value();
    const auto baseline = cancelled_send_history.at(loopback).transmitted;
    require(initial.transmitted >= baseline && initial.transmitted <= baseline + 1 &&
                initial.assessment.total_completed == previous_metrics.assessment.total_completed,
            "Rebuilding probes replaced the actual send count with completed samples");
    const auto completed = retained.assessment.total_completed - previous_metrics.assessment.total_completed;
    require(completed >= 1 && retained.transmitted >= baseline + completed &&
                retained.transmitted <= baseline + completed + 1,
            "Resumed probes lost a cancelled send or counted it as a completed sample");

    ProbeSet shared(io);
    std::exception_ptr shared_failure;
    try
    {
        shared.set_targets({{"A", "127.0.0.1"}, {"alias", "127.0.0.1"}});
        require(co_await shared.refresh(), "Initial shared probes were not configured");
        co_await wait(200ms);
        auto metrics = shared.metrics();
        require(metrics.size() == 2 && metrics[0].assessment.total_received == 1 &&
                metrics[1].assessment.total_received == 1, "Aliases did not share a real probe");
        const auto completed = metrics[0].assessment.total_completed;
        shared.set_targets({{"renamed", "127.0.0.1"}, {"bad", "::1"}});
        require(shared.metrics().empty() && !shared.metric("A") && !shared.metric("alias"),
                "Removed identities remained visible before DNS completed");
        require(co_await shared.refresh(), "Partial resolution did not complete");
        co_await wait(100ms);
        metrics = shared.metrics();
        require(metrics.size() == 1 && metrics[0].node_id == "renamed" && shared.metric("renamed") &&
                metrics[0].assessment.total_completed == completed,
                "Identity update or failed DNS rebuilt the healthy probe");
        require(co_await shared.refresh(), "Failed DNS retry did not complete");
        co_await wait(100ms);
        require(shared.metrics()[0].assessment.total_completed == completed,
                "Retrying unresolved targets interrupted the healthy schedule");
        co_await wait(800ms);
        require(shared.metrics()[0].assessment.total_received >= 2, "Healthy probes stopped after partial DNS failure");
        const auto before_rebuild = shared.metrics()[0].assessment.total_completed;
        shared.set_targets({{"renamed", "127.0.0.1"}, {"new", "127.0.0.2"}});
        require(shared.metrics().size() == 1 && shared.metrics()[0].node_id == "renamed",
                "An unchanged identity lost its live measurements during target update");
        require(co_await shared.refresh(), "Changed address set did not apply");
        co_await wait(100ms);
        metrics = shared.metrics();
        for (const auto &metric : metrics)
        {
            if (metric.node_id == "renamed")
            {
                require(metric.assessment.total_completed >= before_rebuild, "Unchanged address lost its history");
            }
            else
            {
                require(metric.assessment.total_completed == 1, "New address inherited another link's history");
            }
        }
        shared.set_targets({{"renamed", "127.0.0.2"}, {"new", "127.0.0.2"}});
        metrics = shared.metrics();
        require(metrics.size() == 1 && metrics[0].node_id == "new",
                "Changed address retained measurements from the old destination");
    }
    catch (...)
    {
        shared_failure = std::current_exception();
    }
    co_await shared.close();
    require(shared.metrics().empty(), "Closed shared probes expose stale measurements");
    if (shared_failure)
    {
        std::rethrow_exception(shared_failure);
    }

    AgentRouting routing(io, 2, "default");
    routing.set_required_targets({{"entry", "127.0.0.1"}});
    auto now = AgentRouting::Clock::now();
    routing.begin_request(1, now);
    LinkQuality::Summary quality;
    quality.cost = 10.0;
    quality.confidence = 1.0;
    quality.usable = true;
    using Json = nlohmann::json;
    // An unresolved destination must initially use the measured entry and reported Node link.
    const Json snapshot{
        {"request_id", 1u}, {"epoch", 1u}, {"snapshot_version", 1u}, {"created_age_ms", 0u},
        {"nodes", Json::array({{{"node_id", "entry"}, {"network_ports", test_node_address("127.0.0.1").to_params().at("network_ports")}, {"report_age_ms", 0u}},
                               {{"node_id", "service"}, {"network_ports", test_node_address("unresolved.invalid").to_params().at("network_ports")}, {"report_age_ms", 0u}}})},
        {"links", Json::array({{{"source", "entry"}, {"destination", "service"},
                               {"age_ms", 0u}, {"quality", quality_json(quality)}}})}};
    routing.accept_snapshot(snapshot, now, "entry");
    std::exception_ptr failure;
    try
    {
        require(!best_candidate(routing, "service"), "Route appeared before any measurement");
        require(co_await routing.refresh_probes(), "Stable targets requested another refresh");
        co_await wait(200ms);
        auto path = best_candidate(routing, "service");
        require(path && path->nodes == std::vector<std::string>({"entry", "service"}),
                "Agent did not combine its real ICMP access edge with the cluster graph");

        auto updated = snapshot;
        updated["request_id"] = 2u;
        updated["snapshot_version"] = 2u;
        updated["nodes"][1].update(test_node_address("127.0.0.2").to_params());
        routing.begin_request(2, AgentRouting::Clock::now());
        require(routing.accept_snapshot(updated, AgentRouting::Clock::now(), "entry").has_value(), "Address update was rejected");
        require(co_await routing.refresh_probes(), "Service discovery did not apply new targets");
        co_await wait(200ms);
        path = best_candidate(routing, "service");
        require(path && path->nodes == std::vector<std::string>({"service"}),
                "Agent did not recalculate after probing a new service destination");
    }
    catch (...)
    {
        failure = std::current_exception();
    }
    co_await routing.close();
    if (failure)
    {
        std::rethrow_exception(failure);
    }
    require(!best_candidate(routing, "service"), "Closed Agent retained a usable local route");

    AgentRouting candidates(io, 2, "default");
    now = AgentRouting::Clock::now();
    candidates.begin_request(1, now);
    auto measured_snapshot = snapshot;
    measured_snapshot["nodes"][1].update(test_node_address("127.0.0.2").to_params());
    candidates.accept_snapshot(measured_snapshot, now, "entry");
    failure = nullptr;
    try
    {
        require(co_await candidates.refresh_probes(), "Topology targets did not apply");
        co_await wait(200ms);
        const auto path = best_candidate(candidates, "service");
        require(path && path->nodes == std::vector<std::string>({"service"}),
                "Agent did not probe candidates discovered in topology");
    }
    catch (...)
    {
        failure = std::current_exception();
    }
    co_await candidates.close();
    if (failure)
    {
        std::rethrow_exception(failure);
    }

    auto changed = std::make_shared<AgentRouting>(io, 2, "default");
    changed->set_required_targets({{"entry", "localhost"}});
    asio::post(io, [changed] { changed->set_required_targets({{"service", "127.0.0.1"}}); });
    failure = nullptr;
    try
    {
        require(!co_await changed->refresh_probes(), "DNS refresh did not detect a concurrent target change");
        require(co_await changed->refresh_probes(), "New discovery targets were not applied immediately");
        co_await wait(200ms);
        const auto path = best_candidate(*changed, "service");
        require(path && path->nodes == std::vector<std::string>({"service"}), "DNS committed an obsolete target set");
    }
    catch (...)
    {
        failure = std::current_exception();
    }
    co_await changed->close();
    if (failure)
    {
        std::rethrow_exception(failure);
    }

    // close must wait for an in-progress DNS refresh, and concurrent closes share one drain.
    auto closing = std::make_shared<ProbeSet>(io);
    closing->set_targets({{"entry", "localhost"}});
    bool refresh_finished = false;
    asio::co_spawn(io, [closing, &refresh_finished]() -> asio::awaitable<void> {
        co_await closing->refresh();
        refresh_finished = true;
    }, asio::detached);
    co_await asio::post(io, asio::use_awaitable);
    using namespace asio::experimental::awaitable_operators;
    co_await (closing->close() && closing->close());
    require(refresh_finished && closing->metrics().empty(), "Close returned before DNS refresh drained");

    ICMP immediate(io, 100ms, 80ms);
    immediate.run({loopback, other});
    co_await immediate.close();
    require(!immediate.active(), "Stopping during the first shared tick left a probe active");

    ICMP cancelled(io, 100ms, 80ms);
    cancelled.run({loopback});
    co_await asio::post(io, asio::use_awaitable);
    const auto before = cancelled.metric(loopback)->assessment.total_completed;
    co_await cancelled.close();
    require(!cancelled.active() && cancelled.metric(loopback)->assessment.total_completed == before,
            "Shutdown counted an unfinished probe as loss");
}
}

int main()
{
    try
    {
        // Only lack of raw socket permission skips this test; network failures must fail it.
        asio::io_context check_io(1);
        asio::ip::icmp::socket check(check_io);
        asio::error_code error;
        check.open(asio::ip::icmp::v4(), error);
        if (!error)
        {
            check.bind({asio::ip::address_v4::any(), 0}, error);
        }
        if (error == asio::error::access_denied || error == asio::error::no_permission)
        {
            std::cout << "[SKIP] probe_integration requires Windows administrator or Linux CAP_NET_RAW\n";
            return 77;
        }
        if (error)
        {
            throw asio::system_error(error);
        }
        check.close();
        asio::io_context io(1);
        auto result = asio::co_spawn(io, verify(io), asio::use_future);
        io.run();
        result.get();
        std::cout << "[PASS] Real ICMP, retained EMA history, Agent route updates and shutdown\n";
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return 1;
    }
}
