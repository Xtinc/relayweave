#ifndef RELAYWEAVE_TEST_ROUTING_FIXTURE_H
#define RELAYWEAVE_TEST_ROUTING_FIXTURE_H

#include "agent_routing.h"
#include "member_access.h"

TEST_MEMBER(AgentRouting, probes_)
TEST_MEMBER(AgentRouting, best_path)
TEST_MEMBER(ProbeSet, resolved_)
TEST_MEMBER(ProbeSet, addresses_)
TEST_MEMBER(ProbeSet, icmp_)
TEST_MEMBER(ICMP, sessions_)

namespace test_routing
{
struct Fixture : AgentRouting
{
    Fixture(asio::io_context &io, std::size_t max_nodes, std::string label = "default")
        : AgentRouting(io, max_nodes, std::move(label)), io(io) {}
    asio::io_context &io;
};

// Inject samples without starting raw sockets or computing an unused route.
inline void set_measurements(AgentRouting &routing, asio::io_context &io, std::span<const RouteGraph::Entry> entries)
{
    auto &probes = test_access::AgentRouting_probes_(routing);
    auto &icmp = test_access::ProbeSet_icmp_(probes);
    auto &resolved = test_access::ProbeSet_resolved_(probes);
    if (!icmp)
    {
        icmp.emplace(io, std::chrono::seconds(1), LinkQuality::scoring_timeout);
    }
    auto &sessions = test_access::ICMP_sessions_(*icmp);
    // Live ICMP coroutines may still borrow sessions. Hide old samples by replacing only the ID mapping.
    resolved.clear();
    auto &addresses = test_access::ProbeSet_addresses_(probes);
    addresses.clear();
    const auto sampled = LinkQuality::Clock::now();
    std::uint32_t address = 0xc0000201; // Synthetic TEST-NET-1 samples, separate from live loopback probes.
    for (const auto &entry : entries)
    {
        const asio::ip::address_v4 destination(address++);
        resolved[destination] = {entry.node};
        addresses.emplace(entry.node, destination);
        auto &session = sessions.try_emplace(destination).first->second;
        // Keep synthetic samples out of the periodic scheduler on a live Agent.
        session.sampling = true;
        session.next_mtu = ICMP::Clock::time_point::max();
        auto &quality = session.state.quality;
        quality = LinkQuality{};
        quality.record(true, entry.access_cost, sampled - LinkQuality::half_life);
        for (int sample = 0; sample < 32; ++sample)
        {
            quality.record(true, entry.access_cost, sampled);
        }
    }
}
} // namespace test_routing
#endif
