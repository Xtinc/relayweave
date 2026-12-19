#include "route_graph.h"

#include <utility>

namespace
{
bool better(const RouteGraph::Path &candidate, const RouteGraph::Path &current) noexcept
{
    if (candidate.cost != current.cost)
    {
        return candidate.cost < current.cost;
    }
    return candidate.nodes < current.nodes;
}
} // namespace

void RouteGraph::add_link(const std::string &from, const std::string &to, double cost)
{
    adjacency_[from].push_back({to, cost});
}

std::optional<RouteGraph::Path> RouteGraph::shortest_path(std::span<const Entry> entries,
                                                          std::string_view destination, std::size_t max_nodes) const
{
    std::map<std::string, Path> current;
    for (const auto &entry : entries)
        current.emplace(entry.node, Path{{entry.node}, entry.access_cost});

    // Keep one best prefix per Node at each depth. A shorter prefix may have more hops left.
    std::optional<Path> best;
    for (std::size_t count = 1; count <= max_nodes && !current.empty(); ++count)
    {
        std::map<std::string, Path> next;
        for (auto &[node, path] : current)
        {
            if (node == destination)
            {
                if (!best || better(path, *best))
                    best = std::move(path);
                continue;
            }
            if (count == max_nodes || (best && path.cost >= best->cost))
                continue;
            const auto outgoing = adjacency_.find(node);
            if (outgoing == adjacency_.end())
                continue;
            for (const auto &edge : outgoing->second)
            {
                const auto cost = path.cost + edge.cost + relay_penalty;
                if (best && cost > best->cost)
                    continue;
                auto [position, inserted] = next.try_emplace(edge.to);
                auto &previous = position->second;
                if (!inserted && cost > previous.cost)
                    continue;
                Path candidate{path.nodes, cost};
                candidate.nodes.push_back(edge.to);
                if (inserted || better(candidate, previous))
                    previous = std::move(candidate);
            }
        }
        current = std::move(next);
    }
    return best;
}
