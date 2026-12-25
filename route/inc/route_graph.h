#ifndef RELAYWEAVE_ROUTE_GRAPH_H
#define RELAYWEAVE_ROUTE_GRAPH_H

#include <cstddef>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

class RouteGraph
{
  public:
    struct Entry
    {
        std::string node;
        double access_cost = 0.0;
    };

    struct Path
    {
        std::vector<std::string> nodes;
        double cost = 0.0;
    };

    /** @brief Search the caller's graph directly. For each expanded source, outgoing calls
     * visit(target, cost) for each usable edge with a finite nonnegative cost. */
    template <class Outgoing>
    static std::optional<Path> shortest_path(std::span<const Entry> entries, std::string_view destination,
                                             std::size_t max_nodes, Outgoing outgoing)
    {
        const auto better = [](const Path &a, const Path &b) {
            return a.cost == b.cost ? a.nodes < b.nodes : a.cost < b.cost;
        };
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
                outgoing(node, [&](const std::string &target, double weight) {
                    const auto cost = path.cost + weight + relay_penalty;
                    if (best && cost > best->cost)
                        return;
                    auto [position, inserted] = next.try_emplace(target);
                    auto &previous = position->second;
                    if (!inserted && cost > previous.cost)
                        return;
                    Path candidate{path.nodes, cost};
                    candidate.nodes.push_back(target);
                    if (inserted || better(candidate, previous))
                        previous = std::move(candidate);
                });
            }
            current = std::move(next);
        }
        return best;
    }

  private:
    static constexpr double relay_penalty = 2.0;
};

#endif // RELAYWEAVE_ROUTE_GRAPH_H
