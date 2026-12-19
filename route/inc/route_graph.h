#ifndef RELAYWEAVE_ROUTE_GRAPH_H
#define RELAYWEAVE_ROUTE_GRAPH_H

#include <cstddef>
#include <map>
#include <optional>
#include <span>
#include <string>
#include <string_view>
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

    /** @brief Add a validated directed edge with finite, nonnegative weight. */
    void add_link(const std::string &from, const std::string &to, double cost);

    /** @brief Search from unique measured entries, charging each departing Node as a relay. */
    [[nodiscard]] std::optional<Path> shortest_path(std::span<const Entry> entries, std::string_view destination,
                                                    std::size_t max_nodes) const;

  private:
    struct Arc
    {
        std::string to;
        double cost = 0.0;
    };

    static constexpr double relay_penalty = 2.0;

    std::map<std::string, std::vector<Arc>> adjacency_;
};

#endif // RELAYWEAVE_ROUTE_GRAPH_H
