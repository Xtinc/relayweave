#include "route_graph.h"

#include <algorithm>
#include <cmath>
#include <iostream>
#include <optional>
#include <random>
#include <stdexcept>
#include <utility>
#include <vector>

namespace
{
constexpr std::size_t default_test_node_limit = 4;

struct Link
{
    std::string from;
    std::string to;
    double cost;
};

struct TestGraph
{
    std::span<const Link> links;

    auto shortest_path(std::span<const RouteGraph::Entry> entries, std::string_view destination,
                       std::size_t max_nodes) const
    {
        return RouteGraph::shortest_path(entries, destination, max_nodes, [&](const std::string &source, auto visit) {
            for (const auto &edge : links)
                if (edge.from == source)
                    visit(edge.to, edge.cost);
        });
    }
};

void require(bool condition, const std::string &message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

void require_near(double actual, double expected, const std::string &message)
{
    if (std::abs(actual - expected) > 1.0e-9)
    {
        throw std::runtime_error(message);
    }
}

Link link(std::string from, std::string to, double weight)
{
    return {std::move(from), std::move(to), weight};
}

std::optional<RouteGraph::Path> path_to(const TestGraph &graph, std::string_view source,
                                       std::string_view destination, std::size_t max_nodes)
{
    const RouteGraph::Entry entry{std::string(source), 0.0};
    return graph.shortest_path(std::span(&entry, 1), destination, max_nodes);
}

void test_path_selection()
{
    // Equal cost via B and F must resolve lexicographically, even when F is seen first.
    const std::vector<Link> tied{{"A", "D", 30}, {"A", "F", 8}, {"F", "D", 2},
                                 {"A", "B", 5}, {"B", "D", 5}};
    const auto choice = path_to({tied}, "A", "D", 4);
    require(choice && choice->nodes == std::vector<std::string>{"A", "B", "D"}, "Wrong equal-cost path");
    require_near(choice->cost, 14, "Wrong weighted cost");

    // The cheaper arrival at X uses the entire node budget. Keep the shorter prefix too.
    const std::vector<Link> layered{{"A", "B", 0.1}, {"B", "C", 0.1}, {"C", "X", 0.1},
                                    {"A", "X", 5}, {"X", "D", 1}};
    const auto bounded = path_to({layered}, "A", "D", 4);
    require(bounded && bounded->nodes == std::vector<std::string>{"A", "X", "D"}, "Lost shallower route to X");
    require_near(bounded->cost, 10, "Wrong bounded cost");
}

void test_directed_edges()
{
    const std::vector links{
        link("A", "B", 1.0),
        link("B", "A", 20.0),
    };
    const TestGraph graph{links};
    const auto forward = path_to(graph, "A", "B", 2);
    const auto reverse = path_to(graph, "B", "A", 2);
    require(forward && reverse, "directed edges were not both reachable");
    require_near(forward->cost, 3.0, "A to B used the reverse edge weight");
    require_near(reverse->cost, 22.0, "B to A used the forward edge weight");
}

void test_multiple_entries()
{
    const std::vector links{link("A", "D", 5.0), link("B", "D", 5.0), link("D", "E", 1.0)};
    const TestGraph graph{links};
    const std::vector<RouteGraph::Entry> entries{{"A", 3.0}, {"B", 3.0}, {"D", 50.0}, {"isolated", 7.0}};
    const auto path = graph.shortest_path(entries, "D", 3);
    require(path && path->nodes == std::vector<std::string>({"A", "D"}), "entry tie was not deterministic");
    require_near(path->cost, 10.0, "access or ingress relay penalty was wrong");
    require_near(graph.shortest_path(entries, "E", 3).value().cost, 13.0, "second relay penalty was wrong");
    require_near(graph.shortest_path(entries, "D", 1).value().cost, 50.0, "real-node budget did not limit expansions");
    require(!graph.shortest_path(entries, "E", 1), "one-node budget invented a multi-hop path");
    require_near(TestGraph{}.shortest_path(entries, "isolated", 1).value().cost, 7.0, "direct access needs topology");
}

void test_caller_defined_node_limit()
{
    const std::vector links{
        link("A", "B", 1.0),
        link("B", "C", 1.0),
        link("C", "D", 1.0),
        link("D", "E", 1.0),
    };
    const TestGraph graph{links};
    require(!path_to(graph, "A", "E", 4), "four-node query exceeded its limit");
    const auto result = path_to(graph, "A", "E", 5);
    require(result.has_value(), "five-node query did not reach its destination");
    require(result->nodes == std::vector<std::string>({"A", "B", "C", "D", "E"}),
            "five-node query returned the wrong path");
    require_near(result->cost, 12.0, "five-node query returned the wrong cost");
}

bool better(const RouteGraph::Path &candidate, const RouteGraph::Path &current)
{
    if (candidate.cost != current.cost)
    {
        return candidate.cost < current.cost;
    }
    return candidate.nodes < current.nodes;
}

void enumerate_paths(const std::vector<Link> &links, std::string_view destination,
                     std::size_t max_nodes, RouteGraph::Path path,
                     std::optional<RouteGraph::Path> &best)
{
    if (path.nodes.back() == destination)
    {
        if (!best || better(path, *best))
        {
            best = std::move(path);
        }
        return;
    }
    if (path.nodes.size() == max_nodes)
    {
        return;
    }

    for (const auto &edge : links)
    {
        if (edge.from != path.nodes.back() ||
            std::find(path.nodes.begin(), path.nodes.end(), edge.to) != path.nodes.end())
        {
            continue;
        }
        auto next = path;
        next.cost += edge.cost;
        next.cost += 2.0;
        next.nodes.push_back(edge.to);
        enumerate_paths(links, destination, max_nodes, std::move(next), best);
    }
}

void test_against_exhaustive_search()
{
    const std::vector<std::string> nodes{"A", "B", "C", "D", "E", "F"};
    std::mt19937 random(0x524f5554U);
    for (std::size_t case_index = 0; case_index != 200; ++case_index)
    {
        std::vector<Link> links;
        for (const auto &from : nodes)
        {
            for (const auto &to : nodes)
            {
                if (from != to && random() % 4 == 0)
                {
                    links.push_back(link(from, to, 1.0 + static_cast<double>(random() % 9)));
                }
            }
        }

        const auto source_index = random() % nodes.size();
        auto destination_index = random() % nodes.size();
        if (destination_index == source_index)
        {
            destination_index = (destination_index + 1) % nodes.size();
        }
        const auto max_nodes = 1 + random() % default_test_node_limit;
        std::optional<RouteGraph::Path> expected;
        enumerate_paths(links, nodes[destination_index], max_nodes,
                        RouteGraph::Path{{nodes[source_index]}, 0.0}, expected);

        const TestGraph graph{links};
        const auto actual = path_to(graph, nodes[source_index], nodes[destination_index], max_nodes);
        const auto context = "exhaustive case " + std::to_string(case_index);
        require(actual.has_value() == expected.has_value(), context + ": reachability differs");
        if (actual)
        {
            require(actual->nodes == expected->nodes, context + ": path differs");
            require_near(actual->cost, expected->cost, context + ": cost differs");
        }
        const std::vector<RouteGraph::Entry> entries{{nodes[0], double(random() % 8)},
                                                     {nodes[1], double(random() % 8)},
                                                     {"isolated", double(random() % 8)}};
        for (const auto &destination : nodes)
        {
            std::optional<RouteGraph::Path> batch_expected;
            for (const auto &entry : entries)
            {
                enumerate_paths(links, destination, max_nodes, {{entry.node}, entry.access_cost}, batch_expected);
            }
            const auto found = graph.shortest_path(entries, destination, max_nodes);
            require(found.has_value() == batch_expected.has_value(), context + ": batch reachability differs");
            if (batch_expected)
            {
                require(found->nodes == batch_expected->nodes, context + ": batch path differs");
                require_near(found->cost, batch_expected->cost, context + ": batch cost differs");
            }
        }
    }
}

} // namespace

int main()
{
    try
    {
        test_path_selection();
        test_directed_edges();
        test_multiple_entries();
        test_caller_defined_node_limit();
        test_against_exhaustive_search();
        std::cout << "[PASS] routing tests\n";
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return 1;
    }
}
