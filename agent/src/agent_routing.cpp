#include "agent_routing.h"
#include "link_quality.h"
#include "message.h"
#include <algorithm>
#include <sstream>

static std::chrono::milliseconds age(const nlohmann::json &value)
{
    using Milliseconds = std::chrono::milliseconds;
    if (value.is_null())
        return Milliseconds::max();
    if (!value.is_number_unsigned())
        throw std::invalid_argument("Topology age must be an unsigned integer");
    return Milliseconds(std::min(value.get<std::uint64_t>(), std::uint64_t(Milliseconds::max().count())));
}

AgentRouting::AgentRouting(asio::io_context &io, std::size_t max_nodes, std::string network_label)
    : max_nodes_(max_nodes), network_label_(std::move(network_label)), probes_(io)
{
    if (max_nodes == 0 || max_nodes > MAX_PATH_NODES)
    {
        throw std::invalid_argument("routing.max_nodes must be between 1 and 8");
    }
}

bool AgentRouting::set_required_targets(ProbeSet::Targets targets)
{
    if (targets == required_targets_)
        return false;

    required_targets_ = std::move(targets);
    if (!update_targets())
        return false;

    path_cache_.clear();
    return true;
}

bool AgentRouting::update_targets()
{
    auto targets = required_targets_;
    for (const auto &[id, node] : snapshot_.nodes)
    {
        targets.insert_or_assign(id, node.address);
    }
    return probes_.set_targets(std::move(targets));
}

void AgentRouting::begin_request(std::uint64_t request_id, Clock::time_point now)
{
    pending_ = Pending{request_id, now};
}

bool AgentRouting::request_pending(Clock::time_point now) const noexcept
{
    return pending_.request_id != 0 && now >= pending_.started && now - pending_.started < REQUEST_TIMEOUT;
}

std::optional<AgentRouting::SnapshotActions> AgentRouting::accept_snapshot(const nlohmann::json &snapshot,
                                                                          Clock::time_point now,
                                                                          std::string_view primary)
{
    // Validate identity before the exception boundary: unrelated data must not
    // terminate the active request, including a malformed request_id.
    const auto request = config::require_unsigned(snapshot, "request_id", true);
    if (request != pending_.request_id || !request_pending(now))
    {
        return std::nullopt;
    }
    try
    {
        using namespace config;
        const auto epoch = require_unsigned(snapshot, "epoch", true);
        const auto version = require_unsigned(snapshot, "snapshot_version", true);
        const auto created_age = age(snapshot.at("created_age_ms"));
        const auto &nodes = snapshot.at("nodes");
        const auto &links = snapshot.at("links");
        if (created_age >= SNAPSHOT_EXPIRY || !nodes.is_array() || !links.is_array())
        {
            throw std::invalid_argument("Invalid topology snapshot age or arrays");
        }

        const auto created = pending_.started - created_age;
        const bool same_epoch = epoch == snapshot_.epoch;
        if (now - created >= SNAPSHOT_EXPIRY || (same_epoch && version < snapshot_.version))
            return std::nullopt;

        if (nodes.size() + links.size() > MAX_SNAPSHOT_ENTRIES || nodes.size() > MAX_SNAPSHOT_NODES)
        {
            throw std::invalid_argument("Topology exceeds Agent entry limit");
        }

        const auto previous_size = snapshot_.nodes.size();
        bool removed = false;
        bool address_changed = false;
        if (same_epoch && version == snapshot_.version)
        {
            // A repeated immutable snapshot may age, but must never renew its measurements.
            snapshot_.created = std::min(snapshot_.created, created);
        }
        else
        {
            Snapshot next;
            next.epoch = epoch;
            next.version = version;
            next.created = created;
            next.parse(nodes, links, network_label_);
            for (const auto &[id, node] : snapshot_.nodes)
            {
                const auto found = next.nodes.find(id);
                if (found == next.nodes.end())
                    removed = true;
                else if (found->second.address != node.address)
                    address_changed = true;
            }
            snapshot_ = std::move(next);
        }

        // Late discovery can add an obsolete target even between two identical snapshots.
        const bool pruned = std::erase_if(required_targets_, [&](const auto &entry) {
            return entry.first != primary && !snapshot_.nodes.contains(entry.first);
        }) != 0;
        const bool lost_node = removed || pruned;
        const bool merge_targets = lost_node || address_changed || previous_size != snapshot_.nodes.size();
        if (!same_epoch || lost_node || address_changed)
            path_cache_.clear();
        const bool refresh_probes = merge_targets && update_targets();
        pending_ = Pending{};
        return SnapshotActions{.refresh_probes = refresh_probes, .revalidate_sessions = !same_epoch || lost_node};
    }
    catch (...)
    {
        pending_ = Pending{}; // A malformed snapshot terminates the whole request.
        throw;
    }
}

void AgentRouting::Snapshot::parse(const nlohmann::json &raw_nodes, const nlohmann::json &links, std::string_view label)
{
    using namespace config;
    for (const auto &node : raw_nodes)
    {
        auto id = required_string(node, "node_id", "topology.snapshot");
        Node parsed{NodeAddress::from_params(node, "topology.snapshot").address_for(label),
                    age(node.at("report_age_ms"))};
        const auto value = node.find("available");
        if (value != node.end() && !value->is_null())
        {
            if (!value->is_number())
                throw std::invalid_argument("Node available must be a number");
            const auto available = value->get<double>();
            if (!(available >= 0.0 && available <= 1.0))
            {
                throw std::invalid_argument("Node available must be a finite number between 0 and 1");
            }
            // Missing bandwidth and full headroom both carry zero penalty.
            parsed.bandwidth_penalty = 10.0 * (1.0 / std::max(available, 0.05) - 1.0);
        }
        if (!nodes.emplace(std::move(id), std::move(parsed)).second)
        {
            throw std::invalid_argument("Topology contains duplicate nodes");
        }
    }

    for (const auto &entry : links)
    {
        const auto source = required_string(entry, "source", "topology.snapshot");
        auto target = required_string(entry, "destination", "topology.snapshot");
        const auto from = nodes.find(source);
        if (source == target || from == nodes.end() || !nodes.contains(target))
            throw std::invalid_argument("Topology contains an invalid directed link");

        Link link{parse_quality(entry.at("quality")), age(entry.at("age_ms"))};
        if (!from->second.outgoing.emplace(std::move(target), link).second)
            throw std::invalid_argument("Topology contains duplicate directed links");
    }
}

std::unordered_set<std::string> AgentRouting::members() const
{
    std::unordered_set<std::string> nodes;
    nodes.reserve(snapshot_.nodes.size());
    for (const auto &[id, node] : snapshot_.nodes)
    {
        nodes.insert(id);
    }
    return nodes;
}

void AgentRouting::invalidate_snapshot()
{
    path_cache_.clear();
    snapshot_ = Snapshot{};
    required_targets_.clear();
    pending_ = Pending{};
    update_targets();
}

asio::awaitable<bool> AgentRouting::refresh_probes()
{
    return probes_.refresh();
}

void AgentRouting::stop()
{
    probes_.stop();
}

asio::awaitable<void> AgentRouting::close()
{
    return probes_.close();
}

std::chrono::milliseconds AgentRouting::Link::current_age(std::chrono::milliseconds elapsed) const noexcept
{
    return age + std::min(elapsed, std::chrono::milliseconds::max() - age);
}

std::optional<RouteGraph::Path> AgentRouting::best_path(const std::string &destination, Clock::time_point now) const
{
    const auto elapsed = snapshot_.elapsed(now);
    std::vector<RouteGraph::Entry> entries;
    for (const auto &metric : probes_.metrics())
    {
        if (metric.node_id.empty())
            continue;
        const auto &sample = metric.assessment;
        if (const auto cost = routing_cost(sample.quality, sample.last_success_age))
            entries.push_back({metric.node_id, *cost});
    }
    if (entries.empty())
        return std::nullopt;

    // Charge each departing Node on its outgoing edges. The destination is common to all candidates.
    const auto outgoing = [&](const std::string &source, auto visit) {
        const auto it = snapshot_.nodes.find(source);
        if (it == snapshot_.nodes.end() || !it->second.fresh(elapsed))
            return;
        const auto &node = it->second;
        for (const auto &[target, link] : node.outgoing)
        {
            if (const auto cost = routing_cost(link.quality, link.current_age(elapsed)))
                visit(target, *cost + node.bandwidth_penalty);
        }
    };
    auto route = RouteGraph::shortest_path(entries, destination, max_nodes_, outgoing);
    if (route)
    {
        const auto terminal = snapshot_.nodes.find(destination);
        if (terminal != snapshot_.nodes.end() && terminal->second.fresh(elapsed))
            route->cost += terminal->second.bandwidth_penalty;
    }
    return route;
}

bool AgentRouting::path_available(const std::vector<std::string> &path, const std::string &destination,
                                  Clock::time_point now, bool configured) const
{
    const auto elapsed = snapshot_.elapsed(now);
    if (elapsed >= SNAPSHOT_EXPIRY || (configured && (path.size() > max_nodes_ || path.back() != destination)))
        return false;

    // Automatic graph edges require a fresh source report. Configured paths also require the destination.
    const auto reports = configured ? path.size() : path.size() - 1;
    for (std::size_t i = 0; i < reports; ++i)
    {
        const auto found = snapshot_.nodes.find(path[i]);
        if (found == snapshot_.nodes.end() || !found->second.fresh(elapsed))
            return false;
        if (i + 1 < path.size())
        {
            const auto &edges = found->second.outgoing;
            const auto edge = edges.find(path[i + 1]);
            if (edge == edges.end() || !edge->second.quality.routable(edge->second.current_age(elapsed)))
                return false;
        }
    }
    const auto ingress = probes_.metric(path.front());
    return ingress && ingress->assessment.quality.routable(ingress->assessment.last_success_age);
}

std::vector<std::string> AgentRouting::select_path(const ServiceKey &service, const std::string &destination,
                                                   const std::vector<std::string> &configured_path)
{
    const auto now = AgentRouting::Clock::now();
    if (!configured_path.empty() && path_available(configured_path, destination, now, true))
    {
        PROXY_DEBUG_PRINT("Route forced=true service=%s/%s -> %s", service.service.c_str(),
                          relay_protocol_name(service.protocol).data(), destination.c_str());
        return configured_path;
    }
    if (const auto cached = path_cache_.get(destination, now);
        cached && (cached->size() <= 1 || path_available(*cached, destination, now, false)))
    {
        return *cached;
    }

    auto route = best_path(destination, now);
    if (proxy_is_debug_enabled())
    {
        std::ostringstream path;
        if (route)
        {
            path << "cost=" << route->cost << " agent";
            for (const auto &node : route->nodes)
                path << " -> " << node;
        }
        else
            path << "cost=unavailable";
        PROXY_DEBUG_PRINT("Route service=%s/%s destination=%s %s", service.service.c_str(),
                          relay_protocol_name(service.protocol).data(), destination.c_str(), path.str().c_str());
    }

    auto best = route ? std::move(route->nodes) : std::vector<std::string>{};
    path_cache_.put(destination, best, now);
    return best;
}
