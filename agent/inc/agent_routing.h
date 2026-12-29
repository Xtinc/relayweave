#ifndef RELAYWEAVE_AGENT_ROUTING_H
#define RELAYWEAVE_AGENT_ROUTING_H

#include "agent_common.h"
#include "agent_config.h"
#include "lru_cache.h"
#include "probe_set.h"
#include "route_graph.h"
#include <chrono>
#include <nlohmann/json.hpp>
#include <map>
#include <optional>
#include <unordered_set>

class AgentRouting
{
  public:
    using Clock = std::chrono::steady_clock;

    /**
     * @brief Own topology, probe targets, and the destination cache on control_io.
     * @param io Single-threaded control execution domain, valid through destruction.
     * @param config Validated Agent settings borrowed through shutdown for path limits and address selection.
     */
    AgentRouting(asio::io_context &io, const AgentConfig &config);
    AgentRouting(const AgentRouting &) = delete;
    AgentRouting &operator=(const AgentRouting &) = delete;
    AgentRouting(AgentRouting &&) = delete;
    AgentRouting &operator=(AgentRouting &&) = delete;

    // Return true only when the merged probe targets changed.
    bool set_required_targets(ProbeSet::Targets targets);
    void begin_request(std::uint64_t request_id, Clock::time_point now);
    bool request_pending(Clock::time_point now) const noexcept;
    /** @brief Work required after accepting a snapshot on control_io. */
    struct SnapshotActions
    {
        bool refresh_probes = false;
        bool revalidate_sessions = false;
    };
    /**
     * @brief Accept the pending response and reuse the topology for an unchanged epoch and version.
     * @param snapshot Topology response including request identity.
     * @param now Control-domain receipt time.
     * @param primary Keep this connected Node as a probe target even during a membership change.
     * @return Probe and session work on success, or no value for an ignored response.
     */
    std::optional<SnapshotActions> accept_snapshot(const nlohmann::json &snapshot, Clock::time_point now,
                                                   std::string_view primary);
    void invalidate_snapshot();
    /** @brief Copy validated membership for both transport workers without sharing mutable topology state. */
    std::unordered_set<std::string> members() const;
    std::uint64_t epoch() const noexcept
    {
        return snapshot_.epoch;
    }
    /** @brief Refresh probe targets on control_io and report whether they remained current. */
    asio::awaitable<bool> refresh_probes();
    /** @brief Cancel DNS and ICMP on control_io. Keep this object alive until control_io drains. */
    void stop();
    /**
     * @brief Select a configured, cached or minimum-cost path on control_io.
     * @param service Service name and protocol included in diagnostic logs.
     * @param destination Destination Node identity used as the shared cache key.
     * @param path Preferred complete Node path, checked before the automatic destination cache.
     * @pre Nonempty paths have already passed configuration validation (Node IDs, length and no repeats).
     * @return Best Node sequence, or empty when no measured route is available.
     */
    std::vector<std::string> select_path(const ServiceKey &service, const std::string &destination,
                                         const std::vector<std::string> &path);

  private:
    static constexpr auto REQUEST_TIMEOUT = std::chrono::seconds(10);
    static constexpr auto SNAPSHOT_EXPIRY = std::chrono::seconds(15);
    static constexpr std::size_t MAX_SNAPSHOT_ENTRIES = 65536;
    static constexpr std::size_t MAX_SNAPSHOT_NODES = 1024;

    static constexpr std::size_t PATH_CACHE_CAPACITY = 16;
    static constexpr auto PATH_CACHE_TTL = std::chrono::seconds(15);

    struct Pending
    {
        std::uint64_t request_id = 0;
        Clock::time_point started;
    };

    struct Link
    {
        LinkQuality::Summary quality;
        std::chrono::milliseconds age;

        std::chrono::milliseconds current_age(std::chrono::milliseconds elapsed) const noexcept;
    };

    struct Node
    {
        std::string address;
        std::chrono::milliseconds report_age;
        double bandwidth_penalty = 0.0;
        std::map<std::string, Link> outgoing{};

        bool fresh(std::chrono::milliseconds elapsed) const noexcept
        {
            return report_age < SNAPSHOT_EXPIRY - elapsed;
        }
    };

    struct Snapshot
    {
        std::map<std::string, Node> nodes;
        Clock::time_point created;
        std::uint64_t epoch = 0;
        std::uint64_t version = 0;

        void parse(const nlohmann::json &raw_nodes, const nlohmann::json &links, std::string_view label);

        std::chrono::milliseconds elapsed(Clock::time_point now) const noexcept
        {
            if (now < created)
                return SNAPSHOT_EXPIRY;
            return std::chrono::duration_cast<std::chrono::milliseconds>(now - created);
        }
    };

    /** @brief Search all measured entries together for the lowest-cost route to one destination. */
    std::optional<RouteGraph::Path> best_path(const std::string &destination, Clock::time_point now) const;
    /** @brief Check a validated nonempty path against current topology and measurements on control_io. */
    bool path_available(const std::vector<std::string> &path, const std::string &destination,
                        Clock::time_point now, bool configured) const;
    bool update_targets();

    // Destination cache has its own TTL; routine snapshot/probe updates retain valid entries.
    LRUCache<std::string, std::vector<std::string>> path_cache_{PATH_CACHE_CAPACITY, PATH_CACHE_TTL};
    const AgentConfig &config_;
    ProbeSet probes_;
    ProbeSet::Targets required_targets_;
    Snapshot snapshot_;
    Pending pending_;
};

#endif
