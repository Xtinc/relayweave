#ifndef RELAYWEAVE_PROBE_SET_H
#define RELAYWEAVE_PROBE_SET_H

#include "icmp.h"
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <vector>

// Owns address resolution and probe reconstruction for a single control io_context.
// An empty ID is allowed for the configured Agent ingress before server.identify completes.
// Call all methods on that executor and retain the owner until the executor drains.
class ProbeSet
{
  public:
    using Targets = std::map<std::string, std::string>;
    struct Metric
    {
        std::string node_id;
        std::size_t transmitted;
        LinkQuality::Assessment assessment;
        std::uint16_t mtu = 0;
    };

    explicit ProbeSet(asio::io_context &io);
    // Return true only when the node-to-host mapping changed.
    bool set_targets(Targets targets);
    // False means targets changed during an await; refresh again immediately.
    asio::awaitable<bool> refresh();
    std::vector<Metric> metrics() const;
    /** @brief Assess one resolved target on the probe executor. Returns empty for an unknown target. */
    std::optional<ICMP::Metrics> metric(const std::string &node) const;
    /** @brief Cancel DNS and periodic ICMP sampling. Outstanding handlers finish on control_io. */
    void stop();

  private:
    asio::io_context &io_;
    asio::ip::tcp::resolver resolver_;
    Targets targets_;
    std::map<asio::ip::address_v4, std::vector<std::string>> resolved_;
    std::map<std::string, asio::ip::address_v4> addresses_;
    std::optional<ICMP> icmp_;
    ICMP::History history_;
    std::uint64_t revision_ = 0;
    std::uint64_t applied_revision_ = 0;
    bool retry_resolution_ = false;
    bool refreshing_ = false;
    bool stopped_ = false;
};

#endif
