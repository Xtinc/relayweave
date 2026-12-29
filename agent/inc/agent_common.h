#ifndef RELAYWEAVE_AGENT_COMMON_H
#define RELAYWEAVE_AGENT_COMMON_H

#include "tls_channel.h"
#include "message.h"
#include <functional>
#include <type_traits>

/**
 * @brief Allocate a nonzero request ID for control-plane registration or discovery.
 * @param next Next ID owned by the control executor.
 * @return Current ID, skipping zero at wraparound.
 */
inline std::uint64_t allocate_request_id(std::uint64_t &next)
{
    const auto id = next++;
    if (next == 0)
    {
        next = 1;
    }
    return id;
}

/** @brief Identify a service by name and Agent-facing transport. */
struct ServiceKey
{
    std::string service;
    RelayProtocol protocol;
    bool operator==(const ServiceKey &) const = default;
};

/** @brief Hash both service identity fields for Agent lookup containers. */
template <> struct std::hash<ServiceKey>
{
    std::size_t operator()(const ServiceKey &key) const
    {
        using ProtocolType = std::underlying_type_t<RelayProtocol>;
        auto result = std::hash<std::string>{}(key.service);
        const auto protocol = std::hash<ProtocolType>{}(static_cast<ProtocolType>(key.protocol));
        result ^= protocol + 0x9e3779b9U + (result << 6) + (result >> 2);
        return result;
    }
};

/** @brief Copy a primary control channel and the logical business Node across execution domains. */
struct ServerRoute
{
    std::weak_ptr<TLSChannel> channel;
    std::string node;
    std::uint64_t generation = 0;
};

/** @brief Carry one selected path, epoch, and primary reply route into a consumer session. */
struct RelaySelection
{
    ServerRoute server;
    std::vector<std::string> path;
    std::uint64_t epoch = 0;
};

#endif
