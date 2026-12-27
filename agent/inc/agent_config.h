#ifndef RELAYWEAVE_AGENT_CONFIG_H
#define RELAYWEAVE_AGENT_CONFIG_H

#include "tls_channel.h"
#include <chrono>
#include <filesystem>
#include <optional>
#include <string>
#include <unordered_set>
#include <vector>

struct AgentServiceConfig
{
    std::string name;
    std::string target_host;
    std::uint16_t target_port = 0;
    RelayProtocol protocol = RelayProtocol::Tcp;
    std::optional<std::unordered_set<std::string>> allowed_peer_ids;

    bool allows(const PeerIdentity &peer) const
    {
        if (!peer.can_consume(protocol))
            return false;
        // An omitted list admits full Agents only. An explicit empty list admits nobody.
        return allowed_peer_ids ? allowed_peer_ids->contains(peer.id) : peer.role == PeerRole::Agent;
    }
};

struct AgentForwardConfig
{
    std::string service;
    std::string listen_address;
    std::uint16_t listen_port = 0;
    RelayProtocol protocol = RelayProtocol::Tcp;
    std::vector<std::string> path;
    std::string peer_id;
};

struct AgentConfig
{
    std::string host;
    std::string network_label = "default";
    std::uint16_t port = 0;
    std::filesystem::path ca_file;
    std::filesystem::path revoked_file;
    bool implicit_cache = false;
    std::filesystem::path business_ca_file;
    std::filesystem::path certificate_chain;
    std::filesystem::path private_key;
    std::optional<std::string> server_name;
    std::chrono::steady_clock::duration connect_timeout = std::chrono::seconds(5);
    std::chrono::steady_clock::duration reconnect_initial_delay = std::chrono::milliseconds(500);
    std::chrono::steady_clock::duration reconnect_max_delay = std::chrono::seconds(10);
    std::chrono::steady_clock::duration relay_open_timeout = std::chrono::seconds(10);
    std::chrono::steady_clock::duration udp_idle_timeout = std::chrono::seconds(60);
    std::vector<AgentServiceConfig> services;
    std::vector<AgentForwardConfig> forwards;
    TLSChannelConfig channel;
    std::size_t routing_max_nodes = 4;
};

AgentConfig load_agent_config(const std::filesystem::path &path);

#endif
