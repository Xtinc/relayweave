#ifndef RELAYWEAVE_NODE_CONFIG_H
#define RELAYWEAVE_NODE_CONFIG_H

#include "message.h"
#include "tls_channel.h"
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <string>
#include <string_view>

inline constexpr std::string_view cluster_broadcast_target = "all";
inline constexpr std::size_t cluster_max_node_id_length = 256;

/** @brief Configure the Node role, identity, master control endpoint, and local NodeLink ports. */
struct ClusterConfig
{
    enum class Role
    {
        Master,
        Slave
    };

    Role role = Role::Master;
    std::string node_id;
    std::string address;
    std::uint16_t control_port = 0;
    std::uint16_t tcp_port = 0;
    std::uint16_t udp_port = 0;
    NodeAddress network_ports;

    njson metadata() const
    {
        auto params = network_ports.to_params();
        params["node_id"] = node_id;
        return params;
    }
};

/** @brief Set service byte rates and burst sizes; a zero rate disables that direction's limit. */
struct TrafficLimitConfig
{
    std::size_t rx_bytes_per_second = 0;
    std::size_t rx_burst_bytes = 0;
    std::size_t tx_bytes_per_second = 0;
    std::size_t tx_burst_bytes = 0;
};

/** @brief Configure Agent control admission, service registration limits, and the advertised address. */
struct ControlNodeConfig
{
    std::string address;
    std::uint16_t port = 0;
    std::size_t max_connections = config::max_connection_count;
    std::size_t max_services = 256;
    std::size_t max_services_per_session = 16;
    std::string dashboard_admin_id;
};

/** @brief Configure the shared TCP data listener for TCP/TLS services, setup deadlines, capacity, and limits. */
struct StreamNodeConfig
{
    std::string address;
    std::uint16_t port = 0;
    std::size_t max_setup_connections = config::max_connection_count;
    std::size_t max_relays = 1024;
    std::chrono::steady_clock::duration setup_timeout = std::chrono::seconds(10);
    TrafficLimitConfig traffic;
};

/** @brief Configure the shared Agent UDP listener, relay capacity, setup deadline, and traffic limits. */
struct DatagramNodeConfig
{
    std::string address;
    std::uint16_t port = 0;
    std::size_t max_relays = 1024;
    std::chrono::steady_clock::duration setup_timeout = std::chrono::seconds(10);
    TrafficLimitConfig traffic;
};

/** @brief Aggregate Node listeners, cluster membership, bandwidth, and TLS credentials. */
struct NodeConfig
{
    static constexpr std::size_t maximum_services = max_registration_services;
    std::uint64_t bandwidth_mbps = 0;

    ControlNodeConfig control;
    ClusterConfig cluster;
    StreamNodeConfig tcp;
    DatagramNodeConfig datagram;
    std::filesystem::path ca_file;
    std::filesystem::path revoked_file;
    std::filesystem::path server_ca_file;
    std::filesystem::path certificate_chain;
    std::filesystem::path private_key;
    TLSChannelConfig channel;
};

/**
 * @brief Parse and validate the cluster section of a Node configuration.
 * @param root Root JSON object containing cluster and public listener sections for conflict validation.
 * @return Validated cluster role, identity, master endpoint, and local NodeLink ports.
 * @throws std::invalid_argument If fields, role, reserved identity, or local listener ports are invalid.
 */
ClusterConfig parse_cluster_config(const njson &root);
/**
 * @brief Load and validate Node configuration, resolving credential paths relative to the file.
 * @param path Node JSON configuration file; relative credential paths are resolved against its directory.
 * @return Validated configuration with resolved credential paths and initialized logging settings.
 * @throws std::exception If JSON loading, field validation, or credential path validation fails.
 */
NodeConfig load_node_config(const std::filesystem::path &path);

#endif
