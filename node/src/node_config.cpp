#include "node_config.h"
#include "config_check.h"
#include <limits>

namespace
{
TrafficLimitConfig parse_traffic_limit_config(const njson &parent, std::string_view location)
{
    using namespace config;
    TrafficLimitConfig result;
    result.rx_bytes_per_second =
        static_cast<std::size_t>(optional_unsigned(parent, "rx_bytes_per_second", result.rx_bytes_per_second, 0,
                                                   std::numeric_limits<std::uint64_t>::max(), location));
    result.rx_burst_bytes = static_cast<std::size_t>(optional_unsigned(
        parent, "rx_max_burst_bytes", result.rx_burst_bytes, 0, std::numeric_limits<std::uint64_t>::max(), location));
    result.tx_bytes_per_second =
        static_cast<std::size_t>(optional_unsigned(parent, "tx_bytes_per_second", result.tx_bytes_per_second, 0,
                                                   std::numeric_limits<std::uint64_t>::max(), location));
    result.tx_burst_bytes = static_cast<std::size_t>(optional_unsigned(
        parent, "tx_max_burst_bytes", result.tx_burst_bytes, 0, std::numeric_limits<std::uint64_t>::max(), location));
    return result;
}

std::size_t required_capacity(const njson &parent, std::string_view name, std::string_view location)
{
    if (!parent.contains(name))
    {
        throw std::invalid_argument(std::string(location) + "." + std::string(name) + " is required");
    }
    return static_cast<std::size_t>(config::optional_unsigned(parent, name, 0, 1, config::max_queue_size, location));
}

void parse_stream_limits(const njson &stream, StreamNodeConfig &result)
{
    using namespace config;
    constexpr auto name = "tcp";
    reject_unknown_fields(stream,
                          {"address", "port", "max_setup_connections", "max_relays", "setup_timeout_ms",
                           "rx_bytes_per_second", "rx_max_burst_bytes", "tx_bytes_per_second", "tx_max_burst_bytes"},
                          name);

    result.max_relays = required_capacity(stream, "max_relays", name);
    result.max_setup_connections = static_cast<std::size_t>(optional_unsigned(
        stream, "max_setup_connections", result.max_setup_connections, 1, max_connection_count, name));
    result.setup_timeout = optional_duration(stream, "setup_timeout_ms", result.setup_timeout, name);
    result.traffic = parse_traffic_limit_config(stream, name);
}

void parse_listeners(const njson &root, NodeConfig &node, bool cluster_only)
{
    using namespace config;
    auto &result = node.cluster;
    const auto &cluster = required_object(root, "cluster", "root");
    reject_unknown_fields(
        cluster, {"role", "node_id", "address", "control_port", "tcp_port", "udp_port"},
        "cluster");
    const auto role = required_string(cluster, "role", "cluster");
    if (role != "master" && role != "slave")
    {
        throw std::invalid_argument("cluster.role must be master or slave");
    }
    result.role = role == "master" ? ClusterConfig::Role::Master : ClusterConfig::Role::Slave;
    result.node_id = required_string(cluster, "node_id", "cluster");
    if (result.node_id.size() > cluster_max_node_id_length)
    {
        throw std::invalid_argument("cluster.node_id must not exceed 256 bytes");
    }
    if (result.node_id == cluster_broadcast_target)
    {
        throw std::invalid_argument("cluster.node_id must not be all");
    }
    result.address = required_string(cluster, "address", "cluster");
    result.control_port = required_port(cluster, "control_port", "cluster");
    result.tcp_port = required_port(cluster, "tcp_port", "cluster");
    result.udp_port = required_port(cluster, "udp_port", "cluster");
    result.network_ports = NodeAddress::from_params(root, "root");
    if (njson::to_cbor(result.metadata()).size() > max_node_metadata)
        throw std::invalid_argument("node_id and network_ports exceed the 2 KiB identification budget");

    const auto read_endpoint = [&](auto &endpoint, std::string_view name) {
        const auto &section = required_object(root, name, "root");
        endpoint.port = required_port(section, "port", name);
        endpoint.address = cluster_only ? optional_string(section, "address", "0.0.0.0")
                                        : required_string(section, "address", name);
    };
    read_endpoint(node.control, "control");
    read_endpoint(node.tcp, "tcp");
    read_endpoint(node.datagram, "udp");

    ListenerSet tcp;
    tcp.add(node.control.address, node.control.port, "control.address", true);
    tcp.add(node.tcp.address, node.tcp.port, "tcp.address", true);
    tcp.add(node.tcp.address, result.tcp_port, "cluster.tcp_port", true);
    if (result.role == ClusterConfig::Role::Master)
    {
        tcp.add(result.address, result.control_port, "cluster.address", true);
    }
    ListenerSet udp;
    udp.add(node.datagram.address, node.datagram.port, "udp.address");
    udp.add(node.datagram.address, result.udp_port, "cluster.udp_port");
}
} // namespace

ClusterConfig parse_cluster_config(const njson &root)
{
    NodeConfig node;
    parse_listeners(root, node, true);
    return std::move(node.cluster);
}

NodeConfig load_node_config(const std::filesystem::path &path)
{
    using namespace config;
    const auto root = load_json(path);

    reject_unknown_fields(root, {"log", "bandwidth_mbps", "control", "cluster", "tcp",
                                 "udp", "certificate", "channel", "network_ports"}, "root");
    const auto &control = required_object(root, "control", "root");
    reject_unknown_fields(
        control,
        {"address", "port", "max_connections", "max_services", "max_services_per_session", "dashboard_admin_id"},
        "control");
    const auto &udp = required_object(root, "udp", "root");
    reject_unknown_fields(udp,
                          {"address", "port", "max_relays", "setup_timeout_ms", "rx_bytes_per_second",
                           "rx_max_burst_bytes", "tx_bytes_per_second", "tx_max_burst_bytes"},
                          "udp");
    const auto &certificate = required_object(root, "certificate", "root");
    reject_unknown_fields(certificate, {"ca_file", "revoked_file", "server_ca_file", "certificate_chain", "private_key"},
                          "certificate");

    NodeConfig result;
    result.bandwidth_mbps = require_unsigned(root, "bandwidth_mbps", true);
    parse_listeners(root, result, false);

    if (control.contains("dashboard_admin_id"))
    {
        result.control.dashboard_admin_id = required_string(control, "dashboard_admin_id", "control");
        if (result.cluster.role != ClusterConfig::Role::Master || !valid_device_id(result.control.dashboard_admin_id))
            throw std::invalid_argument("dashboard_admin_id requires a valid device ID on the Master");
    }
    result.control.max_connections = static_cast<std::size_t>(optional_unsigned(
        control, "max_connections", result.control.max_connections, 1, max_connection_count, "control"));
    result.control.max_services = static_cast<std::size_t>(optional_unsigned(
        control, "max_services", result.control.max_services, 1, NodeConfig::maximum_services, "control"));
    result.control.max_services_per_session = static_cast<std::size_t>(
        optional_unsigned(control, "max_services_per_session", result.control.max_services_per_session, 1,
                          NodeConfig::maximum_services, "control"));
    if (result.control.max_services_per_session > result.control.max_services)
    {
        throw std::invalid_argument("control.max_services_per_session must not exceed control.max_services");
    }

    parse_stream_limits(root.at("tcp"), result.tcp);
    result.datagram.max_relays = required_capacity(udp, "max_relays", "udp");
    result.datagram.setup_timeout = optional_duration(udp, "setup_timeout_ms", result.datagram.setup_timeout, "udp");
    result.datagram.traffic = parse_traffic_limit_config(udp, "udp");
    const auto check_burst = [](std::string direction, std::size_t rate, std::size_t burst) {
        if (rate && !burst)
        {
            throw std::invalid_argument("udp." + direction + "_max_burst_bytes must be explicitly configured and positive "
                                        "when udp." + direction + "_bytes_per_second is nonzero. "
                                        "A zero burst drops every nonempty datagram");
        }
    };
    const auto &traffic = result.datagram.traffic;
    check_burst("rx", traffic.rx_bytes_per_second, traffic.rx_burst_bytes);
    check_burst("tx", traffic.tx_bytes_per_second, traffic.tx_burst_bytes);

    const auto base = configuration_directory(path);
    result.revoked_file = required_file(certificate, "revoked_file", base, "certificate");
    result.ca_file = required_file(certificate, "ca_file", base, "certificate");
    result.server_ca_file = required_file(certificate, "server_ca_file", base, "certificate");
    result.certificate_chain = required_file(certificate, "certificate_chain", base, "certificate");
    result.private_key = required_file(certificate, "private_key", base, "certificate");
    result.channel = parse_channel_config(root);
    initialize_logger_config(root);
    return result;
}
