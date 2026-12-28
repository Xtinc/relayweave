#include "test_data.h"
#include "node_config.h"
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>

namespace
{
using namespace std::chrono_literals;
void require(bool condition, const std::string &message)
{
    if (!condition)
        throw std::runtime_error(message);
}

void verify_server_config()
{
    const auto modern_file = test_data::directory() / "node_config_modern.json";
    const auto modern = load_node_config(modern_file);
    require(modern.bandwidth_mbps == 100, "Node bandwidth budget was not parsed");
    require(modern.cluster.role == ClusterConfig::Role::Master && modern.cluster.node_id == "master-1" &&
                modern.cluster.control_port == 18447, "Cluster configuration was not parsed");
    require(modern.cluster.network_ports.address_for("default") == "198.51.100.10",
            "Default network address was not parsed");
    const auto metadata = modern.cluster.metadata();
    require(metadata.size() == 2 && metadata.at("node_id") == modern.cluster.node_id &&
                metadata.at("network_ports") == modern.cluster.network_ports.to_params().at("network_ports"),
            "Node metadata differs from the configured identity");
    require(modern.control.max_connections == 12, "Modern server max_connections was not parsed");
    require(modern.control.max_services == 20 && modern.control.max_services_per_session == 5,
            "Modern server service limits were not parsed");
    require(modern.tcp.max_setup_connections == 7 && modern.tcp.max_relays == 9,
            "Modern server TCP limits were not parsed");
    require(modern.tcp.setup_timeout == 1500ms, "Modern server TCP setup timeout was not parsed");
    require(modern.tcp.traffic.rx_bytes_per_second == 1001 && modern.tcp.traffic.rx_burst_bytes == 1002 &&
                modern.tcp.traffic.tx_bytes_per_second == 1003 && modern.tcp.traffic.tx_burst_bytes == 1004,
            "Modern server TCP traffic limits were not parsed");
    require(modern.datagram.address == "127.0.0.1" && modern.datagram.port == 18445,
            "UDP listener was not parsed");
    require(modern.datagram.max_relays == 11 && modern.datagram.setup_timeout == 2500ms,
            "Modern server UDP limits were not parsed");
    require(modern.datagram.traffic.rx_bytes_per_second == 2001 &&
                modern.datagram.traffic.rx_burst_bytes == 2002 &&
                modern.datagram.traffic.tx_bytes_per_second == 2003 &&
                modern.datagram.traffic.tx_burst_bytes == 2004,
            "Modern server UDP traffic limits were not parsed independently");

    auto baseline = config::load_json(modern_file);
    // Keep relative certificate fixtures valid when generated configurations are
    // written outside the read-only source data directory.
    for (auto &[_, value] : baseline["certificate"].items())
        value = (test_data::directory() / value.get<std::string>()).string();
    const auto temporary = std::filesystem::temp_directory_path() /
        ("relayweave-node-config-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".json");
    ScopeGuard cleanup([temporary]() noexcept {
        std::error_code ignored;
        std::filesystem::remove(temporary, ignored);
    });
    const auto write_candidate = [&](const njson &candidate) {
        std::ofstream stream(temporary);
        require(static_cast<bool>(stream), "Could not create server configuration fixture");
        stream << candidate.dump(2);
    };
    // Positive control: invalid-field tests must not pass merely because a
    // relocated fixture cannot find its certificates.
    write_candidate(baseline);
    static_cast<void>(load_node_config(temporary));
    {
        auto candidate = baseline;
        candidate["tcp"].erase("setup_timeout_ms");
        candidate["udp"].erase("setup_timeout_ms");
        candidate["control"].erase("max_connections");
        candidate["tcp"].erase("max_setup_connections");
        candidate["tcp"].erase("max_relays");
        write_candidate(candidate);
        const auto defaults = load_node_config(temporary);
        require(defaults.tcp.setup_timeout == 8s && defaults.datagram.setup_timeout == 8s &&
                    defaults.channel.disconnect_timeout == 3s, "Unexpected Node relay or shutdown deadline");
        require(defaults.tcp.max_relays == 512 && defaults.datagram.max_relays == 11,
                "Omitting tcp.max_relays must default to 512 without changing UDP capacity");
        candidate["control"]["max_connections"] = defaults.control.max_connections;
        candidate["tcp"]["max_setup_connections"] = defaults.tcp.max_setup_connections;
        write_candidate(candidate);
        const auto expanded = load_node_config(temporary);
        require(expanded.control.max_connections == config::max_connection_count &&
                    expanded.tcp.max_setup_connections == config::max_connection_count,
                "Explicit Node defaults must round-trip");
    }
    const auto require_rejected = [&](njson candidate, std::string_view description,
                                      std::string_view expected_reason = {}) {
        write_candidate(candidate);
        bool rejected = false;
        try
        {
            static_cast<void>(load_node_config(temporary));
        }
        catch (const std::exception &error)
        {
            rejected = true;
            require(expected_reason.empty() ||
                        std::string_view(error.what()).find(expected_reason) != std::string_view::npos,
                    "Unexpected rejection reason: " + std::string(error.what()));
        }
        require(rejected, "Invalid server configuration was accepted: " + std::string(description));
    };
    {
        auto candidate = baseline;
        candidate["control"]["max_connections"] = config::max_connection_count + 1;
        require_rejected(candidate, "control capacity exceeds limit", "control.max_connections");
        candidate = baseline;
        candidate["tcp"]["max_setup_connections"] = config::max_connection_count + 1;
        require_rejected(candidate, "setup capacity exceeds limit", "tcp.max_setup_connections");
        candidate = baseline;
        candidate["control"]["dashboard_admin_id"] = "invalid id";
        require_rejected(candidate, "invalid Dashboard ID", "dashboard_admin_id");
        candidate["control"]["dashboard_admin_id"] = "monitor";
        candidate["cluster"]["role"] = "slave";
        require_rejected(candidate, "Slave enabled management", "dashboard_admin_id");
    }
    {
        auto candidate = baseline;
        candidate["network_ports"].push_back({{"label", "vpc-a"}, {"address", "10.20.0.12"}});
        write_candidate(candidate);
        require(load_node_config(temporary).cluster.network_ports.address_for("vpc-a") == "10.20.0.12",
                "Labeled network port was not parsed");
        for (const auto *ip : {"", "0.0.0.0", "::", "224.0.0.1", "255.255.255.255", "not-an-ip"})
        {
            candidate["network_ports"][1]["address"] = ip;
            require_rejected(candidate, "invalid label IP");
        }
        candidate = baseline;
        candidate["cluster"]["label"] = "default";
        require_rejected(candidate, "legacy cluster label");
        candidate = baseline;
        candidate["cluster"]["label_address"] = "10.20.0.12";
        require_rejected(candidate, "legacy cluster label_address");
        candidate = baseline;
        candidate["control"]["advertise_address"] = "198.51.100.10";
        require_rejected(candidate, "legacy advertise_address");
    }
    for (const auto *direction : {"rx", "tx"})
    {
        const auto rate = std::string(direction) + "_bytes_per_second";
        const auto burst = std::string(direction) + "_max_burst_bytes";
        const auto reason = "udp." + burst + " must be explicitly configured and positive";
        auto candidate = baseline;
        candidate["udp"].erase(burst);
        require_rejected(candidate, "missing burst for limited UDP", reason);
        candidate["udp"][burst] = 0;
        require_rejected(candidate, "zero burst for limited UDP", reason);

        candidate["udp"][burst] = 1;
        write_candidate(candidate);
        static_cast<void>(load_node_config(temporary));

        candidate["udp"][rate] = 0;
        candidate["udp"][burst] = 0;
        write_candidate(candidate);
        static_cast<void>(load_node_config(temporary));
        candidate["udp"].erase(burst);
        write_candidate(candidate);
        static_cast<void>(load_node_config(temporary));
    }
    for (const auto *field : {"flow_window_bytes", "flow_buffer_budget_bytes"})
    {
        auto candidate = baseline;
        candidate["cluster"][field] = 524288;
        require_rejected(candidate, "Flow control uses fixed constants");
    }

    for (const auto &invalid : {njson(0), njson(-1), njson(1.5), njson(true), njson("100"), njson(nullptr)})
    {
        auto candidate = baseline;
        candidate["bandwidth_mbps"] = invalid;
        require_rejected(candidate, "invalid bandwidth_mbps");
    }
    for (const auto *object : {"bandwidth_mbps", "control", "cluster", "tcp", "udp", "certificate"})
    {
        auto candidate = baseline;
        candidate.erase(object);
        require_rejected(std::move(candidate), std::string("missing ") + object);
    }
    for (const auto *object : {"control", "tcp", "udp"})
    {
        for (const auto *field : {"address", "port"})
        {
            auto candidate = baseline;
            candidate[object].erase(field);
            require_rejected(std::move(candidate), std::string("missing ") + object + "." + field);
        }
    }
    for (const auto *field : {"address", "control_port", "tcp_port", "udp_port"})
    {
        auto candidate = baseline;
        candidate["cluster"].erase(field);
        require_rejected(candidate, std::string("missing cluster.") + field);
        if (std::string_view(field) == "address")
        {
            continue;
        }
        for (auto value : {-1, 0, 65536})
        {
            candidate = baseline;
            candidate["cluster"][field] = value;
            require_rejected(candidate, std::string("invalid cluster.") + field);
        }
    }
    {
        auto candidate = baseline;
        candidate["cluster"]["port"] = 18447;
        require_rejected(candidate, "legacy cluster.port");
    }
    {
        auto candidate = baseline;
        candidate["cluster"]["address"] = "127.0.0.2";
        candidate["cluster"]["control_port"] = candidate["tcp"]["port"];
        write_candidate(candidate);
        static_cast<void>(load_node_config(temporary));
        candidate["cluster"]["role"] = "slave";
        candidate["cluster"]["address"] = "master.example";
        write_candidate(candidate);
        static_cast<void>(load_node_config(temporary));
    }
    for (const auto *field : {"control_port", "tcp_port"})
    {
        auto candidate = baseline;
        candidate["cluster"][field] = candidate["tcp"]["port"];
        require_rejected(candidate, "conflicting TCP listeners");
    }
    {
        auto candidate = baseline;
        candidate["cluster"]["udp_port"] = candidate["udp"]["port"];
        require_rejected(candidate, "conflicting UDP listeners");
    }
    {
        auto candidate = baseline;
        candidate.erase("network_ports");
        require_rejected(candidate, "missing network_ports");
    }
    for (const auto *role : {"hub", "member", "disabled", ""})
    {
        auto candidate = baseline;
        candidate["cluster"]["role"] = role;
        require_rejected(std::move(candidate), "invalid cluster role");
    }
    for (const auto *field : {"role", "node_id"})
    {
        auto candidate = baseline;
        candidate["cluster"].erase(field);
        require_rejected(std::move(candidate), "missing cluster field");
    }
    for (const auto *field : {"address", "node_id"})
    {
        auto candidate = baseline;
        candidate["cluster"][field] = "";
        require_rejected(std::move(candidate), std::string("empty cluster.") + field);
    }
    {
        auto candidate = baseline;
        candidate["cluster"]["node_id"] = "all";
        require_rejected(std::move(candidate), "reserved cluster node_id");
    }
    {
        auto candidate = baseline;
        candidate["cluster"]["node_id"] = std::string(cluster_max_node_id_length, 'n');
        write_candidate(candidate);
        require(load_node_config(temporary).cluster.node_id.size() == cluster_max_node_id_length,
                "Maximum-length cluster node_id was rejected");
        candidate["cluster"]["node_id"] = std::string(cluster_max_node_id_length + 1, 'n');
        require_rejected(candidate, "oversized cluster node_id", "must not exceed 256 bytes");
        // A multibyte identity is bounded by encoded bytes, not character count.
        candidate["cluster"]["node_id"] = std::string(cluster_max_node_id_length - 1, 'n') + "中";
        require_rejected(candidate, "oversized UTF-8 cluster node_id", "must not exceed 256 bytes");
    }
    {
        auto candidate = baseline;
        candidate["network_ports"].push_back({{"label", std::string(2048, 'x')}, {"address", "10.0.0.1"}});
        require_rejected(candidate, "oversized identification metadata", "2 KiB");
    }
    {
        auto candidate = baseline;
        candidate["certificate"].erase("server_ca_file");
        require_rejected(std::move(candidate), "missing cluster trust CA");
    }
    {
        auto candidate = baseline;
        candidate["log"]["debug_enable"] = "yes";
        require_rejected(std::move(candidate), "non-boolean log.debug_enable");
    }
    for (const auto &invalid : {njson(0), njson(10001), njson(nullptr), njson("512")})
    {
        auto candidate = baseline;
        candidate["tcp"]["max_relays"] = invalid;
        require_rejected(std::move(candidate), "invalid tcp.max_relays", "tcp.max_relays");
    }
    {
        auto candidate = baseline;
        candidate["udp"].erase("max_relays");
        require_rejected(std::move(candidate), "missing udp.max_relays", "udp.max_relays");
    }
    for (const auto *field : {"listen", "data_listen", "tls", "tls_data", "udp_listen", "pipe"})
    {
        auto candidate = baseline;
        candidate[field] = njson::object();
        require_rejected(std::move(candidate), std::string("legacy root field ") + field);
    }
    auto legacy_udp_wait = baseline;
    legacy_udp_wait["udp"]["service_wait_timeout_ms"] = 1000;
    require_rejected(std::move(legacy_udp_wait), "removed udp.service_wait_timeout_ms");

    auto legacy_capacity = baseline;
    legacy_capacity["tcp"]["max_pending_relays"] = 1;
    require_rejected(std::move(legacy_capacity), "legacy tcp.max_pending_relays");
}

} // namespace

int main()
{
    try
    {
        verify_server_config();
        std::cout << "[PASS] Node configuration fields and invalid/legacy rejection\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
