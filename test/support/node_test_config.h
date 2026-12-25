#include "test_data.h"
#ifndef RELAYWEAVE_NODE_TEST_CONFIG_H
#define RELAYWEAVE_NODE_TEST_CONFIG_H
#include "node_address_fixture.h"
#include "relay_node.h"
#include <thread>

inline njson test_node_member(std::string id, std::string address = {})
{
    auto params = test_node_address(address.empty() ? "127.0.0.1" : std::move(address)).to_params();
    params["node_id"] = std::move(id);
    return params;
}

// Explicit fourth execution domain in fixtures, including fixtures that only use controls.
struct TestClusterDataIO
{
    asio::io_context io{1};
    asio::executor_work_guard<asio::io_context::executor_type> work{io.get_executor()};
    std::thread thread{[this] { io.run(); }};
    void join()
    {
        work.reset();
        if (thread.joinable())
            thread.join();
    }
    ~TestClusterDataIO()
    {
        io.stop();
        join();
    }
};

inline void configure_test_cluster_data(ClusterConfig &config)
{
    asio::io_context io;
    asio::ip::tcp::acceptor tcp(io, {asio::ip::address_v4::loopback(), 0});
    asio::ip::udp::socket udp(io, {asio::ip::address_v4::loopback(), 0});
    config.tcp_port = tcp.local_endpoint().port();
    config.udp_port = udp.local_endpoint().port();
}

inline NodeConfig make_test_node_config()
{
    NodeConfig config;
    config.bandwidth_mbps = 100;
    const auto data = test_data::directory();
    config.certificate_chain = data / "tls_channel_test_server.pem";
    config.private_key = data / "tls_channel_test_server.key";
    config.server_ca_file = data / "tls_channel_test_ca.pem";
    config.cluster = {ClusterConfig::Role::Master, "test-master", "127.0.0.1", 0};
    configure_test_cluster_data(config.cluster);
    config.cluster.network_ports = test_node_address("127.0.0.1");
    return config;
}

#endif
