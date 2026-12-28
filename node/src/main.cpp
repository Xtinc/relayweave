#include "config_check.h"
#include "relay_node.h"
#include "relayweave_version.h"
#include <csignal>
#include <future>
#include <iostream>
#include <thread>

int main(int argc, char *argv[])
{
    const auto command = parse_config_command(argc, argv, "Node", RELAYWEAVE_VERSION);
    if (!command.path)
    {
        return command.status;
    }

    int failure_status = 78;
    try
    {
        if (command.cluster_only)
        {
            parse_cluster_config(config::load_json(command.path));
            return 0;
        }
        auto config = load_node_config(command.path);

        asio::ssl::context ssl_context(asio::ssl::context::tls_server);
        configure_control_tls(ssl_context, config.certificate_chain, config.private_key, config.ca_file);
        SSL_CTX_set_session_cache_mode(ssl_context.native_handle(), SSL_SESS_CACHE_OFF);
        SSL_CTX_set_options(ssl_context.native_handle(), SSL_OP_NO_TICKET | SSL_OP_NO_RENEGOTIATION);
        SSL_CTX_set_num_tickets(ssl_context.native_handle(), 0);

        const auto credentials = check_credentials(ssl_context, config.server_ca_file, config.revoked_file,
                                                   false, nullptr, command.checking);
        if (command.checking)
        {
            std::cout << "Node role=" << (config.cluster.role == ClusterConfig::Role::Master ? "master" : "slave")
                      << " node_id=" << config.cluster.node_id << " control=" << config.control.address << ":" << config.control.port
                      << " tcp=" << config.tcp.address << ":" << config.tcp.port
                      << " udp=" << config.datagram.address << ":" << config.datagram.port
                      << " cluster=" << config.cluster.address << ":" << config.cluster.control_port
                      << " link_tcp=" << config.cluster.tcp_port << " link_udp=" << config.cluster.udp_port << '\n'
                      << credentials << '\n';
            const auto warn_burst = [](const char *direction, std::size_t rate, std::size_t burst) {
                if (rate && burst < UdpLimits::smallest)
                {
                    std::cerr << "Warning: udp." << direction << "_max_burst_bytes=" << burst
                              << " is below the minimum fragment budget (" << UdpLimits::smallest
                              << "). Datagrams larger than the burst will be dropped.\n";
                }
            };
            const auto &traffic = config.datagram.traffic;
            warn_burst("rx", traffic.rx_bytes_per_second, traffic.rx_burst_bytes);
            warn_burst("tx", traffic.tx_bytes_per_second, traffic.tx_burst_bytes);
            return 0;
        }
        PROXY_INFO_PRINT("RelayWeave Node version=%s node=%s", RELAYWEAVE_VERSION, config.cluster.node_id.c_str());
        asio::io_context control_io(1);
        asio::io_context transfer_tcp_io(1);
        asio::io_context transfer_udp_io(1);
        asio::io_context cluster_data_io(1);
        asio::io_context signal_io(1);
        RelayNode node(control_io, transfer_tcp_io, transfer_udp_io, cluster_data_io, ssl_context, std::move(config));
        failure_status = 1;
        asio::signal_set signals(signal_io, SIGINT, SIGTERM);
        auto signal = signals.async_wait(asio::use_future);
        std::exception_ptr failure;
        bool stopped = false;
        {
            auto control_work = asio::make_work_guard(control_io);
            auto tcp_work = asio::make_work_guard(transfer_tcp_io);
            auto udp_work = asio::make_work_guard(transfer_udp_io);
            auto data_work = asio::make_work_guard(cluster_data_io);
            std::thread control_worker([&] {
                set_current_thread_name("node-control");
                control_io.run();
            });
            std::vector<std::thread> data_workers;
            ScopeGuard join_workers([&] {
                tcp_work.reset();
                udp_work.reset();
                data_work.reset();
                for (auto &worker : data_workers)
                {
                    worker.join();
                }
                // Data workers can post to control_io until they exit. Keep node alive through both drains.
                control_work.reset();
                control_worker.join();
            });
            data_workers.reserve(3);
            data_workers.emplace_back([&] {
                set_current_thread_name("node-tcp");
                transfer_tcp_io.run();
            });
            data_workers.emplace_back([&] {
                set_current_thread_name("node-udp");
                transfer_udp_io.run();
            });
            data_workers.emplace_back([&] {
                set_current_thread_name("node-data");
                cluster_data_io.run();
            });

            try
            {
                asio::post(control_io, asio::use_future([&] {
                               node.start([&](std::string reason) {
                                   asio::post(signal_io, [&, reason = std::move(reason)] {
                                       failure = std::make_exception_ptr(std::runtime_error(reason));
                                       signals.cancel();
                                   });
                               });
                           }))
                    .get();
                signal_io.run();
                if (!failure)
                    signal.get();
            }
            catch (...)
            {
                failure = std::current_exception();
            }
            try
            {
                stopped = node.stop();
            }
            catch (...)
            {
                if (!failure)
                {
                    failure = std::current_exception();
                }
            }
        }
        if (failure)
        {
            std::rethrow_exception(failure);
        }
        return stopped ? 0 : 1;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return failure_status;
    }
}
