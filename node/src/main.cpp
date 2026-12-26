#include "relay_node.h"
#include "relayweave_version.h"
#include <csignal>
#include <future>
#include <iostream>
#include <thread>

void print_usage(std::string_view program)
{
    std::cerr << "Usage: " << program << " <node-config.json>\n"
              << "       " << program << " --check-cluster-config <node-config.json>\n";
}

int main(int argc, char *argv[])
{
    if (argc == 2 && std::string_view(argv[1]) == "--help")
    {
        print_usage(argc > 0 ? argv[0] : "relayweave-node");
        return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--version")
    {
        std::cout << "RelayWeave Node " << RELAYWEAVE_VERSION << '\n';
        return 0;
    }

    if (argc == 3 && std::string_view(argv[1]) == "--check-cluster-config")
    {
        try
        {
            static_cast<void>(parse_cluster_config(config::load_json(argv[2])));
            return 0;
        }
        catch (const std::exception &e)
        {
            std::cerr << "[FAIL] " << e.what() << '\n';
            return 1;
        }
    }
    if (argc != 2)
    {
        print_usage(argc > 0 ? argv[0] : "relayweave-node");
        return 1;
    }

    try
    {
        const std::filesystem::path config_path = argv[1];
        auto config = load_node_config(config_path);

        asio::io_context control_io(1);
        asio::io_context transfer_tcp_io(1);
        asio::io_context transfer_udp_io(1);
        asio::io_context cluster_data_io(1);
        asio::io_context signal_io(1);
        asio::ssl::context ssl_context(asio::ssl::context::tls_server);
        configure_control_tls(ssl_context, config.certificate_chain, config.private_key, config.ca_file);
        SSL_CTX_set_session_cache_mode(ssl_context.native_handle(), SSL_SESS_CACHE_OFF);
        SSL_CTX_set_options(ssl_context.native_handle(), SSL_OP_NO_TICKET | SSL_OP_NO_RENEGOTIATION);
        SSL_CTX_set_num_tickets(ssl_context.native_handle(), 0);

        RelayNode node(control_io, transfer_tcp_io, transfer_udp_io, cluster_data_io, ssl_context, std::move(config));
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
        return 1;
    }
}
