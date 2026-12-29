#include "config_check.h"
#include "relay_agent.h"
#include "relayweave_version.h"
#include "xfr_channel.h"
#ifdef RELAYWEAVE_BENCHMARKS
#include "worker_delay.h"
#endif
#include <csignal>
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <iostream>
#include <latch>
#include <thread>

int main(int argc, char *argv[])
{
    const auto command = parse_config_command(argc, argv, "Agent", RELAYWEAVE_VERSION);
    if (!command.path)
    {
        return command.status;
    }

    int failure_status = 78;
    try
    {
        setvbuf(stdout, nullptr, _IONBF, 0);
        setvbuf(stderr, nullptr, _IONBF, 0);
        auto config = load_agent_config(command.path);

        asio::ssl::context ssl_context(asio::ssl::context::tls_client);
        configure_control_tls(ssl_context, config.certificate_chain, config.private_key, config.ca_file);
        const auto identity = certificate_identity(SSL_CTX_get0_certificate(ssl_context.native_handle()));
        if (identity.role == PeerRole::Dashboard)
        {
            throw std::invalid_argument("Dashboard credential cannot run an Agent");
        }
        if (identity.role == PeerRole::Producer && !config.forwards.empty())
        {
            throw std::invalid_argument("Producer credential cannot configure forwards");
        }
        if (identity.role == PeerRole::Consumer)
        {
            if (!config.services.empty())
            {
                throw std::invalid_argument("Consumer credential cannot configure services");
            }
            if (!std::ranges::all_of(config.forwards, is_encrypted, &AgentForwardConfig::protocol))
            {
                throw std::invalid_argument("Consumer credential requires TLS or DTLS forwards");
            }
        }

        const auto credentials = check_credentials(ssl_context, config.business_ca_file, config.revoked_file,
                                                   config.implicit_cache, &identity, command.checking);
        if (command.checking)
        {
            std::cout << "Agent role=" << peer_role_name(identity.role) << " device=" << identity.id
                      << " entry=" << config.host << ":" << config.port << " services=" << config.services.size() << '\n'
                      << credentials << '\n';
            for (const auto &forward : config.forwards)
            {
                std::cout << forward.service << "/" << relay_protocol_name(forward.protocol) << " listen="
                          << forward.listen_address << ":" << forward.listen_port << '\n';
            }
            return 0;
        }
        PROXY_INFO_PRINT("Agent device=%s role=%s version=%s", identity.id.c_str(), peer_role_name(identity.role),
                         RELAYWEAVE_VERSION);
#ifdef RELAYWEAVE_BENCHMARKS
        std::atomic_bool sampling{true};
#endif
        asio::io_context control_io(1);
        asio::io_context tcp_io(1);
        asio::io_context udp_io(1);
        asio::io_context signal_io(1);
        RelayAgent agent(control_io, tcp_io, udp_io, ssl_context, std::move(config));
        failure_status = 1;
        asio::signal_set signals(signal_io, SIGINT, SIGTERM);
        auto signal = signals.async_wait(asio::use_future);
        std::exception_ptr failure;
        auto control_work = asio::make_work_guard(control_io);
        auto tcp_work = asio::make_work_guard(tcp_io);
        auto udp_work = asio::make_work_guard(udp_io);
        std::latch initialized(1);
        std::thread control_worker;
        std::thread tcp_worker;
        std::thread udp_worker;
        ScopeGuard join_workers([&] {
#ifdef RELAYWEAVE_BENCHMARKS
            sampling = false;
#endif
            tcp_work.reset();
            udp_work.reset();
            if (tcp_worker.joinable())
            {
                tcp_worker.join();
            }
            if (udp_worker.joinable())
            {
                udp_worker.join();
            }
            control_work.reset();
            if (control_worker.joinable())
            {
                control_worker.join();
            }
            PROXY_INFO_PRINT("Agent stopped");
        });
        {
            ScopeGuard release([&] { initialized.count_down(); });
            const auto worker = [&](asio::io_context &io, const char *name) {
#ifdef RELAYWEAVE_BENCHMARKS
                WorkerDelay::start(io, name, sampling);
#endif
                return std::thread([&io, &initialized, name] {
                    set_current_thread_name(name);
                    initialized.wait();
                    io.run();
                });
            };
            control_worker = worker(control_io, "agent-control");
            tcp_worker = worker(tcp_io, "agent-tcp");
            udp_worker = worker(udp_io, "agent-udp");
            try
            {
                agent.start();
            }
            catch (...)
            {
                failure = std::current_exception();
            }
        }

        try
        {
            if (!failure)
            {
                signal_io.run();
                signal.get();
            }
        }
        catch (...)
        {
            failure = std::current_exception();
        }
        if (!agent.stop_for_exit(failure))
        {
            // A live operation may still borrow Agent state. Neither joining an
            // undrained worker nor destroying its owner is safe at this point.
            std::cerr << "[FAIL] Agent stop failed twice, first failure: " << exception_description(failure) << std::endl;
            std::_Exit(failure_status);
        }
        if (failure)
        {
            std::rethrow_exception(failure);
        }
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return failure_status;
    }
}
