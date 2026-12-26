#include "relay_agent.h"
#include "relayweave_version.h"
#include "xfr_channel.h"
#include <csignal>
#include <algorithm>
#include <cstdio>
#include <future>
#include <iostream>
#include <thread>

void print_usage(std::string_view program)
{
    std::cerr << "Usage: " << program << " <agent-config.json>\n";
}

int main(int argc, char *argv[])
{
    if (argc == 2 && std::string_view(argv[1]) == "--help")
    {
        print_usage(argc > 0 ? argv[0] : "relayweave-agent");
        return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--version")
    {
        std::cout << "RelayWeave Agent " << RELAYWEAVE_VERSION << '\n';
        return 0;
    }
    if (argc != 2)
    {
        print_usage(argc > 0 ? argv[0] : "relayweave-agent");
        return 1;
    }

    try
    {
        const std::filesystem::path config_path = argv[1];
        setvbuf(stdout, nullptr, _IONBF, 0);
        setvbuf(stderr, nullptr, _IONBF, 0);
        auto config = load_agent_config(config_path);

        asio::io_context control_io(1);
        asio::io_context transfer_io(1);
        asio::io_context signal_io(1);
        asio::ssl::context ssl_context(asio::ssl::context::tls_client);
        configure_control_tls(ssl_context, config.certificate_chain, config.private_key, config.ca_file);
        const auto identity = certificate_identity(SSL_CTX_get0_certificate(ssl_context.native_handle()));
        if (identity.expires_at <= std::chrono::system_clock::now())
            throw std::invalid_argument("Agent certificate expired: " + identity.id);
        if (identity.role == PeerRole::Dashboard)
            throw std::invalid_argument("Dashboard credential cannot run an Agent");
        if (identity.role == PeerRole::Producer && !config.forwards.empty())
            throw std::invalid_argument("Producer credential cannot configure forwards");
        if (identity.role == PeerRole::Consumer)
        {
            if (!config.services.empty())
                throw std::invalid_argument("Consumer credential cannot configure services");
            if (!std::ranges::all_of(config.forwards, is_encrypted, &AgentForwardConfig::protocol))
                throw std::invalid_argument("Consumer credential requires TLS or DTLS forwards");
        }
        PROXY_INFO_PRINT("Agent device=%s", identity.id.c_str());

        RelayAgent agent(control_io, transfer_io, ssl_context, std::move(config));
        asio::signal_set signals(signal_io, SIGINT, SIGTERM);
        auto signal = signals.async_wait(asio::use_future);
        std::exception_ptr failure;
        auto control_work = asio::make_work_guard(control_io);
        auto transfer_work = asio::make_work_guard(transfer_io);
        // Startup runs before workers, but even partial startup must drain with both workers live.
        try
        {
            agent.start();
        }
        catch (...)
        {
            failure = std::current_exception();
        }
        std::thread control_worker([&] {
            set_current_thread_name("agent-control");
            control_io.run();
        });
        std::thread transfer_worker;
        ScopeGuard join_workers([&] {
            transfer_work.reset();
            if (transfer_worker.joinable())
                transfer_worker.join();
            else
                control_io.stop();
            // Sessions can still submit control messages while transfer_io drains.
            control_work.reset();
            control_worker.join();
            PROXY_INFO_PRINT("Agent stopped");
        });
        transfer_worker = std::thread([&] {
            set_current_thread_name("agent-transfer");
            transfer_io.run();
        });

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
        try
        {
            agent.stop();
        }
        catch (...)
        {
            if (!failure)
            {
                failure = std::current_exception();
            }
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
        return 1;
    }
}
