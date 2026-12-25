#include "proxy_server.h"
#include "message.h"
#include "relayweave_version.h"

#include <csignal>
#include <functional>
#include <iostream>

namespace
{
void print_usage(std::string_view program)
{
    std::cerr << "Usage: " << program << " <proxy-config.json>\n";
}
} // namespace

int main(int argc, char *argv[])
{
    if (argc == 2 && std::string_view(argv[1]) == "--help")
    {
        print_usage(argc > 0 ? argv[0] : "relayweave-proxy");
        return 0;
    }
    if (argc == 2 && std::string_view(argv[1]) == "--version")
    {
        std::cout << "RelayWeave Proxy " << RELAYWEAVE_VERSION << '\n';
        return 0;
    }
    if (argc != 2)
    {
        print_usage(argc > 0 ? argv[0] : "relayweave-proxy");
        return 1;
    }

    try
    {
        const std::filesystem::path config_path = argv[1];
        auto config = load_proxy_config(config_path);

        asio::io_context io{asio::config_from_string{proxy_io_config}};
        ProxyServer proxy(io, std::move(config));
        proxy.start();

        asio::signal_set signals(io, SIGINT, SIGTERM);
#ifdef SIGHUP
        signals.add(SIGHUP);
#endif
        std::function<void(asio::error_code, int)> handle = [&](asio::error_code error, int signal) {
            if (error)
                return;
#ifdef SIGHUP
            if (signal == SIGHUP)
            {
                try
                {
                    proxy.reload_socks5_auth();
                }
                catch (const std::exception &failure)
                {
                    PROXY_ERROR_PRINT("SOCKS5 reload failed, keeping previous credentials reason=%s", failure.what());
                }
                signals.async_wait(handle);
                return;
            }
#endif
            proxy.stop();
        };
        signals.async_wait(handle);
        io.run();
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return 1;
    }
}
