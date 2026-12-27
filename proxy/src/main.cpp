#include "proxy_server.h"
#include "config_check.h"
#include "relayweave_version.h"

#include <csignal>
#include <iostream>

int main(int argc, char *argv[])
{
    const auto command = parse_config_command(argc, argv, "Proxy", RELAYWEAVE_VERSION);
    if (!command.path)
    {
        return command.status;
    }

    int failure_status = 78;
    try
    {
        auto config = load_proxy_config(command.path);

        if (command.checking)
        {
            std::cout << "Proxy";
            if (config.socks5.port)
            {
                std::cout << " socks5=" << config.socks5.address << ":" << config.socks5.port;
            }
            if (config.http.port)
            {
                std::cout << " http=" << config.http.address << ":" << config.http.port;
            }
            std::cout << '\n';
            return 0;
        }
        failure_status = 1;
        asio::io_context io{asio::config_from_string{proxy_io_config}};
        ProxyServer proxy(io, std::move(config));
        proxy.start();

        asio::signal_set signals(io, SIGINT, SIGTERM);
        signals.async_wait([&proxy](const asio::error_code &error, int) {
            if (!error)
            {
                proxy.stop();
            }
        });
        io.run();
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return failure_status;
    }
}
