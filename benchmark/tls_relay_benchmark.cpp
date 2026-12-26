#include "relay_workload.h"
#include "tls_credentials.h"
#include "tls_channel.h"

namespace
{
using namespace relay_bench;

void tls_relay(bench::Report &report)
{
    asio::io_context io(1);
    auto client_context = test_tls::business("consumer", RelayProtocol::Tls);
    auto server_context = test_tls::business("producer", RelayProtocol::Tls);
    TLS client(io, client_context);
    TLS server(io, server_context);
    tcp::socket app(io);
    tcp::socket local(io);
    tcp::socket target(io);
    tcp::socket remote(io);
    connect(client.next_layer(), server.next_layer());
    connect(app, local);
    connect(target, remote);
    auto task = [&]() -> asio::awaitable<void> {
        bench::Timer handshake;
        co_await (client.async_handshake(asio::ssl::stream_base::client, asio::use_awaitable) &&
                  server.async_handshake(asio::ssl::stream_base::server, asio::use_awaitable));
        handshake.stop();
        report.add("handshake/tls13_x509", 1, 0, handshake, 1,
                   {{"tls_version", SSL_get_version(client.native_handle())},
                    {"cipher", SSL_get_cipher_name(client.native_handle())}});
        constexpr std::size_t size = 32768;
        bench::Timer timer;
        co_await (relay_tls(local, client) && relay_tls(remote, server) &&
                  business(app, report.iterations, size, 0) && business(target, report.iterations, size, 1));
        timer.stop();
        co_await (client.async_shutdown(asio::use_awaitable) && server.async_shutdown(asio::use_awaitable));
        report.add("relay/two_agents_tls13_x509", report.iterations * 2, report.iterations * size * 2,
                   timer, report.iterations * size * 2,
                   {{"chunk_bytes", size}, {"directions", 2}, {"includes_setup", false},
                    {"includes_integrity_check", true}});
    };
    run(io, task());
}
}

int main(int argc, char **argv)
{
    try
    {
        bench::Report report(argc, argv, 4096);
        for (unsigned i = 0; i < report.repeats; ++i)
        {
            tls_relay(report);
        }
        report.save();
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
