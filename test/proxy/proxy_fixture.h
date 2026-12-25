#ifndef RELAYWEAVE_TEST_PROXY_FIXTURE_H
#define RELAYWEAVE_TEST_PROXY_FIXTURE_H

#include "proxy_server.h"
#include <chrono>
#include <future>
#include <stdexcept>
#include <thread>

namespace proxy_test
{
using namespace std::chrono_literals;
using tcp = asio::ip::tcp;

inline void require(bool condition, const std::string &message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

inline ProxyConfig test_config(bool ipv6 = false)
{
    asio::io_context io;
    const auto address = asio::ip::make_address(ipv6 ? "::1" : "127.0.0.1");
    tcp::acceptor socks(io, {address, 0});
    tcp::acceptor http(io, {asio::ip::address_v4::loopback(), 0});
    while (http.local_endpoint().port() == socks.local_endpoint().port())
    {
        http.close();
        http.open(tcp::v4());
        http.bind({asio::ip::address_v4::loopback(), 0});
    }
    ProxyConfig config;
    config.max_connections = 16;
    config.handshake_timeout = 1s;
    config.connect_timeout = 1s;
    config.socks5 = {address.to_string(), socks.local_endpoint().port()};
    config.http.address = "127.0.0.1";
    config.http.port = http.local_endpoint().port();
    config.http.max_header_bytes = 4096;
    return config;
}

class RunningProxy
{
  public:
    explicit RunningProxy(ProxyConfig settings = test_config()) : config(std::move(settings)), server_(io_, config)
    {
        server_.start();
        worker_ = std::thread([this] { io_.run(); });
    }

    ~RunningProxy() { stop(); }

    void stop()
    {
        if (worker_.joinable())
        {
            asio::post(io_, [this] { server_.stop(); });
            worker_.join();
        }
    }

    void reload()
    {
        asio::post(io_, asio::use_future([this] { server_.reload_socks5_auth(); })).get();
    }

    const ProxyConfig config;

  private:
    asio::io_context io_{asio::config_from_string{proxy_io_config}};
    ProxyServer server_;
    std::thread worker_;
};
} // namespace proxy_test

#endif
