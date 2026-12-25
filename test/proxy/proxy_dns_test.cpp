#include "udp_fixture.h"
#include <iostream>
#include <atomic>
#include <chrono>
#include <netdb.h>
#include <string_view>
#include <thread>

static std::atomic<int> delayed_queries{};
static std::atomic<int> negative_queries{};
static std::atomic<int> transient_queries{};

extern "C" int __real_getaddrinfo(const char *, const char *, const addrinfo *, addrinfo **);
extern "C" int __wrap_getaddrinfo(const char *host, const char *service, const addrinfo *hints, addrinfo **result)
{
    const std::string_view name = host ? host : "";
    if (name == "missing.test")
    {
        ++negative_queries;
        return EAI_NONAME;
    }
    if (name == "retry.test")
    {
        ++transient_queries;
        return EAI_AGAIN;
    }
    if (name == "dual.test")
    {
        const auto error = __real_getaddrinfo("::1", service, hints, result);
        if (error)
        {
            return error;
        }
        return __real_getaddrinfo("127.0.0.1", service, hints, &(*result)->ai_next);
    }
    if (name == "fast.test")
    {
        host = "127.0.0.1";
    }
    if (name == "slow.test" || name == "batch.test")
    {
        ++delayed_queries;
        std::this_thread::sleep_for(std::chrono::milliseconds(name == "slow.test" ? 650 : 60));
        host = "127.0.0.1";
    }
    return __real_getaddrinfo(host, service, hints, result);
}

namespace
{
using namespace proxy_test;

tcp::socket connect_http(asio::io_context &io, const ProxyConfig &config, const std::string &host, std::uint16_t port)
{
    tcp::socket client(io);
    client.connect({asio::ip::address_v4::loopback(), config.http.port});
    const auto request = "CONNECT " + host + ":" + std::to_string(port) + " HTTP/1.1\r\n\r\n";
    asio::write(client, asio::buffer(request));
    return client;
}

void expect_status(tcp::socket client, int status)
{
    std::string response;
    asio::read_until(client, asio::dynamic_buffer(response), "\r\n\r\n");
    require(response.starts_with("HTTP/1.1 " + std::to_string(status)), "Unexpected response: " + response);
}

void verify_dual_stack()
{
    asio::io_context io;
    tcp::acceptor ipv6(io);
    asio::error_code error;
    ipv6.open(tcp::v6(), error);
    if (!error)
    {
        ipv6.bind({asio::ip::address_v6::loopback(), 0}, error);
    }
    if (error)
    {
        std::cout << "[SKIP] IPv6 loopback unavailable\n";
        return;
    }
    ipv6.listen(0);
    const auto port = ipv6.local_endpoint().port();
    tcp::socket queued(io);
    queued.connect(ipv6.local_endpoint());
    tcp::acceptor ipv4(io, {asio::ip::address_v4::loopback(), port});
    RunningProxy proxy;
    const auto start = std::chrono::steady_clock::now();
    expect_status(connect_http(io, proxy.config, "dual.test", port), 200);
    require(std::chrono::steady_clock::now() - start < 800ms, "IPv6 exhausted the shared connect timeout");
}

void verify_slow_resolution()
{
    auto config = test_config();
    config.connect_timeout = 150ms;
    RunningProxy proxy(config);
    asio::io_context io;
    const auto local = asio::ip::address_v4::loopback();
    tcp::acceptor origin(io, {local, 0});
    const auto port = origin.local_endpoint().port();
    const auto start = std::chrono::steady_clock::now();
    auto slow = connect_http(io, config, "slow.test", port);
    while (!delayed_queries && std::chrono::steady_clock::now() - start < 100ms)
    {
        std::this_thread::sleep_for(1ms);
    }
    require(delayed_queries == 1, "Delayed resolution was not started");
    expect_status(connect_http(io, config, "127.0.0.1", port), 200);
    expect_status(connect_http(io, config, "fast.test", port), 200);
    expect_status(std::move(slow), 504);
    require(std::chrono::steady_clock::now() - start < 500ms,
            "Late DNS result was accepted or held the client past its deadline");
}

void verify_independent_deadlines()
{
    delayed_queries = 0;
    auto config = test_config();
    config.connect_timeout = 500ms;
    RunningProxy proxy(config);
    asio::io_context io;
    tcp::acceptor origin(io, {asio::ip::address_v4::loopback(), 0});
    const auto port = origin.local_endpoint().port();
    tcp::socket control(io);
    const auto relay = associate(io, control, config.socks5.port);
    udp::socket client(io, {asio::ip::address_v4::loopback(), 0});
    udp::socket target(io, {asio::ip::address_v4::loopback(), 0});
    auto send = [&](std::uint8_t value) {
        const auto bytes = packet(target.local_endpoint(), {&value, 1}, "slow.test");
        client.send_to(asio::buffer(bytes), relay);
    };
    auto first = connect_http(io, config, "slow.test", port);
    send(1);
    std::this_thread::sleep_for(300ms);
    auto second = connect_http(io, config, "slow.test", port);
    send(2);
    expect_status(std::move(first), 504);
    expect_status(std::move(second), 200);
    const auto forwarded = receive(io, target, 500ms);
    require(forwarded && forwarded->data == std::vector<std::uint8_t>{2},
            "UDP lookup timeout did not preserve the later packet's deadline");
    require(delayed_queries == 1, "An expired waiter cancelled a shared query");
}

void verify_shared_cache()
{
    delayed_queries = 0;
    RunningProxy proxy;
    asio::io_context io;
    const auto local = asio::ip::address_v4::loopback();
    tcp::acceptor origin(io, {local, 0});
    const auto port = origin.local_endpoint().port();
    tcp::socket control(io);
    const auto relay = associate(io, control, proxy.config.socks5.port);
    udp::socket client(io, {local, 0});
    udp::socket target(io, {local, 0});
    const auto bytes = packet(target.local_endpoint(), {}, "batch.test");
    client.send_to(asio::buffer(bytes), relay);
    auto first = connect_http(io, proxy.config, "batch.test", port);
    auto second = connect_http(io, proxy.config, "batch.test", port);
    required_receive(io, target);
    expect_status(std::move(first), 200);
    expect_status(std::move(second), 200);
    expect_status(connect_http(io, proxy.config, "batch.test", port), 200);
    require(delayed_queries == 1, "TCP and UDP did not share a lookup and cache");
    for (int i = 0; i < 2; ++i)
    {
        expect_status(connect_http(io, proxy.config, "missing.test", port), 502);
        expect_status(connect_http(io, proxy.config, "retry.test", port), 502);
    }
    require(negative_queries == 1 && transient_queries == 2, "Wrong negative cache policy");
}

void verify_cancelled_waiter()
{
    delayed_queries = 0;
    asio::io_context io;
    ProxyResolver resolver(1s);
    asio::steady_timer first(io), second(io);
    const std::string host = "batch.test";
    const auto deadline = ProxyResolver::Clock::now() + 2s;
    auto cancelled = asio::co_spawn(io, resolver.resolve(host, first, deadline), asio::use_future);
    auto shared = asio::co_spawn(io, resolver.resolve(host, second, deadline), asio::use_future);
    io.poll(); // Attach both waiters before cancelling just the first.
    first.cancel();
    io.run();
    require(cancelled.get().error == asio::error::operation_aborted && !shared.get().error,
            "Cancelling one waiter affected the shared lookup");

    io.restart();
    auto cached = asio::co_spawn(io, resolver.resolve(host, second, deadline), asio::use_future);
    io.run();
    require(!cached.get().error && delayed_queries == 1, "Cancelled waiter suppressed the shared DNS cache write");
}

void verify_dns_queue()
{
    delayed_queries = 0;
    auto config = test_config();
    config.connect_timeout = 250ms;
    RunningProxy proxy(config);
    asio::io_context io;
    tcp::socket control(io);
    const auto relay = associate(io, control, proxy.config.socks5.port);
    const auto local = asio::ip::address_v4::loopback();
    udp::socket client(io, {local, 0});
    udp::socket first(io, {local, 0});
    udp::socket second(io, {local, 0});
    auto send = [&](const udp::socket &origin, std::string_view name, std::uint8_t value) {
        const std::array<std::uint8_t, 1> data{value};
        const auto bytes = packet(origin.local_endpoint(), data, name);
        client.send_to(asio::buffer(bytes), relay);
    };
    send(first, "batch.test", 1);
    send(second, "batch.test", 2);
    for (std::uint8_t value = 3; value <= 33; ++value)
    {
        send(first, "batch.test", value);
    }
    require(required_receive(io, first).data == std::vector<std::uint8_t>{1} &&
                required_receive(io, second).data == std::vector<std::uint8_t>{2} &&
                required_receive(io, first).data == std::vector<std::uint8_t>{3},
            "Coalesced DNS lookup lost ports or packet order");
    for (std::uint8_t value = 4; value <= 32; ++value)
    {
        require(required_receive(io, first).data == std::vector<std::uint8_t>{value},
                "DNS queue did not drain in order");
    }
    require(!receive(io, first, 60ms), "UDP DNS queue exceeded its 32-packet bound");
    require(delayed_queries == 1, "UDP performed duplicate DNS queries");

    send(first, "slow.test", 4);
    const std::array<std::uint8_t, 1> data{5};
    const auto direct = packet(first.local_endpoint(), data);
    client.send_to(asio::buffer(direct), relay);
    const auto ip = receive(io, first, 200ms);
    require(ip && ip->data == std::vector<std::uint8_t>{5}, "Slow DNS blocked numeric UDP forwarding");
    send(second, "batch.test", 6);
    const auto hit = receive(io, second, 200ms);
    require(hit && hit->data == std::vector<std::uint8_t>{6}, "Slow DNS blocked cached UDP forwarding");
    require(!receive(io, first, 750ms) && delayed_queries == 2, "Expired DNS result was forwarded");
    send(first, "slow.test", 7);
    std::this_thread::sleep_for(30ms);
    control.close();
    proxy.stop();
    require(!receive(io, first, 50ms), "DNS reply outlived its association");
}
} // namespace

int main()
{
    try
    {
        verify_slow_resolution();
        verify_independent_deadlines();
        verify_shared_cache();
        verify_cancelled_waiter();
        verify_dual_stack();
        verify_dns_queue();
        std::cout << "[PASS] Proxy DNS deadlines, coalescing and queue limits\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
