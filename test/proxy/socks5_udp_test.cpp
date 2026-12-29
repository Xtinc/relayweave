#include "udp_fixture.h"
#include <iostream>

#ifdef SIMULATE_UDP_ERRORS
#include <atomic>
#include <cerrno>
static std::atomic<bool> reject_ipv4_udp{};
static std::atomic<bool> ipv4_rejected{};
static std::atomic<std::uint16_t> blocked_port{};
extern "C" int __real_socket(int, int, int);
extern "C" int __wrap_socket(int family, int type, int protocol)
{
    if (reject_ipv4_udp && family == AF_INET && (type & ~(SOCK_NONBLOCK | SOCK_CLOEXEC)) == SOCK_DGRAM)
    {
        ipv4_rejected = true;
        errno = EAFNOSUPPORT;
        return -1;
    }
    return __real_socket(family, type, protocol);
}

/** @brief Block only the first send to the chosen IPv4 destination, allowing its asynchronous retry. */
static bool block_once(const sockaddr *destination)
{
    if (destination && destination->sa_family == AF_INET)
    {
        auto port = ntohs(reinterpret_cast<const sockaddr_in *>(destination)->sin_port);
        if (port && blocked_port.compare_exchange_strong(port, 0))
        {
            errno = EAGAIN;
            return true;
        }
    }
    return false;
}

extern "C" ssize_t __real_sendto(int, const void *, size_t, int, const sockaddr *, socklen_t);
extern "C" ssize_t __wrap_sendto(int fd, const void *data, size_t size, int flags, const sockaddr *peer, socklen_t len)
{
    return block_once(peer) ? -1 : __real_sendto(fd, data, size, flags, peer, len);
}

extern "C" ssize_t __real_sendmsg(int, const msghdr *, int);
extern "C" ssize_t __wrap_sendmsg(int fd, const msghdr *message, int flags)
{
    return block_once(static_cast<const sockaddr *>(message->msg_name)) ? -1 : __real_sendmsg(fd, message, flags);
}
#endif

namespace
{
using namespace proxy_test;

void exchange(asio::io_context &io, udp::socket &client, const udp::endpoint &relay, udp::socket &origin,
              std::span<const std::uint8_t> payload, std::string_view domain = {})
{
    const auto request = packet(origin.local_endpoint(), payload, domain);
    client.send_to(asio::buffer(request), relay);
    const auto forwarded = required_receive(io, origin);
    require(forwarded.data == std::vector<std::uint8_t>(payload.begin(), payload.end()), "UDP payload was corrupted");
    origin.send_to(asio::buffer(forwarded.data), forwarded.source);
    const auto reply = required_receive(io, client);
    require(reply.source == relay && reply.data == packet(origin.local_endpoint(), payload),
            "UDP reply lost its payload or source endpoint");
}

void verify_datagrams()
{
    RunningProxy proxy;
    asio::io_context io;
    tcp::socket control(io);
    const auto relay = associate(io, control, proxy.config.socks5.port);
    udp::socket client(io, {asio::ip::address_v4::loopback(), 0});
    udp::socket origin(io, {asio::ip::address_v4::loopback(), 0});
    const std::array<std::uint8_t, 4> small{'P', 'I', 'N', 'G'};
#ifdef SIMULATE_UDP_ERRORS
    const auto blocked_exchange = [&](const udp::socket &destination, std::string_view domain = {}) {
        blocked_port = destination.local_endpoint().port();
        exchange(io, client, relay, origin, small, domain);
        require(!blocked_port, "UDP exchange did not exercise the selected blocked send");
    };
    blocked_exchange(origin);
    blocked_exchange(origin, "localhost");
    blocked_exchange(client);
#endif
    exchange(io, client, relay, origin, small);
    exchange(io, client, relay, origin, small, "localhost");
    exchange(io, client, relay, origin, small, "::ffff:127.0.0.1");
    exchange(io, client, relay, origin, {});
    std::vector<std::uint8_t> largest(65507 - 10, 0xa5);
    exchange(io, client, relay, origin, largest);

    udp::socket ipv6(io);
    asio::error_code ipv6_error;
    ipv6.open(udp::v6(), ipv6_error);
    if (!ipv6_error)
    {
        ipv6.bind({asio::ip::address_v6::loopback(), 0}, ipv6_error);
    }
    if (!ipv6_error)
    {
        exchange(io, client, relay, ipv6, small);
    }
    else
    {
        std::cout << "[SKIP] IPv6 UDP origin unavailable: " << ipv6_error.message() << '\n';
    }
}

void verify_ipv6_relay()
{
    asio::io_context io;
    tcp::acceptor capability(io);
    asio::error_code error;
    capability.open(tcp::v6(), error);
    if (!error)
    {
        capability.bind({asio::ip::address_v6::loopback(), 0}, error);
    }
    if (error)
    {
        std::cout << "[SKIP] IPv6 TCP listener unavailable: " << error.message() << '\n';
        return;
    }
    RunningProxy proxy(test_config(true));
    tcp::socket control(io);
    const auto relay = associate(io, control, proxy.config.socks5.port, {asio::ip::address_v6::any(), 0}, 0, true);
    require(relay.address() == asio::ip::address_v6::loopback(), "IPv6 relay advertised an incorrect address");
    udp::socket client(io, {asio::ip::address_v6::loopback(), 0});
    udp::socket ipv4_origin(io, {asio::ip::address_v4::loopback(), 0});
    udp::socket ipv6_origin(io, {asio::ip::address_v6::loopback(), 0});
    const std::array<std::uint8_t, 4> data{1, 2, 3, 4};
    exchange(io, client, relay, ipv4_origin, data);
    exchange(io, client, relay, ipv6_origin, data);
    exchange(io, client, relay, ipv4_origin, data, "localhost");
    exchange(io, client, relay, ipv6_origin, {});
    std::vector<std::uint8_t> largest(65507 - 22, 0x5a);
    exchange(io, client, relay, ipv6_origin, largest);
#ifdef SIMULATE_UDP_ERRORS
    tcp::socket single_stack(io);
    reject_ipv4_udp = true;
    const auto ipv6_relay = associate(io, single_stack, proxy.config.socks5.port,
                                      {asio::ip::address_v6::any(), 0}, 0, true);
    require(ipv4_rejected, "IPv4 UDP failure was not exercised");
    exchange(io, client, ipv6_relay, ipv6_origin, data);
    reject_ipv4_udp = false;
#endif
}

void verify_invalid_packets_and_pinning()
{
    RunningProxy proxy;
    asio::io_context io;
    tcp::socket control(io);
    const auto relay = associate(io, control, proxy.config.socks5.port);
    udp::socket client(io, {asio::ip::address_v4::loopback(), 0});
    udp::socket stranger(io, {asio::ip::address_v4::loopback(), 0});
    udp::socket origin(io, {asio::ip::address_v4::loopback(), 0});
    const std::array<std::uint8_t, 1> data{42};
    const auto valid = packet(origin.local_endpoint(), data);
    std::vector<std::vector<std::uint8_t>> invalid{{}, {0}, {0, 0, 0}, {0, 0, 0, 1},
        {0, 0, 0, 4, 0}, {0, 0, 0, 3, 0}, {0, 0, 0, 3, 4, 'a'}, {0, 0, 0, 0xff}};
    auto reserved = valid;
    reserved[0] = 1;
    invalid.push_back(reserved);
    reserved[0] = 0;
    reserved[1] = 1;
    invalid.push_back(reserved);
    auto fragmented = valid;
    fragmented[2] = 1;
    invalid.push_back(fragmented);
    fragmented[2] = 0x80;
    invalid.push_back(fragmented);
    auto invalid_domain = packet(origin.local_endpoint(), data, "localhost");
    invalid_domain[5] = 0;
    invalid.push_back(invalid_domain);
    invalid_domain[5] = 0x80;
    invalid.push_back(invalid_domain);
    auto zero_port = valid;
    zero_port[8] = 0;
    zero_port[9] = 0;
    invalid.push_back(zero_port);
    for (const auto &bad : invalid)
    {
        stranger.send_to(asio::buffer(bad), relay);
    }
    require(!receive(io, origin, 80ms), "Malformed datagram reached its target");
    udp::socket other_ip(io);
    asio::error_code other_ip_error;
    other_ip.open(udp::v4());
    other_ip.bind({asio::ip::make_address_v4("127.0.0.2"), client.local_endpoint().port()}, other_ip_error);
    if (!other_ip_error)
    {
        other_ip.send_to(asio::buffer(valid), relay);
        require(!receive(io, origin, 80ms), "A different source IP hijacked the association");
    }
    exchange(io, client, relay, origin, data);
    stranger.send_to(asio::buffer(valid), relay);
    require(!receive(io, origin, 80ms), "A different source port hijacked the association");
    exchange(io, client, relay, origin, data);

    tcp::socket fixed_control(io);
    const auto fixed_relay = associate(io, fixed_control, proxy.config.socks5.port, client.local_endpoint());
    stranger.send_to(asio::buffer(valid), fixed_relay);
    require(!receive(io, origin, 80ms), "Explicit client port was ignored");
    exchange(io, client, fixed_relay, origin, data);
    tcp::socket denied(io);
    associate(io, denied, proxy.config.socks5.port, {asio::ip::make_address("192.0.2.1"), 0}, 2);
}

void verify_isolation_and_reply_filter()
{
    RunningProxy proxy;
    asio::io_context io;
    tcp::socket first_control(io);
    tcp::socket second_control(io);
    const auto first_relay = associate(io, first_control, proxy.config.socks5.port);
    const auto second_relay = associate(io, second_control, proxy.config.socks5.port);
    require(first_relay != second_relay, "UDP associations share a relay endpoint");
    udp::socket first(io, {asio::ip::address_v4::loopback(), 0});
    udp::socket second(io, {asio::ip::address_v4::loopback(), 0});
    udp::socket origin(io, {asio::ip::address_v4::loopback(), 0});
    udp::socket stranger(io, {asio::ip::address_v4::loopback(), 0});
    const std::array<std::uint8_t, 1> a{1};
    const std::array<std::uint8_t, 1> b{2};
    const auto a_packet = packet(origin.local_endpoint(), a);
    const auto b_packet = packet(origin.local_endpoint(), b);
    first.send_to(asio::buffer(a_packet), first_relay);
    second.send_to(asio::buffer(b_packet), second_relay);
    const auto one = required_receive(io, origin);
    const auto two = required_receive(io, origin);
    require(one.source != two.source, "Associations share an outbound UDP endpoint");
    stranger.send_to(asio::buffer(a), one.source);
    stranger.send_to(asio::buffer(a), two.source);
    require(!receive(io, first, 80ms) && !receive(io, second, 80ms), "Unsolicited target reply was forwarded");
    origin.send_to(asio::buffer(one.data), one.source);
    origin.send_to(asio::buffer(two.data), two.source);
    require(required_receive(io, first).data == a_packet, "First association received another client's reply");
    require(required_receive(io, second).data == b_packet, "Second association received another client's reply");

    first.send_to(asio::buffer(a_packet), first_relay);
    const auto oversized_target = required_receive(io, origin);
    const std::vector<std::uint8_t> oversized(65507, 0);
    origin.send_to(asio::buffer(oversized), oversized_target.source);
    require(!receive(io, first, 80ms), "Reply exceeding SOCKS UDP datagram limit was forwarded");
    exchange(io, first, first_relay, origin, a);
}

void verify_target_eviction_and_expiry()
{
    auto config = test_config();
    config.udp_max_targets = 1;
    config.udp_target_timeout = 150ms;
    RunningProxy proxy(config);
    asio::io_context io;
    tcp::socket control(io);
    const auto relay = associate(io, control, proxy.config.socks5.port);
    udp::socket client(io, {asio::ip::address_v4::loopback(), 0});
    udp::socket old_target(io, {asio::ip::address_v4::loopback(), 0});
    udp::socket new_target(io, {asio::ip::address_v4::loopback(), 0});
    const std::array<std::uint8_t, 1> data{1};
    const auto old_packet = packet(old_target.local_endpoint(), data);
    const auto new_packet = packet(new_target.local_endpoint(), data);
    client.send_to(asio::buffer(old_packet), relay);
    const auto old_forwarded = required_receive(io, old_target);
    client.send_to(asio::buffer(new_packet), relay);
    const auto new_forwarded = required_receive(io, new_target);
    old_target.send_to(asio::buffer(data), old_forwarded.source);
    require(!receive(io, client, 60ms), "Evicted target remained authorized");
    new_target.send_to(asio::buffer(data), new_forwarded.source);
    required_receive(io, client);
    io.restart();
    asio::steady_timer expiry(io, 180ms);
    expiry.async_wait([](asio::error_code) {});
    io.run();
    new_target.send_to(asio::buffer(data), new_forwarded.source);
    require(!receive(io, client, 60ms), "Expired target remained authorized");
    exchange(io, client, relay, new_target, data);
}

void verify_control_lifetime_and_stop()
{
    RunningProxy proxy;
    asio::io_context io;
    tcp::socket control(io);
    const auto relay = associate(io, control, proxy.config.socks5.port);
    control.shutdown(tcp::socket::shutdown_send);
    udp::socket released(io);
    bool rebound = false;
    const auto deadline = std::chrono::steady_clock::now() + 2s;
    while (std::chrono::steady_clock::now() < deadline)
    {
        asio::error_code error;
        released.open(relay.protocol());
        released.bind(relay, error);
        if (!error)
        {
            rebound = true;
            break;
        }
        released.close();
        std::this_thread::sleep_for(1ms);
    }
    require(rebound, "TCP closure did not release UDP relay socket");
    tcp::socket active(io);
    const auto active_relay = associate(io, active, proxy.config.socks5.port);
    udp::socket client(io, {asio::ip::address_v4::loopback(), 0});
    udp::socket origin(io, {asio::ip::address_v4::loopback(), 0});
    const std::array<std::uint8_t, 1> payload{1};
    const auto request = packet(origin.local_endpoint(), payload);
    client.send_to(asio::buffer(request), active_relay);
    required_receive(io, origin);
    proxy.stop();
    udp::socket stopped(io, active_relay);
    std::array<std::uint8_t, 1> byte;
    asio::error_code error;
    active.read_some(asio::buffer(byte), error);
    require(error == asio::error::eof || error == asio::error::connection_reset,
            "Proxy stop did not close the UDP control connection");
}
}

int main()
{
    try
    {
        verify_datagrams();
        verify_ipv6_relay();
        verify_invalid_packets_and_pinning();
        verify_isolation_and_reply_filter();
        verify_target_eviction_and_expiry();
        verify_control_lifetime_and_stop();
        std::cout << "[PASS] SOCKS5 UDP forwarding, validation, isolation, limits and lifecycle\n";
        return 0;
    }
    catch (const std::exception &failure)
    {
        std::cerr << "[FAIL] " << failure.what() << '\n';
        return 1;
    }
}
