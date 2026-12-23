#ifndef RELAYWEAVE_TEST_UDP_FIXTURE_H
#define RELAYWEAVE_TEST_UDP_FIXTURE_H

#include "proxy_fixture.h"
#include <array>
#include <future>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

namespace proxy_test
{
using udp = asio::ip::udp;

inline void read_exact(asio::io_context &io, tcp::socket &socket, std::span<std::uint8_t> buffer)
{
    io.restart();
    auto result = asio::async_read(socket, asio::buffer(buffer.data(), buffer.size()),
                                  asio::cancel_after(2s, asio::use_future));
    io.run();
    result.get();
}

inline std::vector<std::uint8_t> address_bytes(const udp::endpoint &endpoint, std::string_view domain = {})
{
    std::vector<std::uint8_t> result;
    if (!domain.empty())
    {
        result.push_back(3);
        result.push_back(static_cast<std::uint8_t>(domain.size()));
        result.insert(result.end(), domain.begin(), domain.end());
    }
    else if (endpoint.address().is_v4())
    {
        result.push_back(1);
        const auto bytes = endpoint.address().to_v4().to_bytes();
        result.insert(result.end(), bytes.begin(), bytes.end());
    }
    else
    {
        result.push_back(4);
        const auto bytes = endpoint.address().to_v6().to_bytes();
        result.insert(result.end(), bytes.begin(), bytes.end());
    }
    result.push_back(static_cast<std::uint8_t>(endpoint.port() >> 8));
    result.push_back(static_cast<std::uint8_t>(endpoint.port()));
    return result;
}

inline udp::endpoint associate(asio::io_context &io, tcp::socket &control, std::uint16_t port,
                               udp::endpoint expected = udp::endpoint(asio::ip::address_v4::any(), 0),
                               std::uint8_t expected_reply = 0, bool ipv6 = false)
{
    const asio::ip::address peer_address = ipv6 ? asio::ip::address(asio::ip::address_v6::loopback())
                                               : asio::ip::address(asio::ip::address_v4::loopback());
    control.connect({peer_address, port});
    constexpr std::array<std::uint8_t, 3> greeting{5, 1, 0};
    asio::write(control, asio::buffer(greeting));
    std::array<std::uint8_t, 2> method;
    read_exact(io, control, method);
    require(method == std::array<std::uint8_t, 2>{5, 0}, "No-auth negotiation failed");
    std::vector<std::uint8_t> request{5, 3, 0};
    const auto address = address_bytes(expected);
    request.insert(request.end(), address.begin(), address.end());
    asio::write(control, asio::buffer(request));
    std::array<std::uint8_t, 4> header;
    read_exact(io, control, header);
    require(header[0] == 5 && header[1] == expected_reply && header[2] == 0, "Unexpected UDP ASSOCIATE reply");
    asio::ip::address bound;
    if (header[3] == 1)
    {
        asio::ip::address_v4::bytes_type bytes;
        read_exact(io, control, bytes);
        bound = asio::ip::address_v4(bytes);
    }
    else
    {
        require(header[3] == 4, "Invalid UDP relay address type");
        asio::ip::address_v6::bytes_type bytes;
        read_exact(io, control, bytes);
        bound = asio::ip::address_v6(bytes);
    }
    std::array<std::uint8_t, 2> bound_port;
    read_exact(io, control, bound_port);
    const auto result_port = static_cast<std::uint16_t>((static_cast<unsigned int>(bound_port[0]) << 8) | bound_port[1]);
    if (expected_reply == 0)
    {
        require(!bound.is_unspecified() && result_port != 0, "Proxy advertised an unusable UDP relay");
    }
    return {bound, result_port};
}

struct Received
{
    std::vector<std::uint8_t> data;
    udp::endpoint source;
};

inline std::optional<Received> receive(asio::io_context &io, udp::socket &socket, std::chrono::milliseconds timeout = 2s)
{
    io.restart();
    Received result;
    result.data.resize(65536);
    auto completed = socket.async_receive_from(asio::buffer(result.data), result.source,
                                               asio::cancel_after(timeout, asio::use_future));
    io.run();
    try
    {
        result.data.resize(completed.get());
        return result;
    }
    catch (const asio::system_error &failure)
    {
        if (failure.code() == asio::error::operation_aborted)
        {
            return std::nullopt;
        }
        throw;
    }
}

inline Received required_receive(asio::io_context &io, udp::socket &socket)
{
    auto received = receive(io, socket);
    require(received.has_value(), "UDP receive timed out");
    return std::move(*received);
}

inline std::vector<std::uint8_t> packet(const udp::endpoint &target, std::span<const std::uint8_t> payload,
                                       std::string_view domain = {})
{
    std::vector<std::uint8_t> result{0, 0, 0};
    const auto address = address_bytes(target, domain);
    result.insert(result.end(), address.begin(), address.end());
    result.insert(result.end(), payload.begin(), payload.end());
    return result;
}

} // namespace proxy_test

#endif
