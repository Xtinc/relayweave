#include "socks5.h"
#include <algorithm>

namespace socks5
{
using tcp = asio::ip::tcp;

Header encode(const asio::ip::address &address, std::uint16_t port)
{
    Header result;
    auto append = [&](std::uint8_t type, const auto &bytes) {
        result.bytes[3] = type;
        std::copy(bytes.begin(), bytes.end(), result.bytes.begin() + 4);
        result.size = 4 + bytes.size();
    };
    if (address.is_v4())
    {
        append(1, address.to_v4().to_bytes());
    }
    else
    {
        append(4, address.to_v6().to_bytes());
    }
    result.bytes[result.size++] = static_cast<std::uint8_t>(port >> 8);
    result.bytes[result.size++] = static_cast<std::uint8_t>(port);
    return result;
}

static std::size_t address_size(std::uint8_t type, std::uint8_t length)
{
    switch (type)
    {
    case 1: return 4;
    case 4: return 16;
    case 3: return length ? 1 + length : 0;
    default: return 0;
    }
}

std::optional<ProxyTarget> decode(std::span<const std::uint8_t> &data)
{
    if (data.size() < 2)
    {
        return std::nullopt;
    }
    const auto size = address_size(data[0], data[1]);
    if (!size || data.size() < size + 3)
    {
        return std::nullopt;
    }
    ProxyTarget result;
    if (data[0] == 3)
    {
        const auto name = data.subspan(2, data[1]);
        if (std::ranges::any_of(name, [](std::uint8_t ch) { return ch <= 0x20 || ch >= 0x7f; }))
        {
            return std::nullopt;
        }
        result.set_host({reinterpret_cast<const char *>(name.data()), name.size()});
    }
    else if (data[0] == 1)
    {
        asio::ip::address_v4::bytes_type bytes;
        std::copy_n(data.begin() + 1, bytes.size(), bytes.begin());
        result.address = asio::ip::address_v4(bytes);
    }
    else
    {
        asio::ip::address_v6::bytes_type bytes;
        std::copy_n(data.begin() + 1, bytes.size(), bytes.begin());
        result.address = asio::ip::address_v6(bytes);
    }
    result.port = static_cast<std::uint16_t>((data[size + 1] << 8) | data[size + 2]);
    data = data.subspan(size + 3);
    return result;
}

std::uint8_t reply_for(const asio::error_code &error)
{
    if (error == asio::error::network_unreachable)
    {
        return 0x03;
    }
    if (error == asio::error::host_unreachable || error == asio::error::host_not_found ||
        error == asio::error::host_not_found_try_again || error == asio::error::timed_out)
    {
        return 0x04;
    }
    if (error == asio::error::connection_refused)
    {
        return 0x05;
    }
    return 0x01;
}

asio::awaitable<bool> reply(tcp::socket &client, std::uint8_t code, ProxyDeadline deadline, tcp::endpoint bound)
{
    auto header = encode(bound.address(), bound.port());
    header.bytes[0] = 5;
    header.bytes[1] = code;
    const auto [error, sent] = co_await asio::async_write(client, asio::buffer(header.bytes.data(), header.size),
                                                        asio::cancel_at(deadline, asio::as_tuple(asio::use_awaitable)));
    co_return !error;
}

asio::awaitable<std::optional<ProxyRequest>> negotiate(tcp::socket &client,
                                                       ProxyDeadline deadline)
{
    const auto token = asio::cancel_at(deadline, asio::use_awaitable);
    std::array<std::uint8_t, 2> greeting;
    co_await asio::async_read(client, asio::buffer(greeting), token);
    if (greeting[0] != 5 || greeting[1] == 0)
    {
        co_return std::nullopt;
    }
    // Reuse the methods buffer for ATYP, optional name length, address and port.
    std::array<std::uint8_t, 1 + 1 + 255 + 2> data;
    co_await asio::async_read(client, asio::buffer(data.data(), greeting[1]), token);
    const auto methods = std::span(data).first(greeting[1]);
    const bool accepted = std::ranges::find(methods, 0) != methods.end();
    const std::array<std::uint8_t, 2> selection{5, static_cast<std::uint8_t>(accepted ? 0 : 0xff)};
    co_await asio::async_write(client, asio::buffer(selection), token);
    if (!accepted)
    {
        co_return std::nullopt;
    }
    std::array<std::uint8_t, 4> command;
    co_await asio::async_read(client, asio::buffer(command), token);
    if (command[0] != 5 || command[2] != 0)
    {
        co_return std::nullopt;
    }
    if (command[1] != 1 && command[1] != 3)
    {
        co_await reply(client, 7, deadline);
        co_return std::nullopt;
    }
    data[0] = command[3];
    data[1] = 0;
    std::size_t used = 1;
    if (data[0] == 3)
    {
        co_await asio::async_read(client, asio::buffer(data.data() + 1, 1), token);
        ++used;
    }
    const auto size = address_size(data[0], data[1]);
    if (!size)
    {
        co_await reply(client, 8, deadline);
        co_return std::nullopt;
    }
    co_await asio::async_read(client, asio::buffer(data.data() + used, size + 3 - used), token);
    std::span<const std::uint8_t> input(data.data(), size + 3);
    auto target = decode(input);
    if (!target || (command[1] == 1 && !target->port))
    {
        co_await reply(client, target ? 1 : 8, deadline);
        co_return std::nullopt;
    }
    ProxyRequest result;
    result.target = std::move(*target);
    if (command[1] == 3)
    {
        result.mode = ProxyRequest::Mode::UdpAssociate;
    }
    co_return result;
}
} // namespace socks5
