#pragma once

#include "asio.hpp"
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

struct ProxyTarget
{
    asio::ip::address address;
    std::string domain; // Empty for numeric targets, including those written as text.
    std::uint16_t port = 0;

    void set_host(std::string_view host)
    {
        asio::error_code error;
        address = asio::ip::make_address(host, error);
        domain = error ? std::string(host) : std::string{};
    }

    std::string host() const
    {
        return domain.empty() ? address.to_string() : domain;
    }
};

using ProxyDeadline = std::chrono::steady_clock::time_point;

struct HttpRequest
{
    explicit HttpRequest(std::size_t limit) : input(limit) {}
    asio::streambuf input;
    std::string outbound_header;
    std::uint64_t content_length = 0;
    bool chunked = false;
};

struct ProxyRequest
{
    enum class Mode { Tunnel, HttpForward, UdpAssociate };
    Mode mode = Mode::Tunnel;
    ProxyTarget target;
    std::unique_ptr<HttpRequest> http;
};
