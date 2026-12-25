#ifndef RELAYWEAVE_PROXY_REQUEST_H
#define RELAYWEAVE_PROXY_REQUEST_H

#include "asio.hpp"
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

/** @brief Store a numeric address or a name requiring resolution, plus the requested port. */
struct ProxyTarget
{
    asio::ip::address address;
    std::string domain;
    std::uint16_t port = 0;

    /**
     * @brief Parse an IP literal or retain a copy of the host for DNS.
     * @param host Unbracketed host without a port.
     */
    void set_host(std::string_view host)
    {
        asio::error_code error;
        address = asio::ip::make_address(host, error);
        domain = error ? std::string(host) : std::string{};
    }

    /**
     * @brief Format the target host for diagnostics.
     * @return Domain name or numeric address without a port.
     */
    std::string host() const
    {
        return domain.empty() ? address.to_string() : domain;
    }
};

using ProxyDeadline = std::chrono::steady_clock::time_point;

/** @brief Own the bounded input buffer, rewritten header and body framing of one HTTP request. */
struct HttpRequest
{
    /**
     * @brief Create an empty parser buffer.
     * @param limit Maximum buffered bytes from the HTTP listener configuration.
     */
    explicit HttpRequest(std::size_t limit) : input(limit) {}
    asio::streambuf input;
    std::string outbound_header;
    std::uint64_t content_length = 0;
    bool chunked = false;
};

/** @brief Transfer a negotiated target and any HTTP read-ahead to the session. */
struct ProxyRequest
{
    enum class Mode { Tunnel, HttpForward, UdpAssociate };
    Mode mode = Mode::Tunnel;
    ProxyTarget target;
    std::unique_ptr<HttpRequest> http;
};

#endif
