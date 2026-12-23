#include "proxy_fixture.h"
#include "message.h"
#include "platform.h"

#include <array>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <iostream>
#include <stdexcept>
#include <thread>
#if RELAYWEAVE_PLATFORM_LINUX
#include <sys/ioctl.h>
#endif

namespace
{
using namespace proxy_test;

struct TempFile
{
    ~TempFile()
    {
        std::error_code ignored;
        std::filesystem::remove(path, ignored);
    }

    std::filesystem::path path;
};

std::uint16_t unused_port()
{
    asio::io_context io;
    tcp::acceptor acceptor(io, tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    return acceptor.local_endpoint().port();
}

std::string read_all(tcp::socket &socket)
{
    std::string result;
    std::array<char, 4096> buffer{};
    for (;;)
    {
        asio::error_code error;
        const auto size = socket.read_some(asio::buffer(buffer), error);
        result.append(buffer.data(), size);
        if (error)
        {
            require(error == asio::error::eof || error == asio::error::connection_reset,
                    "Unexpected socket read error: " + error.message());
            return result;
        }
    }
}

void read_exact(tcp::socket &socket, void *data, std::size_t size)
{
    asio::read(socket, asio::buffer(data, size));
}

void verify_config()
{
    const auto directory = std::filesystem::temp_directory_path();
    const auto path = directory / ("relayweave_proxy_test_" + std::to_string(unused_port()) + ".json");
    const auto write_config = [&](const njson &value) {
        std::ofstream output(path);
        require(static_cast<bool>(output), "Could not create proxy configuration fixture");
        output << value.dump(2);
    };
    TempFile cleanup{path};

    njson value = {
        {"log", {{"debug_enable", false}}},
        {"proxy", {{"max_connections", 12}, {"handshake_timeout_ms", 750}, {"connect_timeout_ms", 900},
                   {"udp_max_targets", 64}, {"udp_target_timeout_ms", 12000}}},
        {"socks5", {{"address", "127.0.0.1"}, {"port", 11080}}},
        {"http", {{"address", "127.0.0.1"}, {"port", 11081}, {"max_header_bytes", 8192}}},
    };
    write_config(value);
    const auto parsed = load_proxy_config(path);
    require(parsed.max_connections == 12 && parsed.handshake_timeout == 750ms && parsed.connect_timeout == 900ms,
            "Proxy limits were not parsed");
    require(parsed.socks5.port == 11080 && parsed.http.port == 11081 && parsed.http.max_header_bytes == 8192,
            "Proxy listeners were not parsed");
    require(parsed.udp_max_targets == 64 && parsed.udp_target_timeout == 12s, "UDP target limits were not parsed");

    auto minimal = value;
    minimal["proxy"] = njson::object();
    minimal["http"].erase("max_header_bytes");
    write_config(minimal);
    const auto defaults = load_proxy_config(path);
    require(defaults.max_connections == 512 && defaults.handshake_timeout == 10s && defaults.connect_timeout == 10s,
            "Unexpected default proxy limits");
    require(defaults.udp_max_targets == 256 && defaults.udp_target_timeout == 60s &&
                defaults.http.max_header_bytes == 32768,
            "Unexpected default UDP or HTTP limits");

    const auto require_rejected = [&](njson candidate, std::string_view description) {
        write_config(candidate);
        bool rejected = false;
        try
        {
            static_cast<void>(load_proxy_config(path));
        }
        catch (const std::exception &)
        {
            rejected = true;
        }
        require(rejected, "Invalid proxy configuration was accepted: " + std::string(description));
    };
    auto invalid = value;
    invalid.erase("proxy");
    require_rejected(invalid, "missing proxy settings");
    invalid = value;
    invalid["unknown"] = true;
    require_rejected(std::move(invalid), "unknown root field");
    invalid = value;
    invalid["http"]["address"] = "localhost";
    require_rejected(std::move(invalid), "non-numeric listen address");
    invalid = value;
    invalid["http"]["port"] = 11080;
    require_rejected(std::move(invalid), "duplicate listen port");
    invalid = value;
    invalid["http"]["port"] = 11080;
    invalid["http"]["address"] = "0.0.0.0";
    require_rejected(invalid, "overlapping wildcard listener");
    invalid.erase("http");
    invalid.erase("socks5");
    require_rejected(invalid, "all listeners disabled");
    auto separate = value;
    separate["http"]["port"] = 11080;
    separate["http"]["address"] = "127.0.0.2";
    write_config(separate);
    require(load_proxy_config(path).http.port == 11080, "Distinct listener addresses cannot share a port");
    for (const bool http : {false, true})
    {
        auto single = value;
        single.erase(http ? "socks5" : "http");
        const auto port = unused_port();
        single[http ? "http" : "socks5"]["port"] = port;
        write_config(single);
        RunningProxy proxy(load_proxy_config(path));
        require(!(http ? proxy.config.socks5.port : proxy.config.http.port), "Omitted listener still enabled");
        asio::io_context io;
        tcp::socket client(io);
        client.connect({asio::ip::address_v4::loopback(), port});
        if (http)
        {
            asio::write(client, asio::buffer("bad\r\n\r\n", 7));
            require(read_all(client).starts_with("HTTP/1.1 400"), "HTTP-only listener failed");
        }
        else
        {
            const std::array<std::uint8_t, 3> greeting{5, 1, 2};
            asio::write(client, asio::buffer(greeting));
            require(read_all(client) == "\x05\xff", "SOCKS5-only listener failed");
        }
    }
    invalid = value;
    invalid["proxy"]["max_connections"] = 0;
    require_rejected(std::move(invalid), "zero connection limit");
    invalid = value;
    invalid["proxy"]["max_connections"] = 1001;
    require_rejected(std::move(invalid), "excessive connection limit");
    invalid = value;
    invalid["proxy"]["udp_max_targets"] = 0;
    require_rejected(std::move(invalid), "zero UDP target limit");
    invalid = value;
    invalid["proxy"]["udp_max_targets"] = 4097;
    require_rejected(std::move(invalid), "excessive UDP target limit");
    invalid = value;
    invalid["proxy"]["udp_target_timeout_ms"] = 0;
    require_rejected(std::move(invalid), "zero UDP target timeout");
    invalid = value;
    invalid["http"]["max_header_bytes"] = 100;
    require_rejected(std::move(invalid), "small HTTP header limit");
    invalid = value;
    invalid["log"]["debug_enable"] = "yes";
    require_rejected(std::move(invalid), "non-boolean log.debug_enable");
}

void verify_http_forward(RunningProxy &proxy)
{
    asio::io_context origin_io;
    tcp::acceptor origin(origin_io, tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto origin_port = origin.local_endpoint().port();
    std::promise<std::string> received_promise;
    auto received = received_promise.get_future();
    std::thread origin_thread([&]() {
        try
        {
            tcp::socket socket(origin_io);
            origin.accept(socket);
            std::string request;
            asio::read_until(socket, asio::dynamic_buffer(request), "\r\n\r\n");
            while (request.size() < request.find("\r\n\r\n") + 4 + 4)
            {
                std::array<char, 4> body{};
                const auto count = socket.read_some(asio::buffer(body));
                request.append(body.data(), count);
            }
            received_promise.set_value(request);
            const std::string response =
                "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nOK";
            asio::write(socket, asio::buffer(response));
        }
        catch (...)
        {
            received_promise.set_exception(std::current_exception());
        }
    });

    asio::io_context client_io;
    tcp::socket client(client_io);
    client.connect({asio::ip::address_v4::loopback(), proxy.config.http.port});
    const auto request = "POST http://127.0.0.1:" + std::to_string(origin_port) +
                         "/upload?x=1 HTTP/1.1\r\nHost: ignored.example\r\n"
                         "Proxy-Authorization: Basic secret\r\nProxy-Connection: keep-alive\r\n"
                         "Connection: keep-alive, X-Hop\r\nX-Hop: remove\r\n"
                         "Connection: X-Second-Hop\r\nX-Second-Hop: remove\r\n"
                         "Content-Length: 4\r\ncontent-length: 4\r\nX-Test: yes\r\n\r\nDATA";
    asio::write(client, asio::buffer(request));
    const auto response = read_all(client);
    origin_thread.join();
    const auto upstream_request = received.get();
    require(upstream_request.starts_with("POST /upload?x=1 HTTP/1.1\r\n"),
            "HTTP absolute URI was not rewritten to origin form");
    require(upstream_request.find("Host: 127.0.0.1:" + std::to_string(origin_port)) != std::string::npos,
            "HTTP Host header was not rewritten");
    require(upstream_request.find("Proxy-Authorization") == std::string::npos &&
                upstream_request.find("Proxy-Connection") == std::string::npos &&
                upstream_request.find("X-Hop") == std::string::npos &&
                upstream_request.find("X-Second-Hop") == std::string::npos,
            "Hop-by-hop HTTP headers leaked upstream");
    require(upstream_request.find("Connection: close") != std::string::npos && upstream_request.ends_with("DATA"),
            "HTTP body or close semantics were not forwarded");
    require(response.find("200 OK") != std::string::npos && response.ends_with("OK"),
            "HTTP response was not returned transparently");
}

void verify_http_origin_form(RunningProxy &proxy)
{
    asio::io_context origin_io;
    tcp::acceptor origin(origin_io, tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto origin_port = origin.local_endpoint().port();
    std::thread origin_thread([&]() {
        tcp::socket socket(origin_io);
        origin.accept(socket);
        std::string request;
        asio::read_until(socket, asio::dynamic_buffer(request), "\r\n\r\n");
        const std::string response = "HTTP/1.0 204 No Content\r\nConnection: close\r\n\r\n";
        asio::write(socket, asio::buffer(response));
    });

    asio::io_context client_io;
    tcp::socket client(client_io);
    client.connect({asio::ip::address_v4::loopback(), proxy.config.http.port});
    const auto request = "GET /health HTTP/1.0\r\nHost: 127.0.0.1:" + std::to_string(origin_port) + "\r\n\r\n";
    asio::write(client, asio::buffer(request));
    const auto response = read_all(client);
    origin_thread.join();
    require(response.find("204 No Content") != std::string::npos, "Origin-form HTTP request failed");
}

void verify_http_body_boundaries(RunningProxy &proxy)
{
    asio::io_context io;
    const auto local = asio::ip::address_v4::loopback();
    tcp::acceptor origin(io, {local, 0});
    const auto prefix = "POST / HTTP/1.1\r\nHost: 127.0.0.1:" + std::to_string(origin.local_endpoint().port()) + "\r\n";
    auto check = [&](std::string framing, std::string body) {
        tcp::socket client(io);
        client.connect({local, proxy.config.http.port});
        const auto request = prefix + framing + "\r\n" + body + "GET /next HTTP/1.1\r\nHost: other.test\r\n\r\n";
        asio::write(client, asio::buffer(request));
        auto upstream = origin.accept();
        const auto forwarded = read_all(upstream);
        const auto end = forwarded.find("\r\n\r\n");
        require(end != std::string::npos && forwarded.substr(end + 4) == body,
                "HTTP proxy forwarded bytes outside the first request");
        constexpr std::string_view response = "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n";
        asio::write(upstream, asio::buffer(response));
        upstream.close();
        require(read_all(client) == response, "HTTP response after upload did not drain");
    };
    check("", "");
    check("Content-Length: 4\r\n", "DATA");
    check("Content-Length: 65537\r\n", std::string(65537, 'x'));
    check("Transfer-Encoding: gzip, chunked\r\n", "0\r\n\r\n");
    check("Transfer-Encoding: chunked\r\n", "2;tag=abc\r\nAB\r\n3\r\nCDE\r\n0\r\nX-End: yes\r\n\r\n");
    check("Transfer-Encoding: chunked\r\n", "10000\r\n" + std::string(65536, 'x') + "\r\n0\r\n\r\n");

    std::string chunks;
    for (int i = 0; i < 2000; ++i)
    {
        chunks += "1\r\nx\r\n";
    }
    check("Transfer-Encoding: chunked\r\n", chunks + "0\r\nX-A: a\r\nX-B: b\r\n\r\n");

    for (const bool early : {true, false})
    {
        tcp::socket client(io);
        client.connect({local, proxy.config.http.port});
        const auto request = prefix + "Content-Length: 4\r\nExpect: 100-continue\r\n\r\n";
        asio::write(client, asio::buffer(request));
        auto upstream = origin.accept();
        std::string header;
        asio::read_until(upstream, asio::dynamic_buffer(header), "\r\n\r\n");
        if (!early)
        {
            constexpr std::string_view interim = "HTTP/1.1 100 Continue\r\n\r\n";
            asio::write(upstream, asio::buffer(interim));
            std::string received;
            asio::read_until(client, asio::dynamic_buffer(received), "\r\n\r\n");
            require(received == interim, "Proxy did not relay 100 Continue");
            asio::write(client, asio::buffer("DATA", 4));
            require(read_all(upstream) == "DATA", "Delayed body was not forwarded");
        }
        const std::string response = early ? "HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\n\r\n"
                                           : "HTTP/1.1 204 No Content\r\n\r\n";
        asio::write(upstream, asio::buffer(response));
        upstream.close();
        require(read_all(client) == response, "Response stalled waiting for the request body");
    }

    for (const auto malformed : {"2\r\nA", "invalid\r\n", "3\r\nABCx\r\n", "0\r\nContent-Length: 5\r\n\r\n"})
    {
        tcp::socket client(io);
        client.connect({local, proxy.config.http.port});
        const auto request = prefix + "Transfer-Encoding: chunked\r\n\r\n" + malformed;
        asio::write(client, asio::buffer(request));
        auto upstream = origin.accept();
        client.shutdown(tcp::socket::shutdown_send);
        require(read_all(client).starts_with("HTTP/1.1 400"), "Malformed chunk framing was accepted");
    }
}

void verify_http_connect(RunningProxy &proxy)
{
    asio::io_context origin_io;
    tcp::acceptor origin(origin_io, tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto origin_port = origin.local_endpoint().port();
    std::thread origin_thread([&]() {
        tcp::socket socket(origin_io);
        origin.accept(socket);
        std::array<char, 4> request{};
        read_exact(socket, request.data(), request.size());
        require(std::string_view(request.data(), request.size()) == "PING", "CONNECT prefetched data was lost");
        asio::write(socket, asio::buffer("PONG", 4));
    });

    asio::io_context client_io;
    tcp::socket client(client_io);
    client.connect({asio::ip::address_v4::loopback(), proxy.config.http.port});
    const auto request = "CONNECT 127.0.0.1:" + std::to_string(origin_port) +
                         " HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\nPING";
    asio::write(client, asio::buffer(request));
    std::string response;
    const auto header_size = asio::read_until(client, asio::dynamic_buffer(response), "\r\n\r\n");
    require(response.substr(0, header_size).find("200 Connection Established") != std::string::npos,
            "CONNECT did not return success");
    while (response.size() - header_size < 4)
    {
        std::array<char, 4> data{};
        const auto count = client.read_some(asio::buffer(data));
        response.append(data.data(), count);
    }
    require(response.substr(header_size, 4) == "PONG", "CONNECT response payload was not relayed");
    origin_thread.join();
}

void verify_http_errors(RunningProxy &proxy)
{
    asio::io_context io;
    for (const std::string_view request : {
             "GET relative HTTP/1.1\r\n\r\n",
             "GET http://example.test?query#fragment HTTP/1.1\r\nHost: example.test\r\n\r\n",
             "CONNECT [not-an-ipv6-address]:443 HTTP/1.1\r\nHost: ignored\r\n\r\n",
             "CONNECT [::1] HTTP/1.1\r\n\r\n",
             "CONNECT [::1]extra:443 HTTP/1.1\r\n\r\n",
             "CONNECT ::1:443 HTTP/1.1\r\n\r\n",
             "CONNECT 127.0.0.1:65536 HTTP/1.1\r\n\r\n",
             "POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: gzip\r\n\r\n",
             "GET /path#fragment HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
             "GET /path\tinvalid HTTP/1.1\r\nHost: 127.0.0.1\r\n\r\n",
             "POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 4\r\ncontent-length: 9\r\n\r\n",
             "POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: invalid\r\n\r\n",
             "POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 4\r\nTransfer-Encoding: chunked\r\n\r\n",
             "POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Length: 4\r\nConnection: Content-Length\r\n\r\n",
             "POST / HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\nConnection: Transfer-Encoding\r\n\r\n"})
    {
        tcp::socket client(io);
        client.connect({asio::ip::address_v4::loopback(), proxy.config.http.port});
        asio::write(client, asio::buffer(request));
        require(read_all(client).find("400 Bad Request") != std::string::npos,
                "Invalid HTTP target or framing was not rejected: " + std::string(request));
    }

    tcp::socket oversized(io);
    oversized.connect({asio::ip::address_v4::loopback(), proxy.config.http.port});
    std::string request = "GET / HTTP/1.1\r\nHost: example.test\r\nX-Large: ";
    request.resize(proxy.config.http.max_header_bytes, 'x');
    asio::write(oversized, asio::buffer(request));
    // Fill the header budget without leaving unread bytes that can reset the reply on Windows.
    oversized.shutdown(tcp::socket::shutdown_send);
    const auto oversized_response = read_all(oversized);
    require(oversized_response.find("431 Request Header Fields Too Large") != std::string::npos,
            "Oversized HTTP request did not return 431: " + oversized_response);

    const auto closed_port = unused_port();
    tcp::socket unavailable(io);
    unavailable.connect({asio::ip::address_v4::loopback(), proxy.config.http.port});
    const auto connect =
        "CONNECT 127.0.0.1:" + std::to_string(closed_port) + " HTTP/1.1\r\nHost: ignored\r\n\r\n";
    asio::write(unavailable, asio::buffer(connect));
    const auto unavailable_response = read_all(unavailable);
    require(unavailable_response.find("502 Bad Gateway") != std::string::npos ||
                unavailable_response.find("504 Gateway Timeout") != std::string::npos,
            "Unavailable HTTP upstream did not return 502 or 504");
}

void read_socks_success(tcp::socket &client)
{
    std::array<std::uint8_t, 4> header{};
    read_exact(client, header.data(), header.size());
    require(header[0] == 0x05 && header[1] == 0x00, "SOCKS5 CONNECT failed");
    std::size_t remaining = 0;
    if (header[3] == 0x01)
    {
        remaining = 4 + 2;
    }
    else if (header[3] == 0x04)
    {
        remaining = 16 + 2;
    }
    else
    {
        throw std::runtime_error("SOCKS5 success reply used an invalid address type");
    }
    std::vector<std::uint8_t> rest(remaining);
    read_exact(client, rest.data(), rest.size());
}

void verify_socks5(RunningProxy &proxy)
{
    asio::io_context origin_io;
    tcp::acceptor origin(origin_io, tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    const auto origin_port = origin.local_endpoint().port();
    std::thread origin_thread([&]() {
        tcp::socket socket(origin_io);
        origin.accept(socket);
        std::array<char, 4> request{};
        read_exact(socket, request.data(), request.size());
        require(std::string_view(request.data(), request.size()) == "PING", "SOCKS5 payload was corrupted");
        asio::write(socket, asio::buffer("PONG", 4));
    });

    asio::io_context client_io;
    tcp::socket client(client_io);
    client.connect({asio::ip::address_v4::loopback(), proxy.config.socks5.port});
    const std::array<std::uint8_t, 4> greeting{0x05, 0x02, 0x02, 0x00};
    asio::write(client, asio::buffer(greeting));
    std::array<std::uint8_t, 2> method{};
    read_exact(client, method.data(), method.size());
    require(method == std::array<std::uint8_t, 2>{0x05, 0x00}, "SOCKS5 no-auth method was not selected");

    constexpr std::string_view host = "127.0.0.1";
    std::vector<std::uint8_t> request{0x05, 0x01, 0x00, 0x03, static_cast<std::uint8_t>(host.size())};
    request.insert(request.end(), host.begin(), host.end());
    request.push_back(static_cast<std::uint8_t>(origin_port >> 8));
    request.push_back(static_cast<std::uint8_t>(origin_port));
    asio::write(client, asio::buffer(request));
    read_socks_success(client);
    asio::write(client, asio::buffer("PING", 4));
    std::array<char, 4> response{};
    read_exact(client, response.data(), response.size());
    require(std::string_view(response.data(), response.size()) == "PONG", "SOCKS5 response was not relayed");
    origin_thread.join();

    tcp::socket rejected(client_io);
    rejected.connect({asio::ip::address_v4::loopback(), proxy.config.socks5.port});
    const std::array<std::uint8_t, 3> password_only{0x05, 0x01, 0x02};
    asio::write(rejected, asio::buffer(password_only));
    read_exact(rejected, method.data(), method.size());
    require(method == std::array<std::uint8_t, 2>{0x05, 0xff}, "SOCKS5 authentication was not rejected");

    tcp::socket unsupported(client_io);
    unsupported.connect({asio::ip::address_v4::loopback(), proxy.config.socks5.port});
    const std::array<std::uint8_t, 3> no_auth{0x05, 0x01, 0x00};
    asio::write(unsupported, asio::buffer(no_auth));
    read_exact(unsupported, method.data(), method.size());
    const std::array<std::uint8_t, 10> bind{0x05, 0x02, 0x00, 0x01, 0, 0, 0, 0, 0, 1};
    asio::write(unsupported, asio::buffer(bind));
    std::array<std::uint8_t, 4> failure{};
    read_exact(unsupported, failure.data(), failure.size());
    require(failure[1] == 0x07, "SOCKS5 BIND was not rejected as unsupported");
}

void verify_socks_ip_address(RunningProxy &proxy, bool ipv6)
{
    asio::io_context origin_io;
    tcp::acceptor origin(origin_io);
    asio::error_code error;
    const auto address = ipv6 ? asio::ip::address(asio::ip::address_v6::loopback())
                              : asio::ip::address(asio::ip::address_v4::loopback());
    origin.open(ipv6 ? tcp::v6() : tcp::v4(), error);
    if (error && ipv6)
    {
        return;
    }
    require(!error, "Could not open IP address test listener: " + error.message());
    if (ipv6)
    {
        origin.set_option(asio::ip::v6_only(true));
    }
    origin.bind({address, 0}, error);
    if (error && ipv6)
    {
        return;
    }
    require(!error, "Could not bind IP address test listener: " + error.message());
    origin.listen();
    const auto origin_port = origin.local_endpoint().port();
    std::thread origin_thread([&]() {
        tcp::socket socket(origin_io);
        origin.accept(socket);
        std::array<char, 2> request{};
        read_exact(socket, request.data(), request.size());
        asio::write(socket, asio::buffer("OK", 2));
    });

    asio::io_context client_io;
    tcp::socket client(client_io);
    client.connect({asio::ip::address_v4::loopback(), proxy.config.socks5.port});
    constexpr std::array<std::uint8_t, 3> greeting{0x05, 0x01, 0x00};
    asio::write(client, asio::buffer(greeting));
    std::array<std::uint8_t, 2> method{};
    read_exact(client, method.data(), method.size());

    std::vector<std::uint8_t> request{0x05, 0x01, 0x00, static_cast<std::uint8_t>(ipv6 ? 0x04 : 0x01)};
    if (ipv6)
    {
        const auto bytes = asio::ip::address_v6::loopback().to_bytes();
        request.insert(request.end(), bytes.begin(), bytes.end());
    }
    else
    {
        const auto bytes = asio::ip::address_v4::loopback().to_bytes();
        request.insert(request.end(), bytes.begin(), bytes.end());
    }
    request.push_back(static_cast<std::uint8_t>(origin_port >> 8));
    request.push_back(static_cast<std::uint8_t>(origin_port));
    asio::write(client, asio::buffer(request));
    read_socks_success(client);
    asio::write(client, asio::buffer("IP", 2));
    std::array<char, 2> response{};
    read_exact(client, response.data(), response.size());
    require(std::string_view(response.data(), response.size()) == "OK",
            std::string("SOCKS5 ") + (ipv6 ? "IPv6" : "IPv4") + " CONNECT failed");
    origin_thread.join();
}

void verify_handshake_deadline()
{
    auto config = test_config();
    config.handshake_timeout = 250ms;
    RunningProxy proxy(config);
    asio::io_context io;
    tcp::socket client(io);
    client.connect({asio::ip::address_v4::loopback(), config.socks5.port});
    const std::array<std::uint8_t, 2> greeting{5, 1};
    asio::write(client, asio::buffer(greeting));
    std::this_thread::sleep_for(150ms);
    asio::write(client, asio::buffer("\0", 1));
    std::array<char, 2> method;
    read_exact(client, method.data(), method.size());
    std::this_thread::sleep_for(150ms);
    // A fresh timeout per field would still accept the BIND request and send a reply.
    const std::array<std::uint8_t, 4> request{5, 2, 0, 1};
    asio::error_code ignored;
    asio::write(client, asio::buffer(request), ignored);
    require(read_all(client).empty(), "SOCKS5 handshake renewed its deadline");
}

void verify_capacity_and_timeout()
{
    auto config = test_config();
    config.max_connections = 1;
    config.handshake_timeout = 200ms;
    RunningProxy proxy(config);
    asio::io_context io;
    tcp::socket first(io);
    first.connect({asio::ip::address_v4::loopback(), config.http.port});
    std::this_thread::sleep_for(25ms);
    tcp::socket excess(io);
    excess.connect({asio::ip::address_v4::loopback(), config.socks5.port});
    std::array<char, 1> byte{};
    asio::error_code error;
    excess.read_some(asio::buffer(byte), error);
    require(error && error != asio::error::would_block, "Proxy connection capacity was not enforced");

    require(read_all(first).find("408 Request Timeout") != std::string::npos,
            "Incomplete HTTP handshake did not return 408");
}

void verify_session_removal()
{
    auto config = test_config();
    config.max_connections = 3;
    RunningProxy proxy(config);
    asio::io_context io;
    auto start = [&]() {
        tcp::socket socket(io);
        socket.connect({asio::ip::address_v4::loopback(), config.socks5.port});
        const std::array<std::uint8_t, 3> greeting{5, 1, 0};
        asio::write(socket, asio::buffer(greeting));
        std::array<std::uint8_t, 2> method;
        read_exact(socket, method.data(), method.size());
        require(method == std::array<std::uint8_t, 2>{5, 0}, "Session capacity not restored");
        return socket;
    };
    auto finish = [](tcp::socket &socket) {
        socket.shutdown(tcp::socket::shutdown_send);
        require(read_all(socket).empty(), "Unexpected response on incomplete SOCKS5 command");
    };
    auto first = start();
    auto middle = start();
    auto last = start();
    finish(middle); // Moves last to the vacated slot.
    auto replacement = start();
    finish(last);
    finish(first);
    finish(replacement);
}

void verify_stop_with_queued_accept()
{
    for (const bool http : {false, true})
    {
        asio::io_context io;
        const auto config = test_config();
        ProxyServer server(io, config);
        server.start();
        tcp::socket client(io);
        client.connect({asio::ip::address_v4::loopback(), http ? config.http.port : config.socks5.port});
        // accept succeeds immediately when its queued loop starts; stop runs before its completion.
        asio::post(io, [&] { server.stop(); });
        io.run_for(100ms);
        require(io.stopped(), "Stop admitted a queued successful accept and left its handshake running");
        require(read_all(client).empty(), "Stopped listener sent a proxy response");
    }
}

#if RELAYWEAVE_PLATFORM_LINUX
void verify_early_response(RunningProxy &proxy)
{
    asio::io_context io;
    const auto local = asio::ip::address_v4::loopback();
    tcp::acceptor origin(io, {local, 0});
    const auto request = "POST / HTTP/1.1\r\nHost: 127.0.0.1:" + std::to_string(origin.local_endpoint().port()) +
                         "\r\nContent-Length: 4194304\r\n\r\n";
    const auto response = "HTTP/1.1 413 Content Too Large\r\nContent-Length: 65536\r\n\r\n" + std::string(65536, 'R');
    for (const bool reset : {false, true})
    {
        tcp::socket client(io);
        client.connect({local, proxy.config.http.port});
        asio::write(client, asio::buffer(request));
        auto upstream = origin.accept();
        std::jthread writer([&] {
            asio::error_code error;
            std::array<char, 32768> data{};
            for (int i = 0; i < 128 && !error; ++i)
            {
                asio::write(client, asio::buffer(data), error);
            }
        });
        std::array<char, 4096> prefix;
        read_exact(upstream, prefix.data(), prefix.size());
        asio::write(upstream, asio::buffer(response));
        if (reset)
        {
            // RST discards unacknowledged bytes even without a proxy.
            int pending = 1;
            const auto limit = std::chrono::steady_clock::now() + 1s;
            while (pending && std::chrono::steady_clock::now() < limit)
            {
                require(::ioctl(upstream.native_handle(), TIOCOUTQ, &pending) == 0, "Cannot check TCP send queue");
                std::this_thread::yield();
            }
            require(!pending, "Origin response was not acknowledged");
            upstream.set_option(asio::socket_base::linger(true, 0));
            upstream.close();
        }
        else
        {
            upstream.shutdown(tcp::socket::shutdown_send);
            read_all(upstream);
        }
        require(read_all(client) == response, "Proxy truncated an early 413 during upload");
    }
}

void verify_connect_timeout()
{
    asio::io_context io;
    tcp::acceptor origin(io, {asio::ip::address_v4::loopback(), 0});
    // Linux permits one queued connection with backlog zero; leave it full without accepting.
    origin.listen(0);
    const auto endpoint = origin.local_endpoint();
    tcp::socket queued(io);
    queued.connect(endpoint);

    auto config = test_config();
    config.connect_timeout = 50ms;
    RunningProxy proxy(config);
    tcp::socket http(io);
    http.connect({asio::ip::address_v4::loopback(), config.http.port});
    const auto request = "CONNECT 127.0.0.1:" + std::to_string(endpoint.port()) + " HTTP/1.1\r\n\r\n";
    asio::write(http, asio::buffer(request));
    require(read_all(http).find("504 Gateway Timeout") != std::string::npos,
            "HTTP upstream connection timeout did not return 504");

    tcp::socket socks(io);
    socks.connect({asio::ip::address_v4::loopback(), config.socks5.port});
    constexpr std::array<std::uint8_t, 3> greeting{0x05, 0x01, 0x00};
    asio::write(socks, asio::buffer(greeting));
    std::array<std::uint8_t, 2> method{};
    read_exact(socks, method.data(), method.size());
    const std::array<std::uint8_t, 10> connect{0x05, 0x01, 0x00, 0x01, 127, 0, 0, 1,
                                             static_cast<std::uint8_t>(endpoint.port() >> 8),
                                             static_cast<std::uint8_t>(endpoint.port())};
    asio::write(socks, asio::buffer(connect));
    const auto response = read_all(socks);
    require(response.size() == 10 && static_cast<std::uint8_t>(response[1]) == 0x04,
            "SOCKS5 upstream connection timeout did not return host unreachable");
}
#endif

void verify_listener_rollback()
{
    asio::io_context io;
    auto config = test_config();
    tcp::acceptor occupied(io);
    occupied.open(tcp::v4());
#if RELAYWEAVE_PLATFORM_WINDOWS
    // SO_REUSEADDR can share an occupied port on Windows; make the fixture exclusive before bind.
    const BOOL exclusive = TRUE;
    require(::setsockopt(occupied.native_handle(), SOL_SOCKET, SO_EXCLUSIVEADDRUSE,
                         reinterpret_cast<const char *>(&exclusive), sizeof(exclusive)) == 0,
            "Could not reserve an exclusive HTTP port for the rollback test");
#endif
    occupied.bind({asio::ip::address_v4::loopback(), config.http.port});
    occupied.listen();
    ProxyServer server(io, config);
    bool failed = false;
    try
    {
        server.start();
    }
    catch (const std::exception &)
    {
        failed = true;
    }
    require(failed, "Proxy unexpectedly started with an occupied HTTP port");
    tcp::acceptor socks_probe(io, {asio::ip::address_v4::loopback(), config.socks5.port});
}

} // namespace

int main()
{
    try
    {
        verify_config();
        verify_listener_rollback();
        verify_stop_with_queued_accept();
#if RELAYWEAVE_PLATFORM_LINUX
        verify_connect_timeout();
#endif
        RunningProxy proxy;
        verify_http_forward(proxy);
        verify_http_origin_form(proxy);
        verify_http_connect(proxy);
        verify_http_body_boundaries(proxy);
#if RELAYWEAVE_PLATFORM_LINUX
        verify_early_response(proxy);
#endif
        verify_http_errors(proxy);
        verify_socks5(proxy);
        verify_socks_ip_address(proxy, false);
        verify_socks_ip_address(proxy, true);
        verify_capacity_and_timeout();
        verify_session_removal();
        verify_handshake_deadline();
        std::cout << "[PASS] Proxy configuration, HTTP, CONNECT, SOCKS5, and lifecycle\n";
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return 1;
    }
}
