#include "http_proxy.h"
#include "tls_channel.h"
#include "xfr_channel.h"
#include <algorithm>
#include <cctype>
#include <charconv>

namespace http_proxy
{
namespace
{
using tcp = asio::ip::tcp;

struct BadRequest : std::runtime_error
{
    using std::runtime_error::runtime_error;
};

bool ascii_iequal(std::string_view left, std::string_view right)
{
    return left.size() == right.size() && std::ranges::equal(left, right, [](unsigned char a, unsigned char b) {
               return std::tolower(a) == std::tolower(b);
           });
}

bool ascii_istarts_with(std::string_view value, std::string_view prefix)
{
    return value.size() >= prefix.size() && ascii_iequal(value.substr(0, prefix.size()), prefix);
}

std::string_view trim_ows(std::string_view value)
{
    while (!value.empty() && (value.front() == ' ' || value.front() == '\t'))
    {
        value.remove_prefix(1);
    }
    while (!value.empty() && (value.back() == ' ' || value.back() == '\t'))
    {
        value.remove_suffix(1);
    }
    return value;
}

bool valid_token(std::string_view value)
{
    constexpr std::string_view punctuation = "!#$%&'*+-.^_`|~";
    return !value.empty() && std::ranges::all_of(value, [punctuation](unsigned char ch) {
        return std::isalnum(ch) || punctuation.find(static_cast<char>(ch)) != std::string_view::npos;
    });
}

bool invalid_field_char(unsigned char ch)
{
    return (ch < 0x20 && ch != '\t') || ch == 0x7f;
}

bool rewritten_field(std::string_view name)
{
    return ascii_iequal(name, "Host") || ascii_iequal(name, "Connection") || ascii_iequal(name, "Content-Length") ||
           ascii_iequal(name, "Proxy-Connection") || ascii_iequal(name, "Proxy-Authorization");
}

std::uint64_t parse_number(std::string_view text, int base = 10)
{
    std::uint64_t number;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), number, base);
    if (error != std::errc{} || end != text.data() + text.size())
    {
        throw BadRequest("invalid numeric field");
    }
    return number;
}

ProxyTarget parse_authority(std::string_view authority, bool connect)
{
    if (authority.empty() || authority.find('@') != std::string_view::npos)
    {
        throw BadRequest("invalid target authority");
    }
    const bool bracketed = authority.front() == '[';
    auto host = authority;
    auto port = authority.find(':');
    if (bracketed)
    {
        const auto close = authority.find(']');
        if (close == std::string_view::npos)
        {
            throw BadRequest("invalid IPv6 authority");
        }
        host = authority.substr(1, close - 1);
        port = close + 1 == authority.size() ? std::string_view::npos : close + 1;
    }
    else
    {
        host = authority.substr(0, port);
    }
    if (host.empty() || std::ranges::any_of(host, [](unsigned char ch) {
            return ch <= 0x20 || ch == 0x7f || ch == '/' || ch == '?' || ch == '#';
        }))
    {
        throw BadRequest("invalid target host");
    }

    ProxyTarget target;
    target.set_host(host);
    if (bracketed && !target.address.is_v6())
    {
        throw BadRequest("invalid IPv6 authority");
    }
    if (port == std::string_view::npos)
    {
        if (connect)
        {
            throw BadRequest("target port is required");
        }
        target.port = 80;
    }
    else
    {
        if (authority[port] != ':')
        {
            throw BadRequest("invalid authority suffix");
        }
        const auto number = parse_number(authority.substr(port + 1));
        if (number == 0 || number > 65535)
        {
            throw BadRequest("invalid target port");
        }
        target.port = static_cast<std::uint16_t>(number);
    }
    return target;
}

ProxyRequest parse_http_request(std::string_view header, HttpRequest &request)
{
    const auto request_end = header.find("\r\n");
    if (request_end == std::string_view::npos)
    {
        throw BadRequest("missing HTTP request line");
    }
    const auto request_line = header.substr(0, request_end);
    const auto first_space = request_line.find(' ');
    const auto second_space =
        first_space == std::string_view::npos ? std::string_view::npos : request_line.find(' ', first_space + 1);
    if (first_space == std::string_view::npos || second_space == std::string_view::npos ||
        request_line.find(' ', second_space + 1) != std::string_view::npos)
    {
        throw BadRequest("invalid HTTP request line");
    }

    const auto method = request_line.substr(0, first_space);
    const auto target = request_line.substr(first_space + 1, second_space - first_space - 1);
    const auto version = request_line.substr(second_space + 1);
    if (!valid_token(method) || target.empty() || (version != "HTTP/1.0" && version != "HTTP/1.1"))
    {
        throw BadRequest("unsupported HTTP request line");
    }
    if (target.find('#') != std::string_view::npos ||
        std::ranges::any_of(target, [](unsigned char ch) { return ch <= 0x20 || ch == 0x7f; }))
    {
        throw BadRequest("invalid HTTP request target");
    }

    std::vector<std::pair<std::string_view, std::string_view>> headers;
    std::vector<std::string_view> connection_options;
    std::optional<std::string_view> host_header;
    std::optional<std::uint64_t> content_length;
    bool transfer_encoding = false;
    bool chunked = false;
    std::size_t cursor = request_end + 2;
    while (cursor < header.size())
    {
        const auto line_end = header.find("\r\n", cursor);
        if (line_end == std::string_view::npos)
        {
            throw BadRequest("invalid HTTP header termination");
        }
        if (line_end == cursor)
        {
            cursor += 2;
            break;
        }
        const auto line = header.substr(cursor, line_end - cursor);
        if (line.front() == ' ' || line.front() == '\t')
        {
            throw BadRequest("obsolete folded HTTP headers are not supported");
        }
        const auto colon = line.find(':');
        if (colon == std::string_view::npos || !valid_token(line.substr(0, colon)))
        {
            throw BadRequest("invalid HTTP header");
        }
        const auto name = line.substr(0, colon);
        const auto value = trim_ows(line.substr(colon + 1));
        if (std::ranges::any_of(value, invalid_field_char))
        {
            throw BadRequest("invalid HTTP header value");
        }
        if (ascii_iequal(name, "Host"))
        {
            if (host_header && *host_header != value)
            {
                throw BadRequest("conflicting Host headers");
            }
            host_header = value;
        }
        else if (ascii_iequal(name, "Content-Length"))
        {
            const auto length = parse_number(value);
            if (content_length && *content_length != length)
            {
                throw BadRequest("conflicting Content-Length");
            }
            content_length = length;
        }
        else if (const bool coding = ascii_iequal(name, "Transfer-Encoding"); coding || ascii_iequal(name, "Connection"))
        {
            auto remaining = value;
            for (;;)
            {
                const auto comma = remaining.find(',');
                const auto token = trim_ows(remaining.substr(0, comma));
                if (coding)
                {
                    if (version != "HTTP/1.1" || chunked || !valid_token(token))
                    {
                        throw BadRequest("invalid Transfer-Encoding");
                    }
                    transfer_encoding = true;
                    chunked = ascii_iequal(token, "chunked");
                }
                else if (!token.empty())
                {
                    if (ascii_iequal(token, "Content-Length") || ascii_iequal(token, "Transfer-Encoding"))
                    {
                        throw BadRequest("Connection cannot remove HTTP body framing");
                    }
                    connection_options.push_back(token);
                }
                if (comma == std::string_view::npos)
                {
                    break;
                }
                remaining.remove_prefix(comma + 1);
            }
        }
        headers.emplace_back(name, value);
        cursor = line_end + 2;
    }
    if (cursor != header.size())
    {
        throw BadRequest("invalid HTTP header block");
    }
    if (transfer_encoding && !chunked)
    {
        throw BadRequest("final transfer coding must be chunked");
    }
    if (content_length && transfer_encoding)
    {
        throw BadRequest("Content-Length and Transfer-Encoding cannot be combined");
    }

    ProxyRequest result;
    if (method == "CONNECT")
    {
        result.target = parse_authority(target, true);
        return result;
    }

    result.mode = ProxyRequest::Mode::HttpForward;
    request.content_length = content_length.value_or(0);
    request.chunked = chunked;
    std::string_view authority;
    auto path = target;
    if (ascii_istarts_with(target, "http://"))
    {
        const auto remainder = target.substr(7);
        authority = remainder.substr(0, remainder.find_first_of("/?"));
        path = remainder.substr(authority.size());
    }
    else
    {
        if ((target.front() != '/' && target != "*") || !host_header)
        {
            throw BadRequest("HTTP proxy requests require an absolute URI or Host header");
        }
        authority = *host_header;
    }
    result.target = parse_authority(authority, false);

    auto &out = request.outbound_header;
    out.reserve(header.size() + 32);
    out.append(method).append(" ");
    if (path.empty() || path.front() == '?')
    {
        out += '/';
    }
    out.append(path).append(" ").append(version).append("\r\nHost: ").append(authority).append("\r\n");
    if (content_length)
    {
        out += "Content-Length: " + std::to_string(*content_length) + "\r\n";
    }
    for (const auto &[name, value] : headers)
    {
        if (!rewritten_field(name) &&
            std::ranges::none_of(connection_options, [name](auto option) { return ascii_iequal(name, option); }))
        {
            out.append(name).append(": ").append(value).append("\r\n");
        }
    }
    out += "Connection: close\r\n\r\n";
    return result;
}

std::string http_reason(unsigned int status)
{
    switch (status)
    {
    case 400:
        return "Bad Request";
    case 408:
        return "Request Timeout";
    case 431:
        return "Request Header Fields Too Large";
    case 502:
        return "Bad Gateway";
    case 504:
        return "Gateway Timeout";
    default:
        return "Proxy Error";
    }
}
} // namespace

asio::awaitable<void> send_error(tcp::socket &client, unsigned int status)
{
    const auto reason = http_reason(status);
    const auto response =
        "HTTP/1.1 " + std::to_string(status) + " " + reason + "\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";
    co_await asio::async_write(client, asio::buffer(response),
                               asio::cancel_after(std::chrono::seconds(1), use_nothrow_awaitable));
}

asio::awaitable<std::optional<ProxyRequest>> negotiate(tcp::socket &client, std::size_t max_header,
                                                       ProxyDeadline deadline)
{
    auto http = std::make_unique<HttpRequest>(max_header);
    auto &input = http->input;
    const auto [read_error, header_size] = co_await asio::async_read_until(
        client, input, "\r\n\r\n", asio::cancel_at(deadline, use_nothrow_awaitable));
    if (!client.is_open())
    {
        co_return std::nullopt;
    }
    if (read_error)
    {
        if (read_error == asio::error::not_found)
        {
            co_await send_error(client, 431);
        }
        else if (read_error == asio::error::operation_aborted || read_error == asio::error::timed_out)
        {
            co_await send_error(client, 408);
        }
        co_return std::nullopt;
    }

    try
    {
        auto request = parse_http_request({static_cast<const char *>(input.data().data()), header_size}, *http);
        input.consume(header_size);
        request.http = std::move(http);
        co_return std::move(request);
    }
    catch (const BadRequest &failure)
    {
        PROXY_DEBUG_PRINT("Proxy request rejected http reason=%s", failure.what());
    }
    co_await send_error(client, 400);
    co_return std::nullopt;
}

asio::awaitable<void> establish(tcp::socket &client, tcp::socket &upstream, HttpRequest &request,
                                ProxyDeadline deadline)
{
    constexpr std::string_view established = "HTTP/1.1 200 Connection Established\r\n\r\n";
    const auto token = asio::cancel_at(deadline, asio::use_awaitable);
    co_await asio::async_write(client, asio::buffer(established), token);
    if (request.input.size())
    {
        co_await asio::async_write(upstream, request.input.data(), token);
    }
}

namespace
{
// A failed upstream write can race a valid final response already in the receive queue.
struct UploadClosed
{
    asio::error_code error;
};

// End the transfer group and cancel the upload, including reads not yet initiated.
struct EarlyResponse {};

asio::awaitable<void> flush_body(tcp::socket &upstream, asio::streambuf &input, std::size_t count)
{
    const auto [error, sent] = co_await asio::async_write(upstream, asio::buffer(input.data(), count),
                                                        use_nothrow_awaitable);
    if (error == asio::error::broken_pipe || error == asio::error::connection_reset)
    {
        throw UploadClosed{error};
    }
    if (error)
    {
        throw asio::system_error(error);
    }
    input.consume(sent);
}

// The buffer can include the next request. Only consume bytes belonging to this message.
asio::awaitable<void> copy_bytes(tcp::socket &client, tcp::socket &upstream, asio::streambuf &input,
                                 std::uint64_t remaining)
{
    while (remaining)
    {
        if (!input.size())
        {
            const auto size = std::min<std::uint64_t>(remaining, std::min<std::size_t>(input.max_size(), 32768));
            input.commit(co_await client.async_read_some(input.prepare(size), asio::use_awaitable));
        }
        const auto count = std::min<std::uint64_t>(input.size(), remaining);
        co_await flush_body(upstream, input, count);
        remaining -= count;
    }
}

// Keep a validated prefix in the input buffer. Flush only before reading more or at message end.
asio::awaitable<std::string_view> read_line(tcp::socket &client, tcp::socket &upstream,
                                            asio::streambuf &input, std::size_t &pending)
{
    const std::string_view bytes(static_cast<const char *>(input.data().data()), input.size());
    auto end = bytes.find("\r\n", pending);
    if (end == std::string_view::npos)
    {
        if (pending)
        {
            co_await flush_body(upstream, input, std::exchange(pending, 0));
        }
        const auto [error, size] = co_await asio::async_read_until(client, input, "\r\n", use_nothrow_awaitable);
        if (error == asio::error::not_found)
        {
            throw BadRequest("HTTP chunk line too long");
        }
        if (error)
        {
            throw asio::system_error(error);
        }
        end = size - 2;
    }
    const std::string_view line(static_cast<const char *>(input.data().data()) + pending, end - pending);
    pending = end + 2;
    if (std::ranges::any_of(line, invalid_field_char))
    {
        throw BadRequest("invalid chunk framing");
    }
    co_return line;
}

asio::awaitable<void> copy_chunked(tcp::socket &client, tcp::socket &upstream, asio::streambuf &input)
{
    std::size_t pending = 0;
    for (;;)
    {
        const auto line = co_await read_line(client, upstream, input, pending);
        const auto extension = line.find(';');
        const auto digits = extension == std::string_view::npos ? line : trim_ows(line.substr(0, extension));
        if (digits.data() != line.data())
        {
            throw BadRequest("whitespace before chunk size");
        }
        const auto size = parse_number(digits, 16);
        if (!size)
        {
            break;
        }
        const auto buffered = std::min<std::uint64_t>(size, input.size() - pending);
        pending += buffered;
        if (buffered < size)
        {
            co_await flush_body(upstream, input, std::exchange(pending, 0));
            co_await copy_bytes(client, upstream, input, size - buffered);
        }
        if (!(co_await read_line(client, upstream, input, pending)).empty())
        {
            throw BadRequest("missing chunk delimiter");
        }
    }

    auto budget = input.max_size();
    for (;;)
    {
        const auto line = co_await read_line(client, upstream, input, pending);
        const auto colon = line.find(':');
        const auto name = line.substr(0, colon);
        if (line.size() + 2 > budget ||
            (!line.empty() && (colon == std::string_view::npos || !valid_token(name) || rewritten_field(name) ||
                               ascii_iequal(name, "Transfer-Encoding"))))
        {
            throw BadRequest("invalid HTTP trailer");
        }
        budget -= line.size() + 2;
        if (line.empty())
        {
            co_await flush_body(upstream, input, pending);
            co_return;
        }
    }
}

// Give an in-flight writer a bounded chance to observe FIN and close.
asio::awaitable<void> drain_upload(tcp::socket &client)
{
    std::array<char, 8192> discard;
    const auto until = std::chrono::steady_clock::now() + std::chrono::milliseconds(100);
    for (std::size_t total = 0; total < 1024 * 1024 && std::chrono::steady_clock::now() < until;)
    {
        const auto [error, received] = co_await client.async_read_some(
            asio::buffer(discard), asio::cancel_at(until, use_nothrow_awaitable));
        if (error)
        {
            break;
        }
        total += received;
    }
}
} // namespace

asio::awaitable<void> forward(tcp::socket &client, tcp::socket &upstream, std::unique_ptr<HttpRequest> request,
                              ProxyDeadline deadline)
{
    co_await asio::async_write(upstream, asio::buffer(request->outbound_header),
                               asio::cancel_at(deadline, asio::use_awaitable));
    StreamActivity activity;
    bool response_started = false;
    asio::error_code response_error;
    auto download = [&](auto token) -> asio::awaitable<void> {
        std::array<char, 32768> data;
        for (;;)
        {
            const auto [error, size] = co_await upstream.async_read_some(asio::buffer(data), token);
            if (error)
            {
                if (error != asio::error::eof)
                {
                    if (error != asio::error::connection_reset || !response_started)
                    {
                        throw asio::system_error(error);
                    }
                    response_error = error;
                }
                // Deliver FIN before stopping an unfinished upload. Closing with unread
                // client data can otherwise reset the client and discard its response.
                StreamActivity::shutdown_send(client);
                if (request)
                {
                    throw EarlyResponse{};
                }
                co_return;
            }
            response_started = true;
            auto bytes = asio::buffer(data.data(), size);
            while (bytes.size())
            {
                const auto [write_error, sent] = co_await client.async_write_some(bytes, token);
                if (write_error)
                {
                    throw asio::system_error(write_error);
                }
                bytes += sent;
                activity.record_progress();
            }
        }
    };

    const auto finish_upload = [&] {
        request.reset();
        StreamActivity::shutdown_send(upstream);
    };
    auto upload = [&]() -> asio::awaitable<void> {
        try
        {
            if (request->chunked)
            {
                co_await copy_chunked(client, upstream, request->input);
            }
            else
            {
                co_await copy_bytes(client, upstream, request->input, request->content_length);
            }
            finish_upload();
        }
        catch (const UploadClosed &failure)
        {
            // A reset may be reported to the writer instead of the reader.
            if (failure.error == asio::error::connection_reset)
            {
                response_error = failure.error;
            }
        }
        catch (const asio::system_error &error)
        {
            if (error.code() == asio::error::eof)
            {
                throw BadRequest("truncated HTTP request body");
            }
            throw;
        }
    };

    if (!request->chunked && !request->content_length)
    {
        finish_upload();
        co_await download(asio::cancel_after(StreamActivity::idle_timeout, use_nothrow_awaitable));
    }
    else
    {
        // Read concurrently for Expect: 100-continue and early final responses.
        bool rejected = false;
        try
        {
            co_await await_transfers(upload(), download(use_nothrow_awaitable), &activity);
        }
        catch (const EarlyResponse &)
        {
            asio::error_code ignored;
            upstream.shutdown(tcp::socket::shutdown_send, ignored);
        }
        catch (const BadRequest &)
        {
            rejected = true;
        }
        if (rejected)
        {
            if (!response_started)
            {
                co_await send_error(client, 400);
            }
            co_return;
        }
        if (request && client.is_open())
        {
            co_await drain_upload(client);
        }
    }
    if (response_error)
    {
        throw asio::system_error(response_error);
    }
}
} // namespace http_proxy
