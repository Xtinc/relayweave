#pragma once

#include "proxy_request.h"

namespace http_proxy
{
asio::awaitable<std::optional<ProxyRequest>> negotiate(asio::ip::tcp::socket &client, std::size_t max_header,
                                                       ProxyDeadline deadline);
asio::awaitable<void> send_error(asio::ip::tcp::socket &client, unsigned int status);
asio::awaitable<void> establish(asio::ip::tcp::socket &client, asio::ip::tcp::socket &upstream,
                                HttpRequest &request, ProxyDeadline deadline);
asio::awaitable<void> forward(asio::ip::tcp::socket &client, asio::ip::tcp::socket &upstream,
                              std::unique_ptr<HttpRequest> request, ProxyDeadline deadline);
}
