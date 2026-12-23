#ifndef RELAYWEAVE_HTTP_PROXY_H
#define RELAYWEAVE_HTTP_PROXY_H

#include "proxy_request.h"

namespace http_proxy
{
/**
 * @brief Read and validate one HTTP request header, preserving any read-ahead.
 * @param client Borrowed client socket on the proxy executor.
 * @param max_header Maximum header size in bytes.
 * @param deadline Absolute deadline for reading the header.
 * @return Negotiated request or an empty result on rejection or read failure.
 */
asio::awaitable<std::optional<ProxyRequest>> negotiate(asio::ip::tcp::socket &client, std::size_t max_header,
                                                       ProxyDeadline deadline);

/**
 * @brief Attempt to send a final response within one second.
 * @param client Borrowed client socket.
 * @param status HTTP error status.
 */
asio::awaitable<void> send_error(asio::ip::tcp::socket &client, unsigned int status);

/**
 * @brief Acknowledge CONNECT and forward any buffered tunnel bytes.
 * @param client Borrowed client socket.
 * @param upstream Connected target socket.
 * @param request Borrowed HTTP state retained through both writes.
 * @param deadline Shared deadline for both writes.
 */
asio::awaitable<void> establish(asio::ip::tcp::socket &client, asio::ip::tcp::socket &upstream,
                                HttpRequest &request, ProxyDeadline deadline);

/**
 * @brief Forward one request and drain the response, allowing an early response during upload.
 * @details Send FIN before cancelling an unfinished upload to preserve the response at the client.
 * @param client Borrowed client socket.
 * @param upstream Connected target socket on the same executor.
 * @param request Owned request buffers released on upload completion.
 * @param deadline Deadline for the rewritten header only.
 */
asio::awaitable<void> forward(asio::ip::tcp::socket &client, asio::ip::tcp::socket &upstream,
                              std::unique_ptr<HttpRequest> request, ProxyDeadline deadline);
}

#endif
