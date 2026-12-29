#ifndef RELAYWEAVE_TEST_UDP_BUFFER_CHECK_H
#define RELAYWEAVE_TEST_UDP_BUFFER_CHECK_H

#include <asio/ip/udp.hpp>
#include <stdexcept>

/**
 * @brief Compare with a reference socket subject to this host's kernel limits.
 * @param socket Configured UDP socket on its owning executor.
 * @param requested Expected receive buffer request in bytes.
 */
inline void check_udp_buffer(asio::ip::udp::socket &socket, int requested)
{
    asio::ip::udp::socket reference(socket.get_executor(), socket.local_endpoint().protocol());
    asio::socket_base::receive_buffer_size expected;
    asio::socket_base::receive_buffer_size actual;
    reference.set_option(asio::socket_base::receive_buffer_size(requested));
    reference.get_option(expected);
    socket.get_option(actual);
    asio::socket_base::send_buffer_size default_send;
    asio::socket_base::send_buffer_size send;
    reference.get_option(default_send);
    socket.get_option(send);
    if (actual.value() != expected.value() || default_send.value() != send.value())
    {
        throw std::runtime_error("Unexpected UDP receive or send buffer");
    }
}

#endif
