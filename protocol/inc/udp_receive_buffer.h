#ifndef RELAYWEAVE_UDP_RECEIVE_BUFFER_H
#define RELAYWEAVE_UDP_RECEIVE_BUFFER_H

#include "message.h"
#include "platform.h"
#include <asio/ip/udp.hpp>
#include <atomic>
#include <cstdio>
#if RELAYWEAVE_PLATFORM_LINUX
#include <cerrno>
#include <sys/socket.h>
#endif

namespace udp_buffer
{
/** @brief Select the per-socket queue limit and a rate-limited diagnostic label. */
enum class Role { NodeData, NodeLink, Listener, Transfer, Target };
inline constexpr int node_bytes = 2 * 1024 * 1024;
inline constexpr int agent_bytes = 512 * 1024;

/**
 * @brief Request receive capacity, keeping the OS limit on restricted hosts.
 * @details Linux diagnostics use the raw doubled kernel value, since Asio normalizes it.
 * Log success, clamping, set failures and read failures once each per role.
 * @tparam role Traffic handled by the socket.
 * @param socket Open socket on its owning executor, before the first receive.
 */
template <Role role>
void configure(asio::ip::udp::socket &socket)
{
    constexpr const char *names[] = {"node-data", "node-link", "listener", "transfer", "target"};
    constexpr auto name = names[static_cast<unsigned>(role)];
    constexpr int requested = role == Role::NodeData || role == Role::NodeLink ? node_bytes : agent_bytes;
    static std::atomic_flag set_failed;
    static std::atomic_flag get_failed;
    static std::atomic_flag limited;
    static std::atomic_flag applied;
    asio::error_code set_error;
    socket.set_option(asio::socket_base::receive_buffer_size(requested), set_error);
    if (set_error && !set_failed.test_and_set(std::memory_order_relaxed))
    {
        PROXY_ERROR_PRINT("%s UDP SO_RCVBUF setsockopt failed request=%d set_error=%d",
                          name, requested, set_error.value());
    }
    int actual = -1;
    int get_error = 0;
#if RELAYWEAVE_PLATFORM_LINUX
    socklen_t length = sizeof(actual);
    if (::getsockopt(socket.native_handle(), SOL_SOCKET, SO_RCVBUF, &actual, &length) != 0)
    {
        get_error = errno;
    }
    constexpr int expected = requested * 2;
#else
    asio::socket_base::receive_buffer_size option;
    asio::error_code read_error;
    socket.get_option(option, read_error);
    get_error = read_error.value();
    if (!read_error)
    {
        actual = option.value();
    }
    constexpr int expected = requested;
#endif
    if (get_error && !get_failed.test_and_set(std::memory_order_relaxed))
    {
        PROXY_ERROR_PRINT("%s UDP SO_RCVBUF getsockopt failed request=%d get_error=%d", name, requested, get_error);
    }
    if (set_error || get_error)
    {
        return;
    }
    const bool clamped = actual < expected;
    if ((clamped ? limited : applied).test_and_set(std::memory_order_relaxed))
    {
        return;
    }
    int maximum = -1;
#if RELAYWEAVE_PLATFORM_LINUX
    if (auto *file = std::fopen("/proc/sys/net/core/rmem_max", "r"))
    {
        if (std::fscanf(file, "%d", &maximum) != 1)
        {
            maximum = -1;
        }
        std::fclose(file);
    }
#endif
    PROXY_INFO_PRINT("%s UDP SO_RCVBUF%s request=%d actual=%d rmem_max=%d",
                     name, clamped ? " limited" : "", requested, actual, maximum);
}
} // namespace udp_buffer
#endif
