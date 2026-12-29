#ifndef RELAYWEAVE_TEST_AGENT_NETWORK_CHECK_H
#define RELAYWEAVE_TEST_AGENT_NETWORK_CHECK_H

#include "stream_session.h"
#include "datagram_session.h"
#include "relay_agent.h"
#include "member_access.h"
#include "udp_buffer_check.h"

TEST_MEMBER(RelayAgent, streams_)
TEST_MEMBER(RelayAgent, datagrams_)
TEST_MEMBER(Forwarder, relays_)
TEST_MEMBER(StreamSession, sockets)
TEST_MEMBER(DatagramSession, sockets)

namespace test_agent
{
template <class Sockets> bool check_socket(Sockets &sockets, const std::string &expected)
{
    asio::error_code error;
    std::string address;
    if (sockets.transfer.is_open())
    {
        address = sockets.transfer.remote_endpoint(error).address().to_string();
    }
    else if constexpr (requires { sockets.tls; })
    {
        if (sockets.tls)
        {
            address = sockets.tls->lowest_layer().remote_endpoint(error).address().to_string();
        }
    }
    if (address.empty() || error)
    {
        return false;
    }
    if (address != expected)
    {
        throw std::runtime_error("Agent connected to " + address + " instead of " + expected);
    }
    return true;
}

inline asio::awaitable<void> check_network(RelayAgent &agent, std::string expected)
{
    bool connected = false;
    for (const auto &[id, relay] : test_access::Forwarder_relays_(test_access::RelayAgent_streams_(agent)))
    {
        connected |= check_socket(test_access::StreamSession_sockets(dynamic_cast<StreamSession &>(*relay)), expected);
    }
    if (!connected)
    {
        throw std::runtime_error("No connected stream socket was observed");
    }
    co_return;
}

inline asio::awaitable<void> check_udp_network(RelayAgent &agent, std::string expected)
{
    bool connected = false;
    for (const auto &[id, relay] : test_access::Forwarder_relays_(test_access::RelayAgent_datagrams_(agent)))
    {
        auto &sockets = test_access::DatagramSession_sockets(dynamic_cast<DatagramSession &>(*relay));
        if (check_socket(sockets, expected))
        {
            check_udp_buffer(sockets.transfer, 512 * 1024);
            if (sockets.target && sockets.target->is_open())
            {
                check_udp_buffer(*sockets.target, 512 * 1024);
            }
            connected = true;
        }
    }
    if (!connected)
    {
        throw std::runtime_error("No connected datagram socket was observed");
    }
    co_return;
}
} // namespace test_agent

#endif
