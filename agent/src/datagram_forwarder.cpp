#include "datagram_forwarder.h"
#include "udp_receive_buffer.h"
#include "datagram_session.h"
#include <algorithm>

using udp = asio::ip::udp;
using Clock = std::chrono::steady_clock;

DatagramForwarder::DatagramForward::DatagramForward(asio::any_io_executor executor, const AgentForwardConfig &config)
    : listener_socket(std::move(executor)), config(config)
{
}

DatagramForwarder::DatagramForwarder(RelayAgent &agent, asio::any_io_executor executor, asio::ssl::context &identity,
                                     const AgentConfig &config)
    : Forwarder(agent, std::move(executor), config, datagram_capacity), udp_idle_timer_(executor_)
{
    configure(identity, true, dtls_context_, datagram_forwards_);
}

std::shared_ptr<AgentSession> DatagramForwarder::make_producer(AgentSession::Start start)
{
    return std::make_shared<DatagramSession>(*this, std::move(start));
}

void DatagramForwarder::start()
{
    running_ = true;
    for (auto &forward : datagram_forwards_)
    {
        const udp::endpoint endpoint(asio::ip::make_address(forward.config.listen_address), forward.config.listen_port);
        forward.listener_socket.open(endpoint.protocol());
        udp_buffer::configure<udp_buffer::Role::Listener>(forward.listener_socket);
        forward.listener_socket.set_option(asio::socket_base::reuse_address(true));
        forward.listener_socket.bind(endpoint);
    }

    for (DatagramForwardId id = 0; id < datagram_forwards_.size(); ++id)
    {
        const auto &forward = datagram_forwards_[id];
        log_listener(forward.config);
        spawn_task(receive_local_datagrams(id), "Local UDP receive loop");
    }
    if (!datagram_forwards_.empty())
    {
        spawn_task(expire_datagrams(), "UDP idle expiry");
    }
}

void DatagramForwarder::close_listeners()
{
    udp_idle_timer_.cancel();
    for (auto &forward : datagram_forwards_)
    {
        asio::error_code ignored;
        forward.listener_socket.close(ignored);
    }
}

asio::awaitable<void> DatagramForwarder::receive_local_datagrams(DatagramForwardId forward_id)
{
    auto &forward = datagram_forwards_[forward_id];
    const ServiceKey service{forward.config.service, forward.config.protocol};
    std::array<std::uint8_t, DatagramHeader::maximum_user_payload + 1> payload;
    for (;;)
    {
        udp::endpoint source;
        const auto [error, size] = co_await forward.listener_socket.async_receive_from(
            asio::buffer(payload), source, use_nothrow_deferred);
        if (!running_)
        {
            co_return;
        }
        if (error)
        {
            if (error != asio::error::message_size)
            {
                PROXY_ERROR_PRINT("Forward receive failed %s service=%s listen=%s:%u reason=%s",
                                  relay_protocol_name(service.protocol).data(),
                                  forward.config.service.c_str(), forward.config.listen_address.c_str(),
                                  static_cast<unsigned int>(forward.config.listen_port), error.message().c_str());
            }
            continue;
        }

        if (size > DatagramHeader::maximum_user_payload)
        {
            continue;
        }

        const auto client = forward.clients.find(source);
        if (client == forward.clients.end())
        {
            if (udp_opening_ >= udp_opening_capacity)
            {
                continue;
            }
            try
            {
                auto start = prepare_consumer(service);
                if (!start)
                {
                    continue;
                }
                auto relay = std::make_shared<DatagramSession>(*this, std::move(*start));
                relay->expected_peer = forward.config.peer_id;
                relay->forward = forward_id;
                relay->sockets.local_peer = source;
                relay->sockets.first_packet.emplace(payload.begin(), payload.begin() + size);
                start_relay(std::move(relay), forward.config.path);
            }
            catch (const std::exception &error)
            {
                PROXY_ERROR_PRINT("UDP association failed service=%s reason=%s", forward.config.service.c_str(),
                                  error.what());
            }
            continue;
        }

        auto *relay = client->second;
        if (!relay->active_datagram())
        {
            continue;
        }
        const auto keep_alive = relay->shared_from_this();
        try
        {
            if (co_await relay->sockets.send(std::span(payload).first(size)))
            {
                relay->sockets.last_activity = Clock::now();
            }
        }
        catch (const std::exception &failure)
        {
            relay->fail("send relay datagram: " + std::string(failure.what()));
        }
    }
}

asio::awaitable<void> DatagramForwarder::expire_datagrams()
{
    const auto interval = std::min(config_.udp_idle_timeout, Clock::duration(std::chrono::seconds(1)));
    while (running_)
    {
        udp_idle_timer_.expires_after(interval);
        const auto [error] = co_await udp_idle_timer_.async_wait(use_nothrow_awaitable);
        if (!running_)
        {
            co_return;
        }
        if (error)
        {
            throw asio::system_error(error);
        }
        const auto cutoff = Clock::now() - config_.udp_idle_timeout;
        for (const auto &forward : datagram_forwards_)
        {
            for (const auto &[peer, session] : forward.clients)
            {
                session->expire_datagram(cutoff);
            }
        }
    }
}
