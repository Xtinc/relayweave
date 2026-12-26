#include "forwarder.h"
#include "relay_agent.h"
#include "agent_session.h"
#include "tls_channel.h"
#include <algorithm>
#include <array>
#include <cassert>

using tcp = asio::ip::tcp;
using udp = asio::ip::udp;
using Clock = std::chrono::steady_clock;

Forwarder::StreamForward::StreamForward(asio::any_io_executor executor, const AgentForwardConfig &config)
    : acceptor(std::move(executor)), config(config)
{
}

Forwarder::DatagramForward::DatagramForward(asio::any_io_executor executor, const AgentForwardConfig &config)
    : listener_socket(std::move(executor)), config(config)
{
}

Forwarder::Forwarder(RelayAgent &agent, asio::any_io_executor executor, asio::ssl::context &ssl_context,
                     const AgentConfig &config)
    : agent_(agent), executor_(std::move(executor)), config_(config),
      revocations_(config.revoked_file), udp_idle_timer_(executor_)
{
    const auto prepare = [&](RelayProtocol protocol) {
        if (!is_encrypted(protocol))
            return;
        auto &context = protocol == RelayProtocol::Dtls ? dtls_context_ : tls_context_;
        if (!context)
            context.emplace(make_business_context(ssl_context, config.business_ca_file, protocol));
    };
    for (const auto &service : config.services)
    {
        prepare(service.protocol);
        services_.emplace(service.name, &service);
    }

    const auto datagram_count = std::count_if(config.forwards.begin(), config.forwards.end(), [](const auto &forward) {
        return is_datagram(forward.protocol);
    });
    stream_forwards_.reserve(config.forwards.size() - datagram_count);
    datagram_forwards_.reserve(datagram_count);
    for (const auto &forward : config.forwards)
    {
        prepare(forward.protocol);
        if (!is_datagram(forward.protocol))
        {
            stream_forwards_.emplace_back(executor_, forward);
        }
        else
        {
            datagram_forwards_.emplace_back(executor_, forward);
        }
    }
}

void Forwarder::reload_revocations()
{
    if (config_.revoked_file.empty())
        return;
    revocations_.reload(config_.revoked_file);
    for (const auto &[request, relay] : relays_)
    {
        if (relay->peer && revocations_.denied(*relay->peer))
            relay->cancel("peer revoked");
    }
    PROXY_INFO_PRINT("Revocations loaded version=%llu", static_cast<unsigned long long>(revocations_.version()));
}

void Forwarder::start()
{
    // stop() must close earlier listeners even if a later bind fails.
    running_ = true;
    for (auto &forward : stream_forwards_)
    {
        const tcp::endpoint endpoint(asio::ip::make_address(forward.config.listen_address), forward.config.listen_port);
        forward.acceptor.open(endpoint.protocol());
        forward.acceptor.set_option(asio::socket_base::reuse_address(true));
        forward.acceptor.bind(endpoint);
        forward.acceptor.listen();
    }

    for (auto &forward : datagram_forwards_)
    {
        const udp::endpoint endpoint(asio::ip::make_address(forward.config.listen_address), forward.config.listen_port);
        forward.listener_socket.open(endpoint.protocol());
        forward.listener_socket.set_option(asio::socket_base::reuse_address(true));
        forward.listener_socket.bind(endpoint);
    }

    for (auto &forward : stream_forwards_)
    {
        PROXY_INFO_PRINT("Forward listening %s %s:%u -> service=%s",
                         relay_protocol_name(forward.config.protocol).data(), forward.config.listen_address.c_str(),
                         static_cast<unsigned int>(forward.config.listen_port), forward.config.service.c_str());
        spawn_task(accept_stream(forward), "Local stream accept loop");
    }

    for (DatagramForwardId id = 0; id < datagram_forwards_.size(); ++id)
    {
        const auto &forward = datagram_forwards_[id];
        PROXY_INFO_PRINT("Forward listening %s %s:%u -> service=%s",
                         relay_protocol_name(forward.config.protocol).data(), forward.config.listen_address.c_str(),
                         static_cast<unsigned int>(forward.config.listen_port), forward.config.service.c_str());
        spawn_task(receive_local_datagrams(id), "Local UDP receive loop");
    }
    if (!datagram_forwards_.empty())
    {
        spawn_task(expire_datagrams(), "UDP idle expiry");
    }
}

void Forwarder::set_service(ServiceKey service, std::string node)
{
    const auto existing = service_nodes_.find(service);
    if (existing != service_nodes_.end() && existing->second != node && is_datagram(service.protocol))
    {
        clear_service(service, "service location changed");
    }
    service_nodes_.insert_or_assign(std::move(service), std::move(node));
}

void Forwarder::clear_service(const ServiceKey &service, std::string reason)
{
    service_nodes_.erase(service);
    for (const auto &[request, relay] : relays_)
    {
        if (!relay->producer() && relay->service == service &&
            (!relay->ready() || is_datagram(service.protocol)))
        {
            relay->cancel(reason);
        }
    }
}

void Forwarder::control_disconnected()
{
    service_nodes_.clear();
    for (const auto &[request, relay] : relays_)
    {
        relay->cancel("primary control disconnected");
    }
}

void Forwarder::retain_nodes(const std::unordered_set<std::string> &nodes, std::uint64_t epoch)
{
    std::erase_if(service_nodes_, [&](const auto &entry) { return !nodes.contains(entry.second); });
    for (const auto &[request, relay] : relays_)
    {
        const auto &selection = relay->selection;
        if (!relay->producer() && !relay->ready() && selection.path.size() > 1 && selection.epoch != epoch)
        {
            relay->cancel("topology epoch changed");
        }
        else if (!selection.server.node.empty() && !nodes.contains(selection.server.node))
        {
            relay->cancel("business node unavailable");
        }
        else if (!relay->producer() && (!relay->ready() || relay->forward) && !nodes.contains(relay->destination))
        {
            relay->cancel("service node unavailable");
        }
    }
}

void Forwarder::stop()
{
    if (!running_)
    {
        return;
    }
    running_ = false;
    udp_idle_timer_.cancel();
    for (auto &forward : stream_forwards_)
    {
        asio::error_code ignored;
        forward.acceptor.close(ignored);
    }
    for (auto &forward : datagram_forwards_)
    {
        asio::error_code ignored;
        forward.listener_socket.close(ignored);
    }
    for (const auto &[request, relay] : relays_)
    {
        relay->cancel("agent stopping");
    }
}

std::shared_ptr<AgentSession> Forwarder::make_consumer(const ServiceKey &service, const AgentForwardConfig &config)
{
    const auto destination = service_nodes_.find(service);
    if (destination == service_nodes_.end())
    {
        if (!is_datagram(service.protocol))
            PROXY_DEBUG_PRINT("Relay unavailable service=%s/%s", service.service.c_str(),
                              relay_protocol_name(service.protocol).data());
        return {};
    }
    if (!can_start_relay())
        return {};
    auto relay = std::make_shared<AgentSession>(*this, allocate_request_id(next_request_id_), service,
                                                destination->second, Clock::now() + config_.relay_open_timeout);
    relay->expected_peer = config.peer_id;
    return relay;
}

asio::awaitable<void> Forwarder::accept_stream(StreamForward &forward)
{
    const ServiceKey service{forward.config.service, forward.config.protocol};
    for (;;)
    {
        auto [error, socket] = co_await forward.acceptor.async_accept(use_nothrow_awaitable);
        if (!running_)
        {
            co_return;
        }
        if (error)
        {
            PROXY_ERROR_PRINT("Forward accept failed %s service=%s listen=%s:%u reason=%s",
                              relay_protocol_name(forward.config.protocol).data(), forward.config.service.c_str(),
                              forward.config.listen_address.c_str(),
                              static_cast<unsigned int>(forward.config.listen_port), error.message().c_str());
            continue;
        }

        if (auto relay = make_consumer(service, forward.config))
        {
            std::get<AgentSession::StreamData>(relay->data).local = std::move(socket);
            start_relay(std::move(relay), forward.config.path);
        }
    }
}

asio::awaitable<void> Forwarder::receive_local_datagrams(DatagramForwardId forward_id)
{
    auto &forward = datagram_forwards_[forward_id];
    const ServiceKey service{forward.config.service, forward.config.protocol};
    std::array<std::uint8_t, DatagramHeader::maximum_user_payload + 1> payload;
    for (;;)
    {
        udp::endpoint source;
        const auto [error, size] =
            co_await forward.listener_socket.async_receive_from(asio::buffer(payload), source, use_nothrow_awaitable);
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
                continue;
            try
            {
                auto relay = make_consumer(service, forward.config);
                if (!relay)
                    continue;
                relay->forward = forward_id;
                auto &sockets = std::get<AgentSession::DatagramData>(relay->data);
                sockets.local_peer = source;
                sockets.first_packet.emplace(payload.begin(), payload.begin() + size);
                start_relay(std::move(relay), forward.config.path);
            }
            catch (const std::exception &error)
            {
                PROXY_ERROR_PRINT("UDP association failed service=%s reason=%s", forward.config.service.c_str(),
                                  error.what());
            }
            continue;
        }

        // The session task may unregister this association while the listener awaits its send.
        auto relay = client->second->second;
        co_await relay->send_local_datagram(std::span(payload.data(), size));
    }
}

asio::awaitable<void> Forwarder::expire_datagrams()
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
                session->second->expire_datagram(cutoff);
            }
        }
    }
}

void Forwarder::start_relay(std::shared_ptr<AgentSession> relay, std::vector<std::string> path)
{
    assert(can_start_relay());
    const auto [session, inserted] = relays_.emplace(relay->request, relay);
    if (!inserted)
    {
        throw std::logic_error("duplicate relay request");
    }
    try
    {
        if (relay->endpoint)
        {
            index_endpoint(*relay);
        }
        if (relay->forward)
        {
            ++udp_opening_;
            const auto &peer = std::get<AgentSession::DatagramData>(relay->data).local_peer;
            if (!datagram_forwards_[*relay->forward].clients.emplace(peer, session).second)
            {
                throw std::logic_error("duplicate UDP client");
            }
        }
        spawn_task(relay->run(std::move(path)), "Agent session", relay.get());
    }
    catch (...)
    {
        relay_finished(*relay);
        throw;
    }
}

void Forwarder::index_endpoint(AgentSession &relay)
{
    endpoints_.emplace(std::pair{std::string_view(relay.selection.server.node), relay.endpoint->uuid}, &relay);
}

void Forwarder::relay_message(ServerRoute route, CtrlMessage message)
{
    const auto &p = *message.params;
    const auto command = message.type();
    const auto identity = p.find("uuid");
    const auto uuid = identity != p.end() && identity->is_number_unsigned() ? identity->get<std::uint64_t>() : 0;
    if (!running_)
    {
        if (uuid && (command == CtrlCommand::RelayOpened || command == CtrlCommand::RelayOffer))
        {
            send_control(route, CtrlMessage(CtrlCommand::RelayCancel, njson{{"uuid", uuid}}));
        }
        return;
    }

    if (command == CtrlCommand::RelayOffer)
    {
        if (!uuid)
        {
            return;
        }
        try
        {
            const auto protocol = config::message_protocol(p);
            const auto service = config::message_service(p);
            const auto target = services_.find(service);
            if (target == services_.end() || target->second->protocol != protocol)
            {
                send_control(route, CtrlMessage(CtrlCommand::RelayReject,
                                                njson{{"uuid", uuid}, {"reason", relay_service_unavailable}}));
                return;
            }
            const auto [first, last] = endpoints_.equal_range({route.node, uuid});
            if (std::any_of(first, last, [](const auto &entry) { return entry.second->producer(); }))
            {
                return;
            }
            if (!can_start_relay())
            {
                send_control(route, CtrlMessage(CtrlCommand::RelayReject,
                                                njson{{"uuid", uuid}, {"reason", "relay capacity reached"}}));
                return;
            }
            auto relay = std::make_shared<AgentSession>(*this, allocate_request_id(next_request_id_),
                                                        ServiceKey{service, protocol}, std::string{},
                                                        Clock::now() + config_.relay_open_timeout);
            relay->target = target->second;
            relay->selection.server = route;
            relay->install_endpoint(p);
            start_relay(std::move(relay));
        }
        catch (const std::exception &error)
        {
            send_control(route, CtrlMessage(CtrlCommand::RelayReject,
                                            njson{{"uuid", uuid},
                                                  {"reason", "invalid relay.offer: " + std::string(error.what())}}));
        }
        return;
    }

    const auto deliver = [&](AgentSession &relay) {
        try
        {
            const bool opening = !relay.endpoint;
            relay.handle(command, p);
            if (opening && relay.endpoint)
            {
                index_endpoint(relay);
            }
        }
        catch (const std::exception &error)
        {
            relay.fail("invalid " + message.command + ": " + error.what());
        }
    };

    if (command == CtrlCommand::RelayOpened || command == CtrlCommand::RelayError)
    {
        const auto request = p.find("request_id");
        if (request != p.end() && request->is_number_unsigned())
        {
            const auto found = relays_.find(request->get<std::uint64_t>());
            if (found != relays_.end() && !found->second->producer() && found->second->selection.server.node == route.node)
            {
                deliver(*found->second);
                return;
            }
        }
        if (command == CtrlCommand::RelayOpened && uuid)
        {
            send_control(route, CtrlMessage(CtrlCommand::RelayCancel, njson{{"uuid", uuid}}));
        }
        return;
    }
    // Ready and closed apply to both roles when this Agent owns both ends.
    const auto [first, last] = endpoints_.equal_range({route.node, uuid});
    for (auto it = first; it != last; ++it)
    {
        deliver(*it->second);
    }
}

void Forwarder::spawn_task(asio::awaitable<void> task, std::string_view context, AgentSession *relay)
{
    asio::co_spawn(executor_, std::move(task), [this, context, relay](std::exception_ptr failure) {
        if (relay)
        {
            relay_finished(*relay);
        }
        if (failure)
        {
            PROXY_ERROR_PRINT("%.*s stopped reason=%s", static_cast<int>(context.size()), context.data(),
                              exception_description(failure).c_str());
        }
    });
}

bool Forwarder::send_control(const ServerRoute &route, CtrlMessage message)
{
    auto channel = route.channel.lock();
    if (!channel)
    {
        return false;
    }

    (*message.params)["node_id"] = route.node;
    channel->send(std::move(message));
    return true;
}

void Forwarder::relay_ready(AgentSession &relay) noexcept
{
    assert(!relay.ready());
    if (relay.forward)
    {
        assert(udp_opening_ > 0);
        --udp_opening_;
    }
    relay.phase = AgentSession::Phase::Ready;
}

void Forwarder::relay_finished(AgentSession &relay)
{
    if (relay.endpoint)
    {
        const auto [first, last] = endpoints_.equal_range({relay.selection.server.node, relay.endpoint->uuid});
        const auto found = std::find_if(first, last, [&](const auto &entry) { return entry.second == &relay; });
        if (found != last)
        {
            endpoints_.erase(found);
        }
    }
    if (relay.forward)
    {
        if (!relay.ready())
        {
            assert(udp_opening_ > 0);
            --udp_opening_;
        }
        auto &clients = datagram_forwards_[*relay.forward].clients;
        auto &sockets = std::get<AgentSession::DatagramData>(relay.data);
        sockets.first_packet.reset();
        const auto client = clients.find(sockets.local_peer);
        if (client != clients.end() && client->second->first == relay.request)
        {
            clients.erase(client);
        }
    }
    relays_.erase(relay.request);
}

asio::awaitable<std::size_t> Forwarder::send_local_reply(std::size_t forward, asio::const_buffer payload,
                                                           const udp::endpoint &peer)
{
    return datagram_forwards_[forward].listener_socket.async_send_to(payload, peer, asio::use_awaitable);
}
