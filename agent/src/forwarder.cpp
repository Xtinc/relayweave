#include "forwarder.h"
#include "relay_agent.h"
#include <algorithm>

using Clock = std::chrono::steady_clock;

Forwarder::Forwarder(RelayAgent &agent, asio::any_io_executor executor, const AgentConfig &config, std::size_t capacity)
    : agent_(agent), executor_(std::move(executor)), config_(config), capacity_(capacity), revocations_(agent.revocations_)
{
}

void Forwarder::log_listener(const AgentForwardConfig &config)
{
    PROXY_INFO_PRINT("Forward listening %s %s:%u -> service=%s",
                     relay_protocol_name(config.protocol).data(), config.listen_address.c_str(),
                     static_cast<unsigned int>(config.listen_port), config.service.c_str());
}

asio::awaitable<std::uint64_t> Forwarder::apply_revocations(std::uint64_t generation,
                                                            std::shared_ptr<const Revocations> policy)
{
    if (generation < generation_)
    {
        throw asio::system_error(asio::error::operation_aborted);
    }
    generation_ = generation;
    revocations_ = std::move(policy);
    for (const auto &[request, relay] : relays_)
    {
        if (relay->peer && revocations_->denied(*relay->peer))
        {
            relay->cancel("peer revoked");
        }
    }
    co_return revocations_->version();
}

void Forwarder::set_service(ServiceKey service, std::string node)
{
    if (is_datagram(service.protocol))
    {
        const auto existing = service_nodes_.find(service);
        if (existing != service_nodes_.end() && existing->second != node)
        {
            clear_service(service, "service location changed");
        }
    }
    unavailable_reported_.erase(service);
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

void Forwarder::control_disconnected(std::uint64_t generation)
{
    if (generation != generation_)
    {
        return;
    }
    generation_ = 0;
    service_nodes_.clear();
    for (const auto &[request, relay] : relays_)
    {
        if (relay->generation == generation)
        {
            relay->cancel("primary control disconnected");
        }
    }
}

void Forwarder::retain_nodes(const std::unordered_set<std::string> &nodes, std::uint64_t epoch)
{
    std::erase_if(service_nodes_, [&](const auto &entry) { return !nodes.contains(entry.second); });
    for (const auto &[request, relay] : relays_)
    {
        if (!relay->producer() && !relay->ready() && relay->multi_hop && relay->epoch != epoch)
        {
            relay->cancel("topology epoch changed");
        }
        else if (!relay->server.node.empty() && !nodes.contains(relay->server.node))
        {
            relay->cancel("business node unavailable");
        }
        else if (!relay->producer() && (!relay->ready() || is_datagram(relay->service.protocol)) && !nodes.contains(relay->destination))
        {
            relay->cancel("service node unavailable");
        }
    }
}

void Forwarder::stop()
{
    running_ = false;
    close_listeners();
    std::exception_ptr failure;
    for (const auto &[request, relay] : relays_)
    {
        try
        {
            relay->cancel("agent stopping");
        }
        catch (...)
        {
            if (!failure)
            {
                failure = std::current_exception();
            }
        }
    }
    if (failure)
    {
        std::rethrow_exception(failure);
    }
}

std::optional<AgentSession::Start> Forwarder::prepare_consumer(const ServiceKey &service)
{
    const auto destination = service_nodes_.find(service);
    if (destination == service_nodes_.end())
    {
        if (unavailable_reported_.insert(service).second)
        {
            PROXY_ERROR_PRINT("Relay failed %s consumer service=%s reason=service unavailable",
                              relay_protocol_name(service.protocol).data(), service.service.c_str());
        }
        return {};
    }
    if (at_capacity())
    {
        return {};
    }
    return AgentSession::Start{agent_.allocate_relay_request(), service, destination->second,
                               Clock::now() + config_.relay_open_timeout};
}

void Forwarder::start_relay(std::shared_ptr<AgentSession> relay, std::vector<std::string> path)
{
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
        relay->on_start();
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
    endpoints_.emplace(EndpointKey{relay.generation, relay.server.node, relay.endpoint->uuid}, &relay);
}

void Forwarder::relay_message(const ServerRoute &route, CtrlCommand command, RelayProtocol protocol, const njson &p)
{
    if (!running_ || route.generation != generation_)
    {
        return;
    }
    const auto deliver = [&](AgentSession &relay) {
        if (relay.generation != route.generation)
        {
            return;
        }
        if (relay.service.protocol != protocol)
        {
            PROXY_ERROR_PRINT("Relay protocol mismatch command=%s node=%s", ctrl_command_name(command).data(),
                              route.node.c_str());
            return;
        }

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
            relay.fail("invalid " + std::string(ctrl_command_name(command)) + ": " + error.what());
        }
    };

    if (command == CtrlCommand::RelayOpened || command == CtrlCommand::RelayError)
    {
        const auto request = p.find("request_id");
        if (request != p.end() && request->is_number_unsigned())
        {
            const auto found = relays_.find(request->get<std::uint64_t>());
            if (found != relays_.end() && !found->second->producer() && found->second->server.node == route.node)
            {
                deliver(*found->second);
            }
        }
        return;
    }

    const auto identity = p.find("uuid");
    const auto uuid = identity != p.end() && identity->is_number_unsigned() ? identity->get<std::uint64_t>() : 0;

    if (command == CtrlCommand::RelayOffer)
    {
        if (!uuid)
        {
            PROXY_ERROR_PRINT("Invalid relay.offer node=%s reason=missing or invalid uuid", route.node.c_str());
            return;
        }
        try
        {
            const auto service = config::message_service(p);
            const auto target = services_.find(service);
            if (target == services_.end() || target->second->protocol != protocol)
            {
                send_control(route, CtrlMessage(CtrlCommand::RelayReject,
                                                njson{{"uuid", uuid}, {"reason", relay_service_unavailable}}));
                return;
            }
            const auto [first, last] = endpoints_.equal_range({route.generation, route.node, uuid});
            if (std::any_of(first, last, [](const auto &entry) { return entry.second->producer(); }))
            {
                return;
            }
            if (at_capacity())
            {
                send_control(route, CtrlMessage(CtrlCommand::RelayReject,
                                                njson{{"uuid", uuid}, {"reason", "relay capacity reached"}}));
                return;
            }
            auto relay = make_producer({agent_.allocate_relay_request(), {service, protocol}, {},
                                        Clock::now() + config_.relay_open_timeout});
            relay->target = target->second;
            relay->server = route;
            relay->install_endpoint(p, uuid);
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

    const auto [first, last] = endpoints_.equal_range({route.generation, route.node, uuid});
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

bool Forwarder::send_control(const ServerRoute &route, CtrlMessage message) const
{
    if (route.generation != generation_)
    {
        return false;
    }
    auto channel = route.channel.lock();
    if (!channel)
    {
        return false;
    }

    (*message.params)["node_id"] = route.node;
    channel->send(std::move(message));
    return true;
}

void Forwarder::relay_finished(AgentSession &relay)
{
    if (relay.endpoint)
    {
        const auto [first, last] = endpoints_.equal_range({relay.generation, relay.server.node, relay.endpoint->uuid});
        const auto found = std::find_if(first, last, [&](const auto &entry) { return entry.second == &relay; });
        if (found != last)
        {
            endpoints_.erase(found);
        }
    }
    relay.on_finish();
    relays_.erase(relay.request);
}
