#include "agent_control.h"
#include "agent_routing.h"
#include "forwarder.h"
#include "node_connection.h"

AgentControl::AgentControl(asio::any_io_executor control_executor, asio::any_io_executor transfer_executor,
                           const AgentConfig &config, NodeConnection &connection, AgentRouting &routing,
                           Forwarder &forwarder)
    : control_executor_(std::move(control_executor)), transfer_executor_(std::move(transfer_executor)), config_(config),
      routing_(routing), forwarder_(forwarder), connection_(connection), discovery_timer_(control_executor_),
      discovery_done_(control_executor_)
{
    for (const auto &forward : config_.forwards)
    {
        service_locations_.try_emplace(ServiceKey{forward.service, forward.protocol});
    }
}

void AgentControl::start()
{
    running_ = true;
    if (config_.forwards.empty() && config_.services.empty())
    {
        return;
    }
    discovery_active_ = true;
    try
    {
        asio::co_spawn(control_executor_, discovery_loop(), [this](std::exception_ptr failure) {
            if (failure && running_)
            {
                PROXY_ERROR_PRINT("Discovery stopped reason=%s", exception_description(failure).c_str());
            }
            discovery_active_ = false;
            discovery_done_.notify_all();
        });
    }
    catch (...)
    {
        discovery_active_ = false;
        throw;
    }
}

void AgentControl::stop()
{
    running_ = false;
    registrations_.clear();
    discovery_timer_.cancel();
}

asio::awaitable<void> AgentControl::close()
{
    if (discovery_active_ && !co_await discovery_done_.wait())
    {
        throw asio::system_error(asio::error::operation_aborted);
    }
}

asio::awaitable<void> AgentControl::discovery_loop()
{
    constexpr auto interval = std::chrono::seconds(5);
    auto next_poll = Clock::now() + interval;
    while (running_)
    {
        const auto now = Clock::now();
        if (now >= next_poll)
        {
            next_poll = now + interval;
            for (auto &[service, registration] : registrations_)
            {
                if (!registration.request)
                    register_service(service, registration);
            }
            if (!config_.forwards.empty())
            {
                query_topology();
                query_services(true);
            }
        }

        if (!config_.forwards.empty())
        {
            try
            {
                if (!co_await routing_.refresh_probes())
                {
                    continue;
                }
            }
            catch (const std::exception &exception)
            {
                PROXY_ERROR_PRINT("Routing refresh failed reason=%s", exception.what());
            }
            if (!running_)
            {
                break;
            }
        }

        // A Producer without forwards can sleep until a rejection needs a retry.
        if (config_.forwards.empty())
            next_poll = registrations_.empty() ? Clock::time_point::max() : Clock::now() + interval;
        discovery_timer_.expires_at(next_poll);
        const auto [error] = co_await discovery_timer_.async_wait(use_nothrow_awaitable);
        if (error && error != asio::error::operation_aborted)
        {
            break;
        }
    }
}

void AgentControl::query_topology()
{
    const auto &primary = connection_;
    const auto now = AgentRouting::Clock::now();
    if (primary.ready() && !routing_.request_pending(now))
    {
        const auto request = allocate_request_id();
        routing_.begin_request(request, now);
        primary.send(CtrlMessage{CtrlCommand::TopologyQuery, njson{{"request_id", request}}});
    }
}

void AgentControl::update_probe_targets()
{
    const auto &primary = connection_;
    ProbeSet::Targets targets;
    if (primary.ready())
    {
        targets.emplace(primary.node_id(), primary.address());
    }
    for (const auto &[service, location] : service_locations_)
    {
        if (!location.node.empty())
        {
            targets.try_emplace(location.node, location.address);
        }
    }

    if (routing_.set_required_targets(std::move(targets)))
    {
        discovery_timer_.cancel();
    }
}

void AgentControl::register_service(const ServiceKey &service, Registration &registration)
{
    registration.request = allocate_request_id();
    connection_.send(CtrlMessage{CtrlCommand::ServiceRegister,
                                 njson{{"request_id", registration.request},
                                       {"service", service.service},
                                       {"protocol", relay_protocol_name(service.protocol)}}});
}

void AgentControl::registration_reply(CtrlCommand command, const njson &params)
{
    const auto request = config::optional_unsigned(params, "request_id").value_or(0);
    if (!request || !params.contains("service") || !params.contains("protocol"))
    {
        PROXY_DEBUG_PRINT("Unmatched registration reply reason=%s",
                          config::optional_string(params, "reason", "").c_str());
        return;
    }
    const ServiceKey service{config::message_service(params), config::message_protocol(params)};
    const auto pending = registrations_.find(service);
    if (pending == registrations_.end() || pending->second.request != request)
    {
        return;
    }
    const auto protocol = relay_protocol_name(service.protocol);
    if (command == CtrlCommand::ServiceOk)
    {
        registrations_.erase(pending);
        PROXY_INFO_PRINT("Service registered service=%s/%s -> %s", service.service.c_str(), protocol.data(),
                         connection_.node_id().c_str());
        return;
    }

    const auto reason = config::optional_string(params, "reason", "registration rejected");
    const auto code = config::optional_string(params, "code", "");
    auto &registration = pending->second;
    const auto now = Clock::now();
    if (code == "name_conflict" && registration.conflict_deadline == Clock::time_point::max())
        registration.conflict_deadline = now + config_.channel.heartbeat_timeout;

    if (code == "global_limit" || (code == "name_conflict" && now < registration.conflict_deadline))
    {
        registration.request = 0;
        if (discovery_timer_.expiry() == Clock::time_point::max())
            discovery_timer_.cancel();
        PROXY_DEBUG_PRINT("Service registration deferred service=%s/%s reason=%s", service.service.c_str(),
                          protocol.data(), reason.c_str());
        return;
    }
    registrations_.erase(pending);
    PROXY_ERROR_PRINT("Service registration rejected service=%s/%s node=%s reason=%s", service.service.c_str(),
                      protocol.data(), connection_.node_id().c_str(), reason.c_str());
}

void AgentControl::connection_ready()
{
    for (const auto &service : config_.services)
    {
        const ServiceKey key{service.name, service.protocol};
        register_service(key, registrations_[key]);
    }

    if (!config_.forwards.empty())
    {
        update_probe_targets();
        query_services();
        query_topology();
    }
}

void AgentControl::connection_closed()
{
    registrations_.clear();
    asio::post(transfer_executor_, [&forwarder = forwarder_] { forwarder.control_disconnected(); });
    if (config_.forwards.empty())
    {
        return;
    }

    routing_.invalidate_snapshot();
    for (auto &[service, location] : service_locations_)
    {
        location = ServiceLocation{};
    }
}

void AgentControl::query_services(bool refresh)
{
    const auto &primary = connection_;
    if (!primary.ready())
    {
        return;
    }

    for (auto &[service, location] : service_locations_)
    {
        if (!location.node.empty() || (location.request && !refresh))
        {
            continue;
        }
        location.request = allocate_request_id();
        primary.send(
            CtrlMessage{CtrlCommand::ServiceLookup, njson{{"request_id", location.request},
                                                          {"service", service.service},
                                                          {"protocol", relay_protocol_name(service.protocol)}}});
    }
}

void AgentControl::locate_service(const njson &params)
{
    const auto request = config::require_unsigned(params, "request_id");
    ServiceKey service{config::message_service(params), config::message_protocol(params)};
    const auto desired = service_locations_.find(service);
    if (desired == service_locations_.end() || !request || desired->second.request != request)
    {
        return;
    }
    auto node = config::required_string(params, "node_id", "service.located");
    auto addresses = NodeAddress::from_params(params, "service.located");
    desired->second = ServiceLocation{0, node, addresses.address_for(config_.network_label)};
    PROXY_INFO_PRINT("Service located service=%s/%s -> %s@%s", service.service.c_str(),
                     relay_protocol_name(service.protocol).data(), node.c_str(),
                     desired->second.address.c_str());
    update_probe_targets();
    asio::post(transfer_executor_,
               [&forwarder = forwarder_, service = std::move(service), node = std::move(node)]() mutable {
                   forwarder.set_service(std::move(service), std::move(node));
               });
}

void AgentControl::handle_control_message(CtrlMessage message)
{
    const auto &params = config::message_params(message);
    const auto command = message.type();
    switch (command)
    {
    case CtrlCommand::RelayError: {
        const auto reason = config::optional_string(params, "reason", "relay failed");
        if (reason == relay_reason::service_unavailable || reason == relay_reason::protocol_mismatch)
        {
            const ServiceKey service{config::message_service(params), config::message_protocol(params)};
            const auto destination = service_locations_.find(service);
            const auto failed_destination =
                config::optional_string(params, "destination", params.at("node_id").get<std::string>());
            if (destination != service_locations_.end() && destination->second.node == failed_destination)
            {
                destination->second = ServiceLocation{};
                update_probe_targets();
                asio::post(transfer_executor_, [&forwarder = forwarder_, service, reason] {
                    forwarder.clear_service(service, reason);
                });
                query_services();
            }
        }
        [[fallthrough]];
    }
    case CtrlCommand::RelayOffer:
    case CtrlCommand::RelayOpened:
    case CtrlCommand::RelayReady:
    case CtrlCommand::RelayClosed: {
        auto route = connection_.route();
        route.node = params.at("node_id").get<std::string>();
        asio::post(transfer_executor_,
                   [&forwarder = forwarder_, route = std::move(route), message = std::move(message)]() mutable {
                       forwarder.relay_message(std::move(route), std::move(message));
                   });
        return;
    }

    case CtrlCommand::TopologySnapshot: {
        try
        {
            AgentRouting::SnapshotChanges changes;
            if (!routing_.accept_snapshot(params, AgentRouting::Clock::now(), &changes, connection_.node_id()))
            {
                return;
            }
            if (changes.targets)
            {
                discovery_timer_.cancel();
            }
            if (changes.sessions)
            {
                auto nodes = routing_.members();
                bool removed = false;
                for (auto &[service, location] : service_locations_)
                {
                    if (!location.node.empty() && !nodes.contains(location.node))
                    {
                        location = ServiceLocation{};
                        removed = true;
                    }
                }
                if (removed)
                {
                    query_services();
                }
                asio::post(transfer_executor_,
                           [&forwarder = forwarder_, nodes = std::move(nodes), epoch = routing_.epoch()] {
                               forwarder.retain_nodes(nodes, epoch);
                           });
            }
        }
        catch (const std::exception &exception)
        {
            PROXY_ERROR_PRINT("Topology rejected reason=%s", exception.what());
        }
        return;
    }

    case CtrlCommand::ServiceOk:
    case CtrlCommand::ServiceError:
        registration_reply(command, params);
        return;

    case CtrlCommand::ServiceLocated:
        locate_service(params);
        return;

    default:
        break;
    }
    PROXY_ERROR_PRINT("Server command rejected command=%s", message.command.c_str());
}

std::uint64_t AgentControl::allocate_request_id()
{
    const auto request_id = next_request_id_++;
    if (next_request_id_ == 0)
    {
        next_request_id_ = 1;
    }
    return request_id;
}

asio::awaitable<RelaySelection> AgentControl::select_relay(ServiceKey service, std::string destination,
                                                           std::chrono::steady_clock::time_point deadline,
                                                           std::vector<std::string> configured_path)
{
    const auto location = service_locations_.find(service);
    if (!running_ || location == service_locations_.end() || location->second.node != destination ||
        destination.empty())
    {
        throw std::runtime_error(relay_reason::service_unavailable);
    }
    if (std::chrono::steady_clock::now() >= deadline)
    {
        throw std::runtime_error("relay establishment timed out");
    }
    const auto &primary = connection_;
    if (!primary.ready())
    {
        throw std::runtime_error("primary control unavailable");
    }
    auto path = routing_.select_path(service, destination, configured_path);
    auto route = primary.route();
    route.node = path.size() > 1 ? path.front() : destination;
    co_return RelaySelection{std::move(route), std::move(path), routing_.epoch()};
}
