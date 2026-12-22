#include "agent_control.h"
#include "agent_routing.h"
#include "forwarder.h"
#include "node_connection.h"
#include <algorithm>

static constexpr auto maintenance_interval = std::chrono::seconds(5);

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
    clear_registration();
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
    auto next_poll = Clock::now() + maintenance_interval;
    while (running_)
    {
        const auto now = Clock::now();
        if (now >= registration_due_)
            send_registration(now);
        if (now >= next_poll)
        {
            next_poll = now + maintenance_interval;
            poll_discovery();
        }

        // Producers sample only the primary. Only consumers query topology and services.
        try
        {
            if (!co_await routing_.refresh_probes())
                continue;
        }
        catch (const std::exception &exception)
        {
            PROXY_ERROR_PRINT("Routing refresh failed reason=%s", exception.what());
        }
        if (!running_)
            break;

        discovery_timer_.expires_at(std::min(next_poll, registration_due_));
        const auto [error] = co_await discovery_timer_.async_wait(use_nothrow_awaitable);
        if (error && error != asio::error::operation_aborted)
        {
            break;
        }
    }
}

void AgentControl::poll_discovery()
{
    if (config_.forwards.empty() || !connection_.ready())
        return;

    for (auto &[service, location] : service_locations_)
    {
        if (location.node.empty())
            request_location(service, location);
    }

    const auto now = AgentRouting::Clock::now();
    if (!routing_.request_pending(now))
    {
        const auto request = allocate_request_id();
        routing_.begin_request(request, now);
        connection_.send(CtrlMessage{CtrlCommand::TopologyQuery, njson{{"request_id", request}}});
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

void AgentControl::clear_registration()
{
    registrations_.clear();
    registration_request_ = 0;
    registration_due_ = Clock::time_point::max();
}

void AgentControl::send_registration(Clock::time_point now)
{
    if (registrations_.empty() || !connection_.ready())
        return;

    if (registration_request_)
        PROXY_ERROR_PRINT("Registration reply timed out node=%s count=%zu", connection_.node_id().c_str(),
                          registrations_.size());

    auto services = njson::array();
    for (const auto &[service, _] : registrations_)
        services.push_back(njson{{"service", service.service}, {"protocol", relay_protocol_name(service.protocol)}});

    registration_request_ = allocate_request_id();
    registration_due_ = now + maintenance_interval;
    connection_.send(CtrlMessage{CtrlCommand::ServiceRegister,
                                 njson{{"request_id", registration_request_}, {"services", std::move(services)}}});
}

void AgentControl::registration_result(const njson &params, Clock::time_point now)
{
    const auto request = config::require_unsigned(params, "request_id", true);
    if (request != registration_request_)
    {
        PROXY_DEBUG_PRINT("Unmatched registration result request=%llu", static_cast<unsigned long long>(request));
        return;
    }

    // Only a complete, unambiguous error list can confirm the omitted services.
    const auto &errors = params.at("errors");
    if (!errors.is_array())
        throw std::invalid_argument("Invalid service.result errors");

    struct Failure
    {
        std::string code;
        std::string reason;
    };
    std::unordered_map<ServiceKey, Failure> failures;
    bool stopped = false;
    for (const auto &error : errors)
    {
        ServiceKey key{config::message_service(error), config::message_protocol(error)};
        Failure failure{config::optional_string(error, "code", ""),
                        config::optional_string(error, "reason", "registration rejected")};
        if (failure.code == "session_limit" || failure.code == "registry_stopped")
            stopped = true;
        if (!registrations_.contains(key) || !failures.emplace(std::move(key), std::move(failure)).second)
        {
            PROXY_ERROR_PRINT("Unexpected or duplicate service in registration result");
            return;
        }
    }

    for (auto it = registrations_.begin(); it != registrations_.end();)
    {
        auto &[key, deadline] = *it;
        const auto protocol = relay_protocol_name(key.protocol);
        const auto failure = failures.find(key);
        if (failure == failures.end())
        {
            PROXY_INFO_PRINT("Service registered service=%s/%s -> %s", key.service.c_str(), protocol.data(),
                             connection_.node_id().c_str());
            it = registrations_.erase(it);
            continue;
        }

        const auto &[code, reason] = failure->second;
        if (code == "name_conflict" && deadline == Clock::time_point::max())
            deadline = now + config_.channel.heartbeat_timeout;
        if (code == "global_limit" || (code == "name_conflict" && now < deadline))
        {
            if (!stopped)
                PROXY_DEBUG_PRINT("Service registration deferred service=%s/%s reason=%s", key.service.c_str(),
                                  protocol.data(), reason.c_str());
            ++it;
            continue;
        }
        PROXY_ERROR_PRINT("Service registration rejected service=%s/%s node=%s code=%s reason=%s", key.service.c_str(),
                          protocol.data(), connection_.node_id().c_str(), code.c_str(), reason.c_str());
        it = registrations_.erase(it);
    }
    if (stopped && !registrations_.empty())
    {
        PROXY_ERROR_PRINT("Service registration stopped node=%s abandoned_retries=%zu",
                          connection_.node_id().c_str(), registrations_.size());
        registrations_.clear();
    }
    registration_request_ = 0;
    registration_due_ = registrations_.empty() ? Clock::time_point::max() : now + maintenance_interval;
}

void AgentControl::connection_ready()
{
    for (const auto &service : config_.services)
        registrations_.emplace(ServiceKey{service.name, service.protocol}, Clock::time_point::max());
    send_registration(Clock::now());
    update_probe_targets();
    poll_discovery();
}

void AgentControl::connection_closed()
{
    clear_registration();
    asio::post(transfer_executor_, [&forwarder = forwarder_] { forwarder.control_disconnected(); });
    routing_.invalidate_snapshot();
    discovery_timer_.cancel();
    for (auto &[service, location] : service_locations_)
    {
        location = ServiceLocation{};
    }
}

void AgentControl::request_location(const ServiceKey &service, ServiceLocation &location)
{
    location = {};
    location.request = allocate_request_id();
    connection_.send(CtrlMessage{CtrlCommand::ServiceLookup,
                                 njson{{"request_id", location.request},
                                       {"service", service.service},
                                       {"protocol", relay_protocol_name(service.protocol)}}});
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
        if (reason == relay_service_unavailable || reason == relay_protocol_mismatch)
        {
            const ServiceKey service{config::message_service(params), config::message_protocol(params)};
            const auto destination = service_locations_.find(service);
            const auto failed_destination =
                config::optional_string(params, "destination", params.at("node_id").get<std::string>());
            if (destination != service_locations_.end() && destination->second.node == failed_destination)
            {
                request_location(service, destination->second);
                update_probe_targets();
                asio::post(transfer_executor_, [&forwarder = forwarder_, service, reason] {
                    forwarder.clear_service(service, reason);
                });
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
            const auto changes = routing_.accept_snapshot(params, AgentRouting::Clock::now(), connection_.node_id());
            if (!changes)
            {
                return;
            }
            if (changes->targets)
            {
                discovery_timer_.cancel();
            }
            if (changes->sessions)
            {
                auto nodes = routing_.members();
                for (auto &[service, location] : service_locations_)
                {
                    if (!location.node.empty() && !nodes.contains(location.node))
                    {
                        request_location(service, location);
                    }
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

    case CtrlCommand::ServiceResult:
        registration_result(params, Clock::now());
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
        throw std::runtime_error(relay_service_unavailable);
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
