#include "agent_control.h"
#include "agent_routing.h"
#include "forwarder.h"
#include "node_connection.h"
#include <asio/experimental/parallel_group.hpp>
#include <limits>

static constexpr auto maintenance_interval = std::chrono::seconds(5);

AgentControl::AgentControl(asio::any_io_executor control_executor, const AgentConfig &config,
                           NodeConnection &connection, AgentRouting &routing, Forwarder &streams,
                           Forwarder &datagrams, std::shared_ptr<const Revocations> &policy)
    : control_executor_(std::move(control_executor)), config_(config), routing_(routing), streams_(streams),
      datagrams_(datagrams), policy_(policy),
      connection_(connection), discovery_timer_(control_executor_),
      registration_timer_(control_executor_, Clock::time_point::max())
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
    asio::co_spawn(control_executor_, discovery_loop(), [this](std::exception_ptr failure) {
        if (failure && running_)
        {
            PROXY_ERROR_PRINT("Discovery stopped reason=%s", exception_description(failure).c_str());
        }
    });
}

void AgentControl::stop()
{
    running_ = false;
    clear_registration();
    discovery_timer_.cancel();
}

asio::awaitable<void> AgentControl::discovery_loop()
{
    auto next_topology = Clock::now() + maintenance_interval;
    auto next_poll = next_topology;
    while (running_)
    {
        const auto now = Clock::now();
        if (now >= next_poll)
        {
            // A lookup just before maintenance must keep its full reply window.
            const bool query_topology = now >= next_topology;
            const auto next_lookup = poll_discovery(query_topology);
            if (query_topology)
            {
                next_topology = Clock::now() + maintenance_interval;
            }
            next_poll = std::min(next_topology, next_lookup);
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

        discovery_timer_.expires_at(next_poll);
        const auto [error] = co_await discovery_timer_.async_wait(use_nothrow_awaitable);
        if (error && error != asio::error::operation_aborted)
        {
            break;
        }
    }
}

AgentControl::Clock::time_point AgentControl::poll_discovery(bool query_topology)
{
    auto next_lookup = Clock::time_point::max();
    if (config_.forwards.empty() || !connection_.ready())
        return next_lookup;

    const auto now = Clock::now();
    for (auto &[service, location] : service_locations_)
    {
        if ((location.node.empty() || location.request) && now >= location.recheck_after)
        {
            request_location(service, location, now);
        }
        if (location.request)
        {
            next_lookup = std::min(next_lookup, location.recheck_after);
        }
    }

    if (query_topology && !routing_.request_pending(now))
    {
        const auto request = allocate_request_id(next_request_id_);
        routing_.begin_request(request, now);
        connection_.send(CtrlMessage{CtrlCommand::TopologyQuery, njson{{"request_id", request}}});
    }
    return next_lookup;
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
    registration_timer_.expires_at(Clock::time_point::max());
}

void AgentControl::schedule_registration(Clock::time_point now)
{
    const auto due = now + maintenance_interval;
    registration_timer_.expires_at(due);
    registration_timer_.async_wait([this, due](asio::error_code error) {
        // A reply or reconnect may have rearmed the timer after this completion was queued.
        if (!error && registration_timer_.expiry() == due)
            send_registration(Clock::now());
    });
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

    registration_request_ = allocate_request_id(next_request_id_);
    schedule_registration(now);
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
    }
    if (stopped || registrations_.empty())
    {
        clear_registration();
        return;
    }
    registration_request_ = 0;
    schedule_registration(now);
}

asio::awaitable<void> AgentControl::apply_revocations(const njson &policy)
{
    const auto generation = connection_.generation();
    auto next = std::make_shared<Revocations>(*policy_);
    if (next->apply(policy, config_.revoked_file))
    {
        policy_ = std::move(next);
    }

    const auto [order, tcp_error, tcp_version, udp_error, udp_version] =
        co_await asio::experimental::make_parallel_group(
            asio::co_spawn(streams_.executor(), streams_.apply_revocations(generation, policy_), asio::deferred),
            asio::co_spawn(datagrams_.executor(), datagrams_.apply_revocations(generation, policy_), asio::deferred))
            .async_wait(asio::experimental::wait_for_all(), asio::use_awaitable);
    if (!running_ || generation != connection_.generation())
    {
        throw asio::system_error(asio::error::operation_aborted);
    }
    if (tcp_error)
    {
        std::rethrow_exception(tcp_error);
    }
    if (udp_error)
    {
        std::rethrow_exception(udp_error);
    }
    if (tcp_version != policy_->version() || udp_version != policy_->version())
    {
        throw std::runtime_error("incomplete revocation update");
    }
}

Forwarder &AgentControl::transport(RelayProtocol protocol) const
{
    return is_datagram(protocol) ? datagrams_ : streams_;
}

void AgentControl::connection_ready()
{
    for (const auto &service : config_.services)
        registrations_.emplace(ServiceKey{service.name, service.protocol}, Clock::time_point::max());
    send_registration(Clock::now());
    update_probe_targets();
    poll_discovery(true);
}

void AgentControl::connection_closed()
{
    clear_registration();
    const auto generation = connection_.generation();
    for (auto *forwarder : {&streams_, &datagrams_})
    {
        asio::post(forwarder->executor(), [forwarder, generation] { forwarder->control_disconnected(generation); });
    }
    routing_.invalidate_snapshot();
    discovery_timer_.cancel();
    for (auto &[service, location] : service_locations_)
    {
        location = ServiceLocation{};
    }
}

void AgentControl::request_location(const ServiceKey &service, ServiceLocation &location, Clock::time_point now)
{
    location.recheck_after = now + maintenance_interval;
    location.request = allocate_request_id(next_request_id_);
    connection_.send(CtrlMessage{CtrlCommand::ServiceLookup,
                                 njson{{"request_id", location.request},
                                       {"service", service.service},
                                       {"protocol", relay_protocol_name(service.protocol)}}});
}

AgentControl::ServiceLocation *AgentControl::current_location(std::uint64_t generation, const ServiceKey &service,
                                                             const std::string &destination)
{
    if (!running_ || !connection_.ready() || generation != connection_.generation() || destination.empty())
    {
        return nullptr;
    }
    const auto found = service_locations_.find(service);
    return found != service_locations_.end() && found->second.node == destination ? &found->second : nullptr;
}

void AgentControl::recheck_service(std::uint64_t generation, const ServiceKey &service, const std::string &destination)
{
    auto *location = current_location(generation, service, destination);
    if (!location || location->request || Clock::now() < location->recheck_after)
    {
        return;
    }
    request_location(service, *location);
}

bool AgentControl::update_service_address(ServiceLocation &location, std::uint64_t request, const std::string &address)
{
    // A newly located service can join a Node whose other lookup completed first.
    // Request IDs are allocated in send order on control_io and skip zero on wrap.
    if (!location.address_request)
    {
        for (const auto &[_, other] : service_locations_)
        {
            if (other.node == location.node && other.address_request)
            {
                location.address = other.address;
                location.address_request = other.address_request;
                break;
            }
        }
    }
    if (location.address_request && request - location.address_request > std::numeric_limits<std::uint64_t>::max() / 2)
    {
        return false;
    }

    // Advance the ordering even if the address is unchanged. Leave each service's
    // pending request and cooldown intact, including those of the other transport.
    const bool changed = location.address != address;
    for (auto &[_, other] : service_locations_)
    {
        if (other.node == location.node)
        {
            other.address_request = request;
            if (changed)
                other.address = address;
        }
    }
    return changed;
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
    auto &location = desired->second;
    const auto &address = addresses.address_for(config_.network_label);
    const bool moved = location.node != node;
    if (moved)
    {
        location = ServiceLocation{0, node, {}};
    }
    location.request = 0;
    const bool address_changed = update_service_address(location, request, address);
    if (!moved)
    {
        if (address_changed)
        {
            update_probe_targets();
        }
        return;
    }
    PROXY_INFO_PRINT("Service located service=%s/%s -> %s@%s", service.service.c_str(),
                     relay_protocol_name(service.protocol).data(), node.c_str(),
                     location.address.c_str());
    update_probe_targets();
    auto &forwarder = transport(service.protocol);
    asio::post(forwarder.executor(), [&forwarder, generation = connection_.generation(),
                                      service = std::move(service), node = std::move(node)]() mutable {
        if (generation == forwarder.generation())
        {
            forwarder.set_service(std::move(service), std::move(node));
        }
    });
}

void AgentControl::service_failed(std::uint64_t generation, const ServiceKey &service,
                                  const std::string &destination, const std::string &reason)
{
    auto *location = current_location(generation, service, destination);
    if (!location)
    {
        return;
    }
    *location = {};
    request_location(service, *location);
    update_probe_targets();
    auto &forwarder = transport(service.protocol);
    asio::post(forwarder.executor(), [&forwarder, generation, service, reason] {
        if (generation == forwarder.generation())
        {
            forwarder.clear_service(service, reason);
        }
    });
}

void AgentControl::handle_control_message(CtrlCommand command, CtrlMessage message)
{
    const auto &params = config::message_params(message);
    switch (command)
    {
    case CtrlCommand::RelayError:
    case CtrlCommand::RelayOffer:
    case CtrlCommand::RelayOpened:
    case CtrlCommand::RelayReady:
    case CtrlCommand::RelayClosed: {
        auto route = connection_.route(config::required_string(params, "node_id", message.command));
        const auto protocol = config::required_protocol(params, message.command);
        auto &forwarder = transport(protocol);
        asio::post(forwarder.executor(), [&forwarder, route = std::move(route), command, protocol,
                                          params = std::move(*message.params)] {
            forwarder.relay_message(route, command, protocol, params);
        });
        return;
    }

    case CtrlCommand::TopologySnapshot: {
        try
        {
            const auto actions = routing_.accept_snapshot(params, AgentRouting::Clock::now(), connection_.node_id());
            if (!actions)
            {
                return;
            }
            if (actions->refresh_probes)
            {
                discovery_timer_.cancel();
            }
            if (actions->revalidate_sessions)
            {
                auto nodes = routing_.members();
                const auto now = Clock::now();
                for (auto &[service, location] : service_locations_)
                {
                    if (!location.node.empty() && !nodes.contains(location.node))
                    {
                        location = {};
                        request_location(service, location, now);
                    }
                }
                auto members = std::make_shared<const std::unordered_set<std::string>>(std::move(nodes));
                const auto generation = connection_.generation();
                for (auto *forwarder : {&streams_, &datagrams_})
                {
                    asio::post(forwarder->executor(), [forwarder, members, generation, epoch = routing_.epoch()] {
                        if (generation == forwarder->generation())
                        {
                            forwarder->retain_nodes(*members, epoch);
                        }
                    });
                }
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
    auto route = primary.route(path.size() > 1 ? path.front() : std::move(destination));
    co_return RelaySelection{std::move(route), std::move(path), routing_.epoch()};
}
