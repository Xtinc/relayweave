#include "agent_session.h"
#include "forwarder.h"
#include "relay_agent.h"
#include <algorithm>
#include <cassert>

using Clock = std::chrono::steady_clock;

void AgentSession::install_endpoint(const njson &p, std::uint64_t uuid)
{
    RelayEndpoint parsed;
    const auto addresses = NodeAddress::from_params(p, "relay endpoint");
    const auto &selected = addresses.select(owner.config.network_label);
    parsed.address = selected.address;
    PROXY_DEBUG_PRINT("Relay address selecting label=%s address=%s", selected.label.c_str(), parsed.address.c_str());
    parsed.port = config::message_data_port(p);
    parsed.uuid = uuid;
    parsed.ticket = config::require_unsigned(p, "ticket", true);
    const auto flow = config::optional_unsigned(p, "flow_id", true);
    configure(p, flow.has_value());
    endpoint = std::move(parsed);
}

AgentSession::AgentSession(Forwarder &owner, Start start)
    : request(start.request), owner(owner), service(std::move(start.service)), deadline(start.deadline),
      changed(owner.executor(), deadline), server{{}, {}, owner.generation()},
      destination(std::move(start.destination)), expiry(owner.executor()), expected_peer(start.expected_peer)
{
    owner.acquire_session();
}

AgentSession::~AgentSession()
{
    owner.release_session();
}

bool AgentSession::send_control(CtrlMessage message)
{
    return owner.send_control(server, std::move(message));
}

std::optional<AgentSession::EndpointKey> AgentSession::endpoint_key() const noexcept
{
    if (!endpoint)
    {
        return std::nullopt;
    }
    return EndpointKey{server.generation, server.node, endpoint->uuid};
}

void AgentSession::accept_offer(const AgentServiceConfig &service_config, ServerRoute route, const njson &params,
                                std::uint64_t uuid)
{
    assert(!endpoint && destination.empty() && route.generation == server.generation);
    install_endpoint(params, uuid);
    server = std::move(route);
    target = &service_config;
}

void AgentSession::recheck_peer()
{
    if (peer && owner.denied(*peer))
    {
        cancel("peer revoked");
    }
}

bool AgentSession::depends_on_service() const
{
    return !producer() && (!ready() || is_datagram(service.protocol));
}

void AgentSession::service_removed(const ServiceKey &key, const std::string &cause)
{
    if (depends_on_service() && service == key)
    {
        cancel(cause);
    }
}

void AgentSession::control_disconnected(std::uint64_t retired)
{
    if (server.generation == retired)
    {
        cancel("primary control disconnected");
    }
}

void AgentSession::retain_nodes(const std::unordered_set<std::string> &nodes, std::uint64_t current_epoch)
{
    if (!producer() && !ready() && multi_hop && epoch != current_epoch)
    {
        cancel("topology epoch changed");
    }
    else if (!server.node.empty() && !nodes.contains(server.node))
    {
        cancel("business node unavailable");
    }
    else if (depends_on_service() && !nodes.contains(destination))
    {
        cancel("service node unavailable");
    }
}

bool AgentSession::cancel(std::string cause)
{
    const bool first = !cancelled();
    if (first)
    {
        reason = cause.empty() ? "relay cancelled" : std::move(cause);
    }
    close_io();
    return first;
}

void AgentSession::fail(std::string cause)
{
    if (!cancel(cause.empty() ? "relay failed" : std::move(cause)))
    {
        return;
    }

    const auto uuid = endpoint ? endpoint->uuid : 0;
    PROXY_ERROR_PRINT("Relay failed %s %s service=%s request_id=%llu uuid=%llu reason=%s",
                      relay_protocol_name(service.protocol).data(), producer() ? "producer" : "consumer",
                      service.service.c_str(), static_cast<unsigned long long>(request),
                      static_cast<unsigned long long>(uuid), reason.c_str());
}

void AgentSession::close_io()
{
    if (io_closed)
    {
        return;
    }
    changed.cancel();
    expiry.cancel();
    close_transport();
    io_closed = true;
}

std::optional<AgentSession::EndpointKey> AgentSession::deliver(CtrlCommand command, RelayProtocol protocol,
                                                               const njson &p)
{
    if (service.protocol != protocol)
    {
        PROXY_ERROR_PRINT("Relay protocol mismatch command=%s node=%s", ctrl_command_name(command).data(),
                          server.node.c_str());
        return std::nullopt;
    }
    if (node_closed)
    {
        return std::nullopt;
    }
    if (command == CtrlCommand::RelayError || command == CtrlCommand::RelayClosed)
    {
        handle_terminal(command, p);
        return std::nullopt;
    }
    if (cancelled())
    {
        return std::nullopt;
    }

    if (command == CtrlCommand::RelayOpened && !endpoint)
    {
        if (multi_hop && config::require_unsigned(p, "epoch", true) != epoch)
        {
            throw std::invalid_argument("relay opened in a different topology epoch");
        }
        install_endpoint(p, config::require_unsigned(p, "uuid", true));
        changed.cancel();
        return endpoint_key();
    }
    if (command == CtrlCommand::RelayReady && !tunnel_ready())
    {
        activate(p);
        phase = Phase::TunnelReady;
        changed.cancel();
    }
    return std::nullopt;
}

void AgentSession::handle_terminal(CtrlCommand command, const njson &p)
{
    const bool error = command == CtrlCommand::RelayError;
    auto cause = config::optional_string(p, "reason", error ? "relay failed" : "relay closed");
    const auto stage = p.find("stage");
    if (stage != p.end() && !stage->is_string())
    {
        throw std::invalid_argument("stage must be a string");
    }

    if (error && (cause == relay_service_unavailable || cause == relay_protocol_mismatch))
    {
        if (config::message_service(p) != service.service)
        {
            throw std::invalid_argument("relay.error service mismatch");
        }
        if (config::optional_string(p, "destination", server.node) == destination)
        {
            owner.agent.service_failed(server.generation, service, destination, cause);
        }
    }

    node_closed = true;
    if (cancelled() || (!error && tunnel_ready() && !is_datagram(service.protocol) && cause == relay_stream_complete))
    {
        return;
    }
    if (stage != p.end())
    {
        cause = stage->get_ref<const std::string &>() + ": " + cause;
    }
    if (!producer() && tunnel_ready() && !ready() && is_encrypted(service.protocol))
    {
        fail(std::string(peer ? "waiting for service confirmation: " : "business handshake: ") + cause);
    }
    else if (error)
    {
        fail(std::move(cause));
    }
    else
    {
        cancel(std::move(cause));
    }
}

void AgentSession::throw_if_cancelled() const
{
    if (cancelled())
    {
        throw asio::system_error(asio::error::operation_aborted);
    }
}

asio::awaitable<void> AgentSession::run(std::vector<std::string> configured_path)
{
    bool submitted = false;
    std::string stage = "select entry";
    try
    {
        if (!producer())
        {
            throw_if_cancelled();
            {
                auto selected = co_await owner.agent.select_relay(service, destination, deadline,
                                                                  std::move(configured_path));
                throw_if_cancelled();
                if (selected.server.generation != server.generation)
                {
                    throw std::runtime_error("primary changed during selection");
                }
                if (Clock::now() >= deadline)
                {
                    throw std::runtime_error("relay establishment timed out");
                }

                stage = "relay.open";
                server = std::move(selected.server);
                epoch = selected.epoch;
                multi_hop = selected.path.size() > 1;
                njson values{{"request_id", request},
                             {"service", service.service},
                             {"protocol", relay_protocol_name(service.protocol)}};
                if (multi_hop)
                {
                    values["path"] = selected.path;
                    values["epoch"] = epoch;
                }
                if (!send_control(CtrlMessage(CtrlCommand::RelayOpen, std::move(values))))
                {
                    throw std::runtime_error("primary control unavailable");
                }
            }

            submitted = true;
            while (!endpoint && !cancelled())
            {
                co_await changed.async_wait(use_nothrow_awaitable);
                if (Clock::now() >= deadline)
                {
                    if (!endpoint && !cancelled())
                    {
                        owner.agent.recheck_service(server.generation, service, destination);
                    }
                    throw std::runtime_error("relay establishment timed out");
                }
            }
        }

        throw_if_cancelled();
        stage = "attach";
        co_await attach();
        throw_if_cancelled();
        if (is_encrypted(service.protocol))
        {
            stage = is_datagram(service.protocol) ? "end-to-end DTLS" : "end-to-end TLS";
            co_await establish();
            throw_if_cancelled();
        }
        if (Clock::now() >= deadline)
        {
            throw std::runtime_error("relay establishment timed out");
        }
        phase = Phase::Ready;
        on_ready();
        PROXY_INFO_PRINT("Relay [+] %s %s service=%s uuid=%llu device=%s", relay_protocol_name(service.protocol).data(),
                         producer() ? "producer" : "consumer", service.service.c_str(),
                         static_cast<unsigned long long>(endpoint->uuid), peer ? peer->id.c_str() : "-");
        stage = "transfer";
        co_await transfer_data(stage);
    }
    catch (const std::exception &error)
    {
        auto cause = std::string(error.what());
        if (!ready() && Clock::now() >= deadline)
        {
            cause = "relay establishment deadline exceeded: " + cause;
        }
        if (!producer() && (stage == "end-to-end TLS" || stage == "end-to-end DTLS"))
        {
            stage += peer ? " waiting for service confirmation" : " handshake or peer verification";
        }
        fail(stage + ": " + cause);
    }

    const auto uuid = endpoint ? endpoint->uuid : 0;
    if (cancelled() && !node_closed && (submitted || producer()))
    {
        const auto *public_reason = is_encrypted(service.protocol) && !ready() ? "business setup failed" : reason.c_str();
        njson values{{uuid ? "uuid" : "request_id", uuid ? uuid : request}, {"reason", public_reason}};
        const auto command = producer() && !tunnel_ready() ? CtrlCommand::RelayReject : CtrlCommand::RelayCancel;
        send_control(CtrlMessage(command, std::move(values)));
    }
    if (ready())
    {
        PROXY_INFO_PRINT("Relay [x] %s %s service=%s uuid=%llu device=%s reason=%s",
                         relay_protocol_name(service.protocol).data(), producer() ? "producer" : "consumer",
                         service.service.c_str(), static_cast<unsigned long long>(uuid), peer ? peer->id.c_str() : "-",
                         !cancelled() ? relay_stream_complete : reason.c_str());
    }

    close_io();
}

asio::awaitable<void> AgentSession::attach()
{
    const auto control = server.channel.lock();
    if (!control)
    {
        throw std::runtime_error("primary control unavailable for attachment");
    }
    return attach_transport({producer() ? RelayAttach::Producer : RelayAttach::Consumer,
                             endpoint->uuid, endpoint->ticket, {}}, control->executor());
}

Clock::duration AgentSession::remaining(Clock::duration timeout) const
{
    throw_if_cancelled();
    const auto budget = deadline - Clock::now();
    if (budget <= Clock::duration::zero())
    {
        throw std::runtime_error("relay establishment timed out");
    }
    return std::min(budget, timeout);
}

void AgentSession::authorize(PeerIdentity identity)
{
    throw_if_cancelled();
    if (owner.denied(identity))
    {
        throw std::runtime_error("peer revoked or expired device=" + identity.id);
    }
    if (producer())
    {
        if (!target->allows(identity))
        {
            const auto &allowed = target->allowed_peer_ids;
            const auto mode = !identity.can_consume(service.protocol) ? "role-denied" :
                              !allowed ? "agent-only" : allowed->empty() ? "deny-all" : "allowlist";
            throw std::runtime_error("service denied device=" + identity.id + " role=" +
                                     peer_role_name(identity.role) + " mode=" + mode);
        }
    }
    else if (!identity.can_produce())
    {
        throw std::runtime_error("peer cannot produce device=" + identity.id + " role=" + peer_role_name(identity.role));
    }
    else if (identity.id != expected_peer)
    {
        throw std::runtime_error("peer_id mismatch expected=" + std::string(expected_peer) + " actual=" + identity.id);
    }

    peer = std::move(identity);
    expiry.expires_at(peer->expires_at);
    expiry.async_wait([weak = weak_from_this()](asio::error_code error) {
        if (error)
        {
            return;
        }
        if (auto relay = weak.lock())
        {
            relay->cancel("peer certificate expired");
        }
    });
}
