#include "agent_session.h"
#include "relay_agent.h"
#include <algorithm>
#include <cassert>

using Clock = std::chrono::steady_clock;

void AgentSession::install_endpoint(const njson &p, std::uint64_t uuid)
{
    RelayEndpoint parsed;
    const auto addresses = NodeAddress::from_params(p, "relay endpoint");
    const auto &selected = addresses.select(owner.config_.network_label);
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
    : owner(owner), generation(owner.generation()), request(start.request),
      service(std::move(start.service)), destination(std::move(start.destination)), deadline(start.deadline),
      changed(owner.executor(), deadline), expiry(owner.executor())
{
    assert(!owner.at_capacity());
    ++owner.live_sessions_;
}

AgentSession::~AgentSession()
{
    assert(owner.live_sessions_ > 0);
    --owner.live_sessions_;
}

bool AgentSession::cancel(std::string cause)
{
    const bool first = reason.empty();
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
    // Preserve the first reason even if shutdown needs another attempt.
    if (io_closed)
    {
        return;
    }
    changed.cancel();
    expiry.cancel();
    close_transport();
    io_closed = true;
}

void AgentSession::handle(CtrlCommand command, const njson &p)
{
    if (node_closed)
    {
        return;
    }

    if (command == CtrlCommand::RelayError || command == CtrlCommand::RelayClosed)
    {
        handle_terminal(command, p);
        return;
    }
    if (!reason.empty())
    {
        return;
    }

    if (command == CtrlCommand::RelayOpened && !endpoint)
    {
        if (multi_hop && config::require_unsigned(p, "epoch", true) != epoch)
        {
            throw std::invalid_argument("relay opened in a different topology epoch");
        }
        install_endpoint(p, config::require_unsigned(p, "uuid", true));
        changed.cancel();
    }
    else if (command == CtrlCommand::RelayReady && !tunnel_ready())
    {
        activate(p);
        phase = Phase::TunnelReady;
        changed.cancel();
    }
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

    // Validate all failure metadata before invalidating the service or acknowledging closure.
    if (error && (cause == relay_service_unavailable || cause == relay_protocol_mismatch))
    {
        if (config::message_service(p) != service.service)
        {
            throw std::invalid_argument("relay.error service mismatch");
        }
        if (config::optional_string(p, "destination", server.node) == destination)
        {
            owner.agent_.service_failed(generation, service, destination, cause);
        }
    }

    node_closed = true;
    if (!reason.empty() || (!error && tunnel_ready() && !is_datagram(service.protocol) && cause == relay_stream_complete))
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
    if (!reason.empty())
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
                auto selected = co_await owner.agent_.select_relay(service, destination, deadline, std::move(configured_path));
                throw_if_cancelled();
                if (selected.server.generation != generation)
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
                if (!owner.send_control(server, CtrlMessage(CtrlCommand::RelayOpen, std::move(values))))
                {
                    throw std::runtime_error("primary control unavailable");
                }
            }

            submitted = true;
            while (!endpoint && reason.empty())
            {
                co_await changed.async_wait(use_nothrow_awaitable);
                if (Clock::now() >= deadline)
                {
                    if (!endpoint && reason.empty())
                    {
                        owner.agent_.recheck_service(generation, service, destination);
                    }
                    throw std::runtime_error("relay establishment timed out");
                }
            }
        }

        throw_if_cancelled();
        stage = "attach";
        co_await attach();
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
        on_ready();
        phase = Phase::Ready;
        PROXY_INFO_PRINT("Relay [+] %s %s service=%s device=%s uuid=%llu", relay_protocol_name(service.protocol).data(),
                         producer() ? "producer" : "consumer", service.service.c_str(), peer ? peer->id.c_str() : "-",
                         static_cast<unsigned long long>(endpoint->uuid));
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
    if (!reason.empty() && !node_closed && (submitted || producer()))
    {
        const auto *public_reason = is_encrypted(service.protocol) && !ready() ? "business setup failed" : reason.c_str();
        njson values{{uuid ? "uuid" : "request_id", uuid ? uuid : request}, {"reason", public_reason}};
        owner.send_control(server, CtrlMessage(producer() && !tunnel_ready() ? CtrlCommand::RelayReject
                                                                                       : CtrlCommand::RelayCancel,
                                                         std::move(values)));
    }
    if (ready())
    {
        PROXY_INFO_PRINT("Relay [x] %s %s service=%s device=%s uuid=%llu reason=%s", relay_protocol_name(service.protocol).data(),
                         producer() ? "producer" : "consumer", service.service.c_str(), peer ? peer->id.c_str() : "-",
                         static_cast<unsigned long long>(uuid), reason.empty() ? relay_stream_complete : reason.c_str());
    }

    close_io();
}

asio::awaitable<void> AgentSession::attach()
{
    asio::any_io_executor probes;
    {
        const auto control = server.channel.lock();
        if (!control)
        {
            throw std::runtime_error("primary control unavailable for attachment");
        }
        probes = control->executor();
    }
    RelayAttach attachment{producer() ? RelayAttach::Producer : RelayAttach::Consumer,
                           endpoint->uuid, endpoint->ticket, {}};
    co_await attach_transport(attachment, std::move(probes));

    while (!tunnel_ready() && reason.empty())
    {
        if (Clock::now() >= deadline)
        {
            throw std::runtime_error("relay.ready timed out");
        }
        changed.expires_at(deadline);
        co_await changed.async_wait(use_nothrow_awaitable);
    }

    throw_if_cancelled();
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
    if (owner.revocations_->denied(identity))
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
