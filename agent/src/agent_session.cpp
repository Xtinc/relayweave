#include "icmp.h"
#include "platform.h"
#include "agent_session.h"
#include "relay_agent.h"
#include "xfr_channel.h"
#include <algorithm>

using Clock = std::chrono::steady_clock;

void AgentSession::install_endpoint(const njson &p)
{
    RelayEndpoint parsed;
    const auto addresses = NodeAddress::from_params(p, "relay endpoint");
    const auto &selected = addresses.select(owner.config_.network_label);
    parsed.address = selected.address;
    PROXY_DEBUG_PRINT("Relay address selecting label=%s address=%s", selected.label.c_str(), parsed.address.c_str());
    parsed.port = config::message_data_port(p);
    parsed.uuid = config::require_unsigned(p, "uuid", true);
    parsed.ticket = config::require_unsigned(p, "ticket", true);
    const auto flow = config::optional_unsigned(p, "flow_id", true);
    if (auto *udp = std::get_if<DatagramData>(&data))
    {
        const auto header = DatagramHeader::encode(config::require_unsigned(p, "session_id", true));
        udp->channel.configure(header, flow ? LnkFrameHeader::maximum_payload : DatagramHeader::maximum_user_payload);
    }
    endpoint = std::move(parsed);
}

AgentSession::AgentSession(Forwarder &owner, std::uint64_t request, ServiceKey service, std::string destination,
                           Clock::time_point deadline)
    : owner(owner), request(request), service(std::move(service)), destination(std::move(destination)),
      deadline(deadline),
      data(is_datagram(this->service.protocol) ? Data(std::in_place_type<DatagramData>, owner.executor())
                                               : Data(std::in_place_type<StreamData>, owner.executor())),
      changed(owner.executor(), deadline), expiry(owner.executor())
{
}

bool AgentSession::cancel(std::string cause)
{
    if (!reason.empty())
    {
        return false;
    }

    reason = cause.empty() ? "relay cancelled" : std::move(cause);
    close_io();
    return true;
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
    changed.cancel();
    expiry.cancel();
    std::visit(
        [](auto &sockets) {
            sockets.resolver.cancel();
            asio::error_code ignored;
            if constexpr (std::is_same_v<std::decay_t<decltype(sockets)>, StreamData>)
            {
                sockets.local.close(ignored);
                if (sockets.tls)
                {
                    sockets.tls->lowest_layer().close(ignored);
                }
                else
                {
                    sockets.transfer.close(ignored);
                }
            }
            else
            {
                sockets.transfer.close(ignored);
                if (sockets.target)
                    sockets.target->close(ignored);
            }
        },
        data);
}

void AgentSession::handle(CtrlCommand command, const njson &p)
{
    if (node_closed)
    {
        return;
    }

    if (!reason.empty())
    {
        // Local cancellation still accepts the Node's terminal acknowledgement.
        node_closed = command == CtrlCommand::RelayError || command == CtrlCommand::RelayClosed;
        return;
    }

    if (command == CtrlCommand::RelayOpened && !endpoint)
    {
        if (selection.path.size() > 1 && config::require_unsigned(p, "epoch", true) != selection.epoch)
        {
            throw std::invalid_argument("relay opened in a different topology epoch");
        }
        install_endpoint(p);
        changed.cancel();
    }
    else if (command == CtrlCommand::RelayReady && !tunnel_ready())
    {
        if (auto *udp = std::get_if<DatagramData>(&data))
        {
            udp->channel.activate(udp->transfer, UdpLimits::read(p), producer());
        }
        phase = Phase::TunnelReady;
        changed.cancel();
    }
    else if (command == CtrlCommand::RelayError || command == CtrlCommand::RelayClosed)
    {
        auto cause = config::optional_string(p, "reason", "relay closed");
        const bool completed = command == CtrlCommand::RelayClosed && tunnel_ready() &&
                               !is_datagram(service.protocol) && cause == relay_stream_complete;
        if (p.contains("stage"))
        {
            cause = config::optional_string(p, "stage", "control") + ": " + cause;
        }

        // Commit the terminal state only after its metadata has been validated.
        node_closed = true;
        if (completed)
        {
            return;
        }

        if (!producer() && tunnel_ready() && !ready() && is_encrypted(service.protocol))
        {
            fail(std::string(peer ? "waiting for service confirmation: " : "business handshake: ") + cause);
        }
        else if (command == CtrlCommand::RelayError)
        {
            fail(std::move(cause));
        }
        else
        {
            cancel(std::move(cause));
        }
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
            // Selection accesses control_io state; attach and transfer stay on transfer_io.
            selection = co_await owner.agent_.select_relay(service, destination, deadline, std::move(configured_path));
            throw_if_cancelled();
            if (Clock::now() >= deadline)
            {
                throw std::runtime_error("relay establishment timed out");
            }

            stage = "relay.open";
            njson values{{"request_id", request},
                         {"service", service.service},
                         {"protocol", relay_protocol_name(service.protocol)}};
            if (selection.path.size() > 1)
            {
                values["path"] = selection.path;
                values["epoch"] = selection.epoch;
            }

            if (!owner.send_control(selection.server, CtrlMessage(CtrlCommand::RelayOpen, std::move(values))))
            {
                throw std::runtime_error("primary control unavailable");
            }

            submitted = true;
            // Both control notifications and local cancellation wake the same timer.
            while (!endpoint && reason.empty())
            {
                co_await changed.async_wait(use_nothrow_awaitable);
                if (Clock::now() >= deadline)
                {
                    throw std::runtime_error("relay establishment timed out");
                }
            }
        }

        throw_if_cancelled();
        stage = "attach";
        co_await attach();
        if (service.protocol == RelayProtocol::Tls)
        {
            stage = "end-to-end TLS";
            co_await establish_tls();
            throw_if_cancelled();
        }
        else if (service.protocol == RelayProtocol::Dtls)
        {
            stage = "end-to-end DTLS";
            co_await establish_dtls();
            throw_if_cancelled();
        }
        if (Clock::now() >= deadline)
        {
            throw std::runtime_error("relay establishment timed out");
        }
        owner.relay_ready(*this);
        PROXY_INFO_PRINT("Relay [+] %s %s service=%s device=%s uuid=%llu", relay_protocol_name(service.protocol).data(),
                         producer() ? "producer" : "consumer", service.service.c_str(), peer ? peer->id.c_str() : "-",
                         static_cast<unsigned long long>(endpoint->uuid));
        stage = "transfer";
        if (auto *udp = std::get_if<DatagramData>(&data))
        {
            if (udp->dtls)
            {
                co_await relay_datagrams(*udp, *udp->dtls);
            }
            else
            {
                co_await relay_datagrams(*udp, udp->channel);
            }
        }
        else
        {
            auto &sockets = std::get<StreamData>(data);
            if (sockets.tls)
            {
                co_await relay_tls(sockets.local, *sockets.tls);
                stage = "TLS shutdown";
                co_await finish_tls();
            }
            else
            {
                co_await relay_tcp(sockets.local, sockets.transfer);
            }
        }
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
        owner.send_control(selection.server, CtrlMessage(producer() && !tunnel_ready() ? CtrlCommand::RelayReject
                                                                                       : CtrlCommand::RelayCancel,
                                                         std::move(values)));
    }
    if (ready())
    {
        PROXY_INFO_PRINT("Relay [x] %s %s service=%s device=%s uuid=%llu reason=%s", relay_protocol_name(service.protocol).data(),
                         producer() ? "producer" : "consumer", service.service.c_str(), peer ? peer->id.c_str() : "-",
                         static_cast<unsigned long long>(uuid), reason.empty() ? relay_stream_complete : reason.c_str());
    }

    if (reason.empty())
        close_io(); // cancel()/fail() already closed I/O on aborted sessions.
}

asio::awaitable<void> AgentSession::attach()
{
    asio::any_io_executor probes;
    {
        const auto control = selection.server.channel.lock();
        if (!control)
        {
            throw std::runtime_error("primary control unavailable for attachment");
        }
        probes = control->executor();
    }
    RelayAttach attachment{producer() ? RelayAttach::Producer : RelayAttach::Consumer,
                           endpoint->uuid, endpoint->ticket, {}};
    BytesBuf frame;
    if (is_datagram(service.protocol))
    {
        frame = co_await attach_udp(attachment, std::move(probes));
    }
    else
    {
        co_await attach_stream(attachment, std::move(probes));
    }

    while (!tunnel_ready() && reason.empty())
    {
        if (Clock::now() >= deadline)
        {
            throw std::runtime_error("relay.ready timed out");
        }
        auto wakeup = deadline;
        if (is_datagram(service.protocol))
        {
            auto &sockets = std::get<DatagramData>(data);
            const auto sent = co_await sockets.transfer.async_send(asio::buffer(frame),
                                                                   asio::cancel_at(deadline, asio::use_awaitable));
            if (sent != frame.size())
            {
                throw std::runtime_error("truncated relay.attach");
            }
            wakeup = std::min(deadline, Clock::now() + std::chrono::milliseconds(500));
            if (tunnel_ready() || !reason.empty())
            {
                break;
            }
        }
        changed.expires_at(wakeup);
        co_await changed.async_wait(use_nothrow_awaitable);
    }

    throw_if_cancelled();
}

asio::awaitable<void> AgentSession::attach_stream(RelayAttach attachment, asio::any_io_executor probes)
{
    const auto timeout = owner.config_.connect_timeout;
    auto &sockets = std::get<StreamData>(data);
    if (target && service.protocol != RelayProtocol::Tls)
    {
        co_await connect_target();
    }
    // StreamPipeline listens on IPv4. An IPv6 attempt can consume the entire attach deadline.
    auto endpoints = co_await sockets.resolver.async_resolve(
        asio::ip::tcp::v4(), endpoint->address, std::to_string(endpoint->port),
        asio::cancel_after(remaining(timeout), asio::use_awaitable));
    co_await connect_relay(sockets.transfer, endpoints, remaining(timeout), probes);
    attachment.connection_id.emplace();
    co_await asio::async_read(sockets.transfer, asio::buffer(*attachment.connection_id),
                              asio::cancel_at(deadline, asio::use_awaitable));
    throw_if_cancelled();
    if (!owner.send_control(selection.server, RelayAttach::to_msg(attachment)))
    {
        throw std::runtime_error("primary control unavailable for attachment");
    }
}

asio::awaitable<void> AgentSession::connect_udp_target()
{
    auto &sockets = std::get<DatagramData>(data);
    auto endpoints = co_await sockets.resolver.async_resolve(
        target->target_host, std::to_string(target->target_port),
        asio::cancel_after(remaining(owner.config_.connect_timeout), asio::use_awaitable));
    throw_if_cancelled();
    const auto address = endpoints.begin()->endpoint();
    sockets.target.emplace(owner.executor());
    sockets.target->open(address.protocol());
    sockets.target->connect(address);
}

asio::awaitable<BytesBuf> AgentSession::attach_udp(RelayAttach attachment, asio::any_io_executor probes)
{
    const auto timeout = owner.config_.connect_timeout;
    auto &sockets = std::get<DatagramData>(data);
    if (target && service.protocol == RelayProtocol::Udp)
    {
        co_await connect_udp_target();
    }
    auto endpoints = co_await sockets.resolver.async_resolve(
        endpoint->address, std::to_string(endpoint->port),
        asio::cancel_after(remaining(timeout), asio::use_awaitable));
    throw_if_cancelled();

    const auto address = endpoints.begin()->endpoint();
    sockets.transfer.open(address.protocol());
    sockets.transfer.connect(address);
    auto message = RelayAttach::to_msg(attachment);
    if (address.address().is_v4())
    {
        auto mtu = co_await asio::co_spawn(probes, ICMP::estimate(address.address().to_v4(), deadline),
                                            asio::use_awaitable);
        throw_if_cancelled();
#if RELAYWEAVE_PLATFORM_LINUX
        // A connected socket can already know a smaller route MTU even when ICMP is unavailable.
        int route_mtu = 0;
        socklen_t length = sizeof(route_mtu);
        if (::getsockopt(sockets.transfer.native_handle(), IPPROTO_IP, IP_MTU, &route_mtu, &length) == 0 &&
            route_mtu >= PathMTU::minimum && route_mtu < mtu)
            mtu = static_cast<std::uint16_t>(route_mtu);
#endif
        const auto access = UdpLimits::budget(mtu, false);
        UdpLimits{access, access}.write(*message.params);
    }
    co_return WireMessage::pack(std::move(message));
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

asio::awaitable<void> AgentSession::connect_target()
{
    auto &sockets = std::get<StreamData>(data);
    const auto timeout = owner.config_.connect_timeout;
    const auto endpoints =
        co_await sockets.resolver.async_resolve(target->target_host, std::to_string(target->target_port),
                                                asio::cancel_after(remaining(timeout), asio::use_awaitable));
    co_await asio::async_connect(sockets.local, endpoints, asio::cancel_after(remaining(timeout), asio::use_awaitable));
}

void AgentSession::authorize(PeerIdentity identity)
{
    throw_if_cancelled();
    if (owner.revocations_.denied(identity))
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
    // A successful wait can already be queued when relay_finished() removes this session.
    expiry.async_wait([weak = weak_from_this()](asio::error_code error) {
        if (error)
            return;
        if (auto relay = weak.lock())
            relay->cancel("peer certificate expired");
    });
}

asio::awaitable<void> AgentSession::establish_dtls()
{
    auto &sockets = std::get<DatagramData>(data);
    sockets.dtls = std::make_unique<DtlsChannel>(*owner.dtls_context_, sockets.channel, producer(), service.service);
    const auto until = Clock::now() + owner.config_.channel.handshake_timeout;
    co_await sockets.dtls->handshake(sockets.transfer, deadline, until,
                                     [this](PeerIdentity identity) { authorize(std::move(identity)); });
    if (producer())
    {
        co_await connect_udp_target();
        co_await sockets.dtls->confirm(sockets.transfer, deadline);
    }
}

asio::awaitable<void> AgentSession::establish_tls()
{
    auto &sockets = std::get<StreamData>(data);
    sockets.tls.emplace(std::move(sockets.transfer), *owner.tls_context_);
    auto &tls = *sockets.tls;
    tls.next_layer().set_option(asio::ip::tcp::no_delay(true));
    co_await tls.async_handshake(producer() ? asio::ssl::stream_base::server : asio::ssl::stream_base::client,
                                 asio::cancel_after(remaining(owner.config_.channel.handshake_timeout), asio::use_awaitable));
    authorize(peer_identity(tls.native_handle()));
    std::array<std::uint8_t, 4> header;
    std::array<std::uint8_t, 1> confirmation{1};
    if (producer())
    {
        co_await asio::async_read(tls, asio::buffer(header), asio::cancel_at(deadline, asio::use_awaitable));
        const auto size = decode_tls_data_size(header);
        if (size != service.service.size())
        {
            throw std::runtime_error("TLS service mismatch");
        }
        std::string requested(size, '\0');
        co_await asio::async_read(tls, asio::buffer(requested), asio::cancel_at(deadline, asio::use_awaitable));
        if (requested != service.service)
        {
            throw std::runtime_error("TLS service mismatch");
        }
        co_await connect_target();
        co_await asio::async_write(tls, asio::buffer(confirmation), asio::cancel_at(deadline, asio::use_awaitable));
    }
    else
    {
        header = encode_tls_data_size(service.service.size());
        const std::array<asio::const_buffer, 2> request{asio::buffer(header), asio::buffer(service.service)};
        co_await asio::async_write(tls, request, asio::cancel_at(deadline, asio::use_awaitable));
        co_await asio::async_read(tls, asio::buffer(confirmation), asio::cancel_at(deadline, asio::use_awaitable));
        if (confirmation[0] != 1)
        {
            throw std::runtime_error("TLS service rejected");
        }
    }
}

asio::awaitable<void> AgentSession::finish_tls()
{
    auto &tls = *std::get<StreamData>(data).tls;
    const auto finish_deadline = Clock::now() + owner.config_.channel.disconnect_timeout;
    co_await tls.async_shutdown(asio::cancel_at(finish_deadline, asio::use_awaitable));
    tls.next_layer().shutdown(asio::ip::tcp::socket::shutdown_send);
    std::array<std::uint8_t, 1> tail;
    const auto [error, size] = co_await tls.next_layer().async_read_some(
        asio::buffer(tail), asio::cancel_at(finish_deadline, use_nothrow_awaitable));
    if (error != asio::error::eof || size != 0 || SSL_pending(tls.native_handle()) != 0)
    {
        throw std::runtime_error("TLS carrier did not end cleanly");
    }
}

AgentSession::DatagramData *AgentSession::active_datagram()
{
    auto &sockets = std::get<DatagramData>(data);
    return ready() && reason.empty() && !sockets.first_packet ? &sockets : nullptr;
}

asio::awaitable<void> AgentSession::send_local_datagram(std::span<const std::uint8_t> payload)
{
    auto *sockets = active_datagram();
    if (!sockets)
    {
        co_return;
    }
    try
    {
        if (co_await sockets->send(payload))
        {
            sockets->last_activity = Clock::now();
        }
    }
    catch (const std::exception &error)
    {
        fail("send relay datagram: " + std::string(error.what()));
    }
}

void AgentSession::expire_datagram(Clock::time_point cutoff)
{
    if (const auto *sockets = active_datagram(); sockets && sockets->last_activity <= cutoff)
    {
        cancel("UDP idle timeout");
    }
}

asio::awaitable<void> AgentSession::relay_datagrams(DatagramData &sockets, auto &channel)
{
    if (producer())
    {
        co_await relay_udp_connected(*sockets.target, sockets.transfer, channel);
        co_return;
    }

    co_await channel.send(sockets.transfer, *sockets.first_packet);
    sockets.first_packet.reset();
    sockets.last_activity = Clock::now();

    while (reason.empty())
    {
        const auto payload = co_await channel.receive(sockets.transfer);
        if (!reason.empty())
        {
            co_return;
        }
        sockets.last_activity = Clock::now();
        const auto sent = co_await owner.send_local_reply(*forward, payload, sockets.local_peer);
        if (sent != payload.size())
        {
            throw std::runtime_error("truncated local datagram");
        }
    }
}
