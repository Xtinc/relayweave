#include "node_session.h"
#include "relay_node.h"
#include <asio/experimental/parallel_group.hpp>
#include <cassert>
#include <tuple>

using Clock = std::chrono::steady_clock;

NodeSession::NodeSession(RelayNode &node, RelayRequest &params, SRVTrafficPtr traffic)
    : node_(node), protocol_(params.protocol), service_(std::move(params.service)), request_id_(params.request_id),
      deadline_(Clock::now() + (protocol_ == RelayProtocol::Udp ? node.config_.datagram.setup_timeout
                                                                : node.config_.tcp.setup_timeout)),
      traffic_(std::move(traffic))
{
}

SingleSession::SingleSession(RelayNode &node, const AgentPeer &consumer, const AgentPeer &producer, RelayRequest params,
                             SRVTrafficPtr traffic)
    : NodeSession(node, params, std::move(traffic)), consumer_(consumer), producer_(producer)
{
}

MultiSession::MultiSession(RelayNode &node, const AgentPeer &agent, RelayRequest params, bool ingress,
                           SRVTrafficPtr traffic)
    : NodeSession(node, params, std::move(traffic)), agent_(agent), path_(std::move(params.path)),
      accessor_(std::move(params.accessor)), epoch_(params.epoch), flow_id_(ingress ? 0 : params.flow_id),
      peer_(ingress ? path_.back() : std::move(params.peer)), changed_(node.control_executor_), ingress_(ingress)
{
    if (!ingress_)
    {
        progress_ = Progress::PeerOpened;
    }
}

void NodeSession::cancel(std::string stage, std::string reason)
{
    if (close_reason_)
    {
        return;
    }
    stage_ = std::move(stage);
    close_reason_ = std::move(reason);
    cancellation_.emit(asio::cancellation_type::all);
}

RelayProtocol NodeSession::protocol() const noexcept
{
    return protocol_;
}

asio::cancellation_slot NodeSession::cancellation_slot() noexcept
{
    return cancellation_.slot();
}

void NodeSession::start_transfer(SessionTransfer::Setup setup)
{
    stage_ = "bind";
    RelayTransport &transport =
        protocol_ == RelayProtocol::Udp ? static_cast<RelayTransport &>(*node_.datagram_mgr_) : *node_.tcp_pipeline_;
    transfer_ = std::make_shared<SessionTransfer>(node_.control_executor_, transport, std::move(setup));
    transfer_->start();
}

void NodeSession::authorize_attach(const RelayAttach &request, const AttachInfo &expected)
{
    if (Clock::now() >= deadline_ || protocol_ == RelayProtocol::Udp || !request.connection_id ||
        request.ticket != expected.ticket)
    {
        return;
    }
    try
    {
        transfer_->attach(request);
    }
    catch (const std::exception &error)
    {
        cancel("attach", error.what());
    }
}

void NodeSession::send_agent(const AgentPeer &route, CtrlMessage message) const
{
    if (!node_.send_relay(route, std::move(message)))
    {
        throw std::runtime_error("Agent control unavailable");
    }
}

bool NodeSession::can_replay(const RelayRequest &request, bool same_path) const
{
    if (!same_path || request.service != service_ || request.protocol != protocol_)
    {
        throw std::invalid_argument("relay request conflicts with existing request");
    }
    return !close_reason_ && progress_ >= Progress::AgentNotified;
}

void NodeSession::mark_ready()
{
    progress_ = Progress::Ready;
    PROXY_INFO_PRINT("Relay [+] %s service=%s uuid=%llu", relay_protocol_name(protocol_).data(), service_.c_str(),
                     static_cast<unsigned long long>(uuid()));
    stage_ = "transfer";
}

void NodeSession::finish(std::exception_ptr failure)
{
    if (!close_reason_ && failure)
    {
        if (progress_ != Progress::Ready && Clock::now() >= deadline_)
        {
            close_reason_ = multi() ? "relay establishment timed out" : "relay setup timed out";
        }
        else
        {
            close_reason_ = exception_description(failure);
        }
        node_.journal_.record(NodeJournal::Level::Error, "relay.failed",
                              {stage_, " · ", service_, "/", relay_protocol_name(protocol_)});
        PROXY_ERROR_PRINT("Relay failed %s service=%s stage=%s reason=%s", relay_protocol_name(protocol_).data(),
                          service_.c_str(), stage_.c_str(), close_reason_->c_str());
    }
    if (!close_reason_)
    {
        close_reason_ = relay_reason::stream_complete;
    }
    if (progress_ == Progress::Ready)
    {
        PROXY_INFO_PRINT("Relay [x] %s service=%s uuid=%llu reason=%s", relay_protocol_name(protocol_).data(),
                         service_.c_str(), static_cast<unsigned long long>(uuid()), close_reason_->c_str());
    }
}

asio::awaitable<void> SingleSession::run()
{
    std::exception_ptr failure;
    try
    {
        if (!close_reason_)
        {
            start_transfer({deadline_, std::move(traffic_), std::string(consumer_.peer())});
            endpoint_ = std::get<AttachPair>(co_await transfer_->installed());
            node_.bind_endpoint(*this);
        }
        if (!close_reason_)
        {
            progress_ = Progress::AgentNotified;
            notify_consumer();
            auto offer = endpoint_.producer.to_params(protocol_);
            offer["service"] = service_;
            offer["protocol"] = relay_protocol_name(protocol_);
            send_agent(producer_, CtrlMessage(CtrlCommand::RelayOffer, std::move(offer)));
            stage_ = "prepare";
            udp_limits_ = co_await transfer_->prepared();
            co_await transfer_->activate();
        }
        if (!close_reason_)
        {
            if (Clock::now() >= deadline_)
            {
                throw asio::system_error(asio::error::timed_out);
            }
            ready_agents();
            mark_ready();
            co_await transfer_->transfer();
        }
    }
    catch (...)
    {
        failure = std::current_exception();
    }
    co_await asio::this_coro::reset_cancellation_state(asio::disable_cancellation());
    finish(failure);
    if (transfer_)
    {
        co_await transfer_->stop();
    }
    close_agents();
}

void SingleSession::control_disconnected(const AgentPeer &session)
{
    if (owns(session))
    {
        cancel("control", "control session disconnected");
    }
}

void SingleSession::invalidate(std::uint64_t, std::string reason)
{
    for (const auto *route : {&consumer_, &producer_})
    {
        if (!route->node.empty() && (!reason.empty() || !node_.topology_->members().contains(route->node)))
        {
            cancel("control", reason.empty() ? "Agent primary disconnected" : std::move(reason));
            return;
        }
    }
}

void SingleSession::replay_open(const RelayRequest &request) const
{
    if (can_replay(request, request.path.empty()))
    {
        notify_consumer();
    }
}

void SingleSession::handle_cancel(CtrlCommand command, const AgentPeer &session, std::string reason)
{
    if (command == CtrlCommand::RelayReject ? producer_ != session || progress_ == Progress::Ready
                                            : !owns(session))
    {
        return;
    }
    cancel("control", std::move(reason));
}

void SingleSession::handle_attach(const AgentPeer &session, const RelayAttach &request)
{
    const bool producer = request.role == RelayAttach::Producer;
    if (!close_reason_ && (producer ? producer_ : consumer_) == session)
    {
        authorize_attach(request, producer ? endpoint_.producer : endpoint_.consumer);
    }
}

std::optional<njson> SingleSession::status_report() const
{
    if (progress_ != Progress::Ready || close_reason_ || !consumer_ || !producer_)
    {
        return std::nullopt;
    }
    return njson{{"mode", "single"},
                 {"service", service_},
                 {"protocol", relay_protocol_name(protocol_)},
                 {"uuid", uuid()},
                 {"consumer_peer", std::string(consumer_.peer())},
                 {"producer_peer", std::string(producer_.peer())}};
}

void SingleSession::notify_consumer() const
{
    auto values = endpoint_.consumer.to_params(protocol_);
    values["request_id"] = request_id_;
    send_agent(consumer_, CtrlMessage(CtrlCommand::RelayOpened, std::move(values)));
}

void SingleSession::ready_agents() const
{
    njson values{{"uuid", uuid()}};
    udp_limits_.write(values);
    send_agent(consumer_, CtrlMessage(CtrlCommand::RelayReady, values));
    if (producer_ != consumer_)
    {
        send_agent(producer_, CtrlMessage(CtrlCommand::RelayReady, std::move(values)));
    }
}

void SingleSession::close_agents() const
{
    if (progress_ == Progress::Ready && protocol_ != RelayProtocol::Udp)
    {
        return;
    }
    if (progress_ != Progress::Ready && consumer_)
    {
        node_.send_relay_error(consumer_, request_id_, service_, protocol_, *close_reason_);
    }
    if (progress_ < Progress::AgentNotified)
    {
        return;
    }
    njson values{{"uuid", uuid()}, {"reason", *close_reason_}};
    if (progress_ == Progress::Ready && consumer_)
    {
        node_.send_relay(consumer_, CtrlMessage(CtrlCommand::RelayClosed, values));
    }
    if (producer_ && (progress_ != Progress::Ready || producer_ != consumer_))
    {
        node_.send_relay(producer_, CtrlMessage(CtrlCommand::RelayClosed, std::move(values)));
    }
}

asio::awaitable<void> MultiSession::run()
{
    std::exception_ptr failure;
    try
    {
        if (!close_reason_)
        {
            if (ingress_)
            {
                const auto submitted_epoch = epoch_;
                const auto flow = co_await asio::co_spawn(
                    node_.control_executor_,
                    node_.nodelink_mgr_->open_flow(path_, protocol_ == RelayProtocol::Udp ? RelayProtocol::Udp
                                                                                          : RelayProtocol::Tcp),
                    asio::cancel_at(deadline_, asio::use_awaitable));
                if (!flow)
                {
                    if (!close_reason_)
                    {
                        stage_ = flow.stage;
                    }
                    throw std::runtime_error(flow.reason);
                }
                if (protocol_ == RelayProtocol::Udp)
                {
                    udp_limits_ = flow.limits.forward ? flow.limits : UdpLimits::unknown_link();
                }
                epoch_ = flow.epoch;
                flow_id_ = flow.id;
                if (close_reason_ || epoch_ != submitted_epoch || epoch_ != node_.topology_->epoch())
                {
                    throw std::runtime_error("route epoch changed or request cancelled");
                }
                node_.bind_flow(*this);
                progress_ = Progress::PeerOpened;
                send_peer(CtrlCommand::RelayPeerOpen, njson{{"service", service_},
                                                            {"protocol", relay_protocol_name(protocol_)},
                                                            {"accessor", std::string(agent_.peer())}});
            }
            const auto [order, transfer_error, flow_error] =
                co_await asio::experimental::make_parallel_group(
                    asio::co_spawn(node_.control_executor_, establish_and_transfer(), asio::deferred),
                    asio::co_spawn(node_.control_executor_, watch_flow(), asio::deferred))
                    .async_wait(asio::experimental::wait_for_one(), asio::use_awaitable);
            failure = order.front() == 0 ? transfer_error : flow_error;
        }
    }
    catch (...)
    {
        failure = std::current_exception();
    }
    co_await asio::this_coro::reset_cancellation_state(asio::disable_cancellation());
    finish(failure);
    close_agents();
    // The Consumer can reuse its request ID as soon as it receives the terminal reply.
    // The endpoint, Flow and capacity remain owned until their tasks finish draining.
    node_.release_request(*this);
    if (progress_ >= Progress::PeerOpened && !from_peer_)
    {
        send_peer(CtrlCommand::RelayPeerClose, njson{{"stage", stage_}, {"reason", *close_reason_}});
    }
    if (transfer_)
    {
        co_await transfer_->stop();
    }
    if (ingress_ && flow_id_)
    {
        try
        {
            co_await node_.nodelink_mgr_->close_flow(epoch_, flow_id_);
        }
        catch (const std::exception &error)
        {
            PROXY_DEBUG_PRINT("Relay Flow cleanup reason=%s", error.what());
        }
    }
}

asio::awaitable<void> MultiSession::establish_and_transfer()
{
    {
        SessionTransfer::Setup setup{deadline_, std::move(traffic_), std::move(accessor_)};
        setup.flow_protocol = &node_.nodelink_mgr_->protocol();
        setup.epoch = epoch_;
        setup.flow_id = flow_id_;
        setup.role = ingress_ ? RelayAttach::Consumer : RelayAttach::Producer;
        start_transfer(std::move(setup));
    }
    endpoint_ = std::get<AttachInfo>(co_await transfer_->installed());
    node_.bind_endpoint(*this);
    if (close_reason_)
    {
        co_return;
    }
    progress_ = Progress::AgentNotified;
    notify_agents();
    stage_ = "prepare";
    const auto access = co_await transfer_->prepared();
    udp_limits_ = ingress_ ? udp_limits_.intersect(access) : access;
    if (close_reason_)
    {
        co_return;
    }
    if (!ingress_)
    {
        auto values = njson::object();
        udp_limits_.write(values);
        send_peer(CtrlCommand::RelayPeerAttached, std::move(values));
    }
    changed_.expires_at(deadline_);
    while (!peer_prepared_)
    {
        co_await changed_.async_wait(use_nothrow_awaitable);
        if (Clock::now() >= deadline_)
        {
            throw std::runtime_error("relay establishment timed out");
        }
        if (close_reason_)
        {
            co_return;
        }
    }
    co_await transfer_->activate();
    if (close_reason_)
    {
        co_return;
    }
    if (Clock::now() >= deadline_)
    {
        throw asio::system_error(asio::error::timed_out);
    }
    udp_limits_ = udp_limits_.intersect(peer_limits_);
    if (ingress_)
    {
        auto values = njson::object();
        udp_limits_.write(values);
        send_peer(CtrlCommand::RelayPeerReady, std::move(values));
    }
    ready_agents();
    mark_ready();
    co_await transfer_->transfer();
    send_peer(CtrlCommand::RelayPeerFinished, njson::object());
    changed_.expires_after(node_.config_.channel.disconnect_timeout);
    while (!peer_finished_ && !close_reason_)
    {
        if (Clock::now() >= changed_.expiry())
        {
            throw asio::system_error(asio::error::timed_out, "peer Finished timed out");
        }
        co_await changed_.async_wait(use_nothrow_awaitable);
    }
}

asio::awaitable<void> MultiSession::watch_flow()
{
    const auto reason = co_await node_.nodelink_mgr_->wait_flow_closed(epoch_, flow_id_);
    if (!close_reason_)
    {
        stage_ = "flow";
        close_reason_ = reason;
    }
}

void MultiSession::control_disconnected(const AgentPeer &session)
{
    if (agent_ == session)
    {
        cancel("control", ingress_ ? "consumer control disconnected" : "producer control disconnected");
    }
}

void MultiSession::invalidate(std::uint64_t epoch, std::string reason)
{
    if (!reason.empty() || epoch_ != epoch ||
        (!agent_.node.empty() && !node_.topology_->members().contains(agent_.node)))
    {
        cancel("control", reason.empty() ? "flow epoch changed" : std::move(reason));
    }
}

void MultiSession::replay_open(const RelayRequest &request) const
{
    if (can_replay(request, request.path == path_ && request.epoch == epoch_))
    {
        notify_agents();
    }
}

void MultiSession::handle_cancel(CtrlCommand command, const AgentPeer &session, std::string reason)
{
    if (agent_ != session || (command == CtrlCommand::RelayReject && (ingress_ || progress_ == Progress::Ready)))
    {
        return;
    }
    cancel(progress_ == Progress::Ready ? "transfer" : "prepare", std::move(reason));
}

void MultiSession::handle_attach(const AgentPeer &session, const RelayAttach &request)
{
    if (!close_reason_ && agent_ == session && request.role == (ingress_ ? RelayAttach::Consumer : RelayAttach::Producer))
    {
        authorize_attach(request, endpoint_);
    }
}

void MultiSession::handle_peer(CtrlCommand command, const PeerEvent &event)
{
    if (close_reason_ || event.source != peer_)
    {
        return;
    }
    if (((command == CtrlCommand::RelayPeerAttached && ingress_) ||
         (command == CtrlCommand::RelayPeerReady && !ingress_)) &&
        !peer_prepared_)
    {
        peer_limits_ = event.limits;
        peer_prepared_ = true;
    }
    else if (command == CtrlCommand::RelayPeerFinished && !peer_finished_)
    {
        peer_finished_ = true;
    }
    else if (command == CtrlCommand::RelayPeerClose)
    {
        from_peer_ = true;
        cancel(event.stage, event.reason);
        return;
    }
    else
    {
        return;
    }
    changed_.cancel();
}

std::optional<njson> MultiSession::status_report() const
{
    if (progress_ != Progress::Ready || close_reason_ || !agent_)
    {
        return std::nullopt;
    }
    njson report{{"mode", "multi"},
                 {"role", ingress_ ? "ingress" : "egress"},
                 {"service", service_},
                 {"protocol", relay_protocol_name(protocol_)},
                 {"epoch", epoch_},
                 {"flow_id", flow_id_},
                 {"agent_peer", std::string(agent_.peer())}};
    if (ingress_)
    {
        report["path"] = path_;
    }
    return report;
}

void MultiSession::notify_agents() const
{
    auto values = endpoint_.to_params(protocol_);
    values["epoch"] = epoch_;
    values["flow_id"] = flow_id_;
    if (ingress_)
    {
        values["request_id"] = request_id_;
    }
    else
    {
        values["service"] = service_;
        values["protocol"] = relay_protocol_name(protocol_);
    }
    send_agent(agent_, CtrlMessage(ingress_ ? CtrlCommand::RelayOpened : CtrlCommand::RelayOffer, std::move(values)));
}

void MultiSession::ready_agents() const
{
    njson values{{"uuid", uuid()}};
    udp_limits_.write(values);
    send_agent(agent_, CtrlMessage(CtrlCommand::RelayReady, std::move(values)));
}

void MultiSession::close_agents() const
{
    if (!agent_ || (!ingress_ && progress_ < Progress::AgentNotified))
    {
        return;
    }
    if (ingress_ && progress_ != Progress::Ready)
    {
        node_.send_relay_error(agent_, request_id_, service_, protocol_, *close_reason_, stage_, path_.back());
        return;
    }
    node_.send_relay(agent_, CtrlMessage(CtrlCommand::RelayClosed,
                                        njson{{"uuid", uuid()}, {"stage", stage_}, {"reason", *close_reason_}}));
}

void MultiSession::send_peer(CtrlCommand command, njson params) const
{
    params["epoch"] = epoch_;
    params["flow_id"] = flow_id_;
    if (node_.cluster_mgr_->send(peer_, CtrlMessage(command, std::move(params))) != ClusterMgr::SendResult::Submitted &&
        command != CtrlCommand::RelayPeerClose)
    {
        throw std::runtime_error("peer control submission failed");
    }
}

SessionTransfer::SessionTransfer(asio::any_io_executor control, RelayTransport &transport, Setup setup)
    : executor_(transport.executor()), transport_(transport), setup_(std::move(setup)), events_(std::move(control), 5),
      authorizations_(executor_, 2), proceed_(executor_, 1)
{
}

void SessionTransfer::start()
{
    assert(state_ == State::Created);
    asio::co_spawn(executor_, run(),
                   asio::bind_executor(events_.get_executor(),
                                       asio::bind_cancellation_slot(
                                           cancellation_.slot(), [self = shared_from_this()](std::exception_ptr error) {
                                               self->state_ = State::Stopped;
                                               self->events_.try_send(error, Event::Stopped, AttachResult{});
                                           })));
    state_ = State::Running;
}

asio::awaitable<AttachResult> SessionTransfer::installed()
{
    return wait(Event::Installed);
}

asio::awaitable<UdpLimits> SessionTransfer::prepared()
{
    co_return std::get<UdpLimits>(co_await wait(Event::Prepared));
}

asio::awaitable<void> SessionTransfer::activate()
{
    co_await wait(Event::Activated);
}

asio::awaitable<void> SessionTransfer::transfer()
{
    co_await wait(Event::Finished);
}

void SessionTransfer::attach(const RelayAttach &request)
{
    if (state_ != State::Running)
    {
        return;
    }
    auto &submitted = authorized_[request.role == RelayAttach::Producer ? 0 : 1];
    if (submitted)
    {
        if (*submitted != *request.connection_id)
        {
            throw std::invalid_argument("relay role already authorized");
        }
        return;
    }
    if (authorizations_.try_send(asio::error_code{}, request))
    {
        submitted = request.connection_id;
    }
}

asio::awaitable<AttachResult> SessionTransfer::wait(Event expected)
{
    if (expected == Event::Activated || expected == Event::Finished)
    {
        proceed_.try_send(asio::error_code{});
    }
    std::tuple<Event, AttachResult> event;
    if (expected != Event::Finished)
    {
        event = co_await events_.async_receive(asio::cancel_at(setup_.deadline, asio::use_awaitable));
    }
    else
    {
        event = co_await events_.async_receive(asio::use_awaitable);
    }
    assert(std::get<0>(event) == expected);
    co_return std::move(std::get<1>(event));
}

asio::awaitable<void> SessionTransfer::stop()
{
    if (state_ == State::Created)
    {
        co_return;
    }
    if (state_ == State::Running)
    {
        state_ = State::Stopping;
        asio::post(executor_, [self = shared_from_this()] { self->cancellation_.emit(asio::cancellation_type::all); });
    }
    while (state_ != State::Stopped)
    {
        co_await events_.async_receive(use_nothrow_awaitable);
    }
}

void SessionTransfer::publish(Event event, AttachResult attachment)
{
    const bool sent = events_.try_send(std::exception_ptr{}, event, std::move(attachment));
    assert(sent);
    (void)sent;
}

asio::awaitable<void> SessionTransfer::run()
{
    std::uint64_t uuid = 0;
    std::exception_ptr failure;
    try
    {
        if (Clock::now() >= setup_.deadline)
        {
            throw asio::system_error(asio::error::operation_aborted);
        }
        AttachResult attachment;
        if (remote())
        {
            attachment = transport_.install_remote_pair(setup_.role);
        }
        else
        {
            attachment = transport_.install_local_pair();
        }
        uuid = remote() ? std::get<AttachInfo>(attachment).uuid : std::get<AttachPair>(attachment).consumer.uuid;
        publish(Event::Installed, std::move(attachment));
        if (remote())
        {
            co_await transport_.prepare_remote_pair(uuid, authorizations_, *setup_.flow_protocol, setup_.epoch,
                                                    setup_.flow_id, std::move(setup_.traffic),
                                                    std::move(setup_.accessor));
        }
        else
        {
            co_await transport_.prepare_local_pair(uuid, authorizations_, std::move(setup_.traffic),
                                                   std::move(setup_.accessor));
        }
        authorizations_.close();
        publish(Event::Prepared, transport_.udp_limits(uuid));
        co_await proceed_.async_receive(asio::use_awaitable);
        if (Clock::now() >= setup_.deadline)
        {
            throw asio::system_error(asio::error::operation_aborted);
        }
        if (remote())
        {
            transport_.activate_remote_pair(uuid);
        }
        else
        {
            transport_.activate_local_pair(uuid);
        }
        publish(Event::Activated);
        co_await proceed_.async_receive(asio::use_awaitable);
        if (remote())
        {
            co_await transport_.run_remote_pair(uuid);
        }
        else
        {
            co_await transport_.run_local_pair(uuid);
        }
        publish(Event::Finished);
        co_await proceed_.async_receive(asio::use_awaitable);
    }
    catch (...)
    {
        failure = std::current_exception();
    }
    co_await asio::this_coro::reset_cancellation_state(asio::disable_cancellation());
    authorizations_.close();
    proceed_.close();
    if (uuid)
    {
        if (remote())
        {
            transport_.close_remote_pair(uuid);
        }
        else
        {
            transport_.close_local_pair(uuid);
        }
    }
    if (failure)
    {
        std::rethrow_exception(failure);
    }
}
