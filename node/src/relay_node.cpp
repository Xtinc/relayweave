#include "relay_node.h"
#include "node_control.h"
#include <algorithm>
#include <cassert>
#include <future>
#include <tuple>

RelayNode::RelayNode(asio::io_context &control_io, asio::io_context &transfer_tcp_io, asio::io_context &transfer_udp_io,
                     asio::io_context &cluster_data_io, asio::ssl::context &ssl_context, NodeConfig config)
    : control_executor_(control_io.get_executor()), transfer_tcp_executor_(transfer_tcp_io.get_executor()),
      transfer_udp_executor_(transfer_udp_io.get_executor()), cluster_data_executor_(cluster_data_io.get_executor()),
      config_(std::move(config)), ssl_context_(ssl_context), control_acceptor_(control_executor_),
      control_sessions_done_(control_executor_), relays_done_(control_executor_),
      registry_(config_.control.max_connections, config_.control.max_services,
                config_.control.max_services_per_session, &journal_),
      relay_id_allocator_(std::make_shared<RelayIdAllocator>()),
      tcp_pipeline_(std::make_shared<StreamPipeline>(
          transfer_tcp_executor_, relay_id_allocator_, config_.tcp.address, config_.tcp.port,
          config_.tcp.max_setup_connections, config_.tcp.max_relays, config_.tcp.setup_timeout, config_.tcp.traffic)),
      datagram_mgr_(std::make_shared<DatagramMgr>(
          transfer_udp_executor_, relay_id_allocator_,
          asio::ip::udp::endpoint(asio::ip::make_address(config_.datagram.address), config_.datagram.port),
          config_.datagram.max_relays, config_.datagram.traffic))
{
    control_sessions_done_.expires_at(std::chrono::steady_clock::time_point::max());
    if (&control_io == &transfer_tcp_io || &control_io == &transfer_udp_io || &transfer_tcp_io == &transfer_udp_io ||
        &cluster_data_io == &control_io || &cluster_data_io == &transfer_tcp_io || &cluster_data_io == &transfer_udp_io)
    {
        throw std::invalid_argument(
            "Control, TCP transfer, UDP transfer, and cluster data require distinct io_context instances");
    }

    cluster_context_.set_options(asio::ssl::context::default_workarounds | asio::ssl::context::no_sslv2 |
                                 asio::ssl::context::no_sslv3 | asio::ssl::context::no_tlsv1 |
                                 asio::ssl::context::no_tlsv1_1);
    cluster_context_.use_certificate_chain_file(config_.certificate_chain.string());
    cluster_context_.use_private_key_file(config_.private_key.string(), asio::ssl::context::pem);
    if (SSL_CTX_check_private_key(cluster_context_.native_handle()) != 1)
    {
        throw std::invalid_argument("Cluster certificate and private key do not match");
    }
    cluster_context_.load_verify_file(config_.server_ca_file.string());

    cluster_mgr_ = std::make_shared<ClusterMgr>(*this, control_executor_, cluster_context_, config_.cluster,
                                                config_.channel, config_.control.max_connections);
    metrics_ = std::make_shared<NodeMetrics>(control_executor_, transfer_tcp_executor_, transfer_udp_executor_,
                                             registry_, config_.bandwidth_mbps);
    topology_ =
        std::make_unique<Topology>(control_io, config_.cluster.node_id,
                                   config_.cluster.role == ClusterConfig::Role::Master, *cluster_mgr_, *metrics_, &journal_);
    nodelink_mgr_ =
        std::make_unique<NodeLinkMgr>(control_executor_, cluster_data_executor_, config_.cluster, config_.tcp.address,
                                      config_.datagram.address, *cluster_mgr_, *topology_);
    control_ = std::make_unique<NodeControl>(registry_, *cluster_mgr_, *topology_, *metrics_, relay_sessions_,
                                             config_.cluster.node_id, config_.cluster.network_ports, journal_);
}

RelayNode::~RelayNode() = default;

void RelayNode::start(std::function<void(std::string)> failure_handler)
{
    if (state_.load() != State::Created)
    {
        throw std::logic_error("RelayWeave Node can only be started once");
    }

    failure_handler_ = std::move(failure_handler);
    ScopeGuard rollback([this]() noexcept {
        state_.store(State::Stopping);
        asio::error_code ignored;
        control_acceptor_.close(ignored);
    });
    const tcp::endpoint endpoint(asio::ip::make_address_v4(config_.control.address), config_.control.port);
    control_acceptor_.open(endpoint.protocol());
    control_acceptor_.set_option(asio::socket_base::reuse_address(true));
    control_acceptor_.bind(endpoint);
    control_acceptor_.listen();
    tcp_pipeline_->start();
    datagram_mgr_->start();
    nodelink_mgr_->start();
    metrics_->start(nodelink_mgr_->protocol(), std::chrono::steady_clock::now());
    cluster_mgr_->start();
    topology_->start();
    nodelink_mgr_->activate();
    state_.store(State::Running);
    asio::co_spawn(
        control_executor_, [self = shared_from_this()] { return self->control_accept_loop(); }, asio::detached);
    metrics_->activate();
    rollback.dismiss();

    journal_.record(NodeJournal::Level::Info, "node.started",
                    {topology_->is_master() ? "Master listening" : "Slave listening"});
    PROXY_INFO_PRINT("Node listening control=%s:%u data=%s:%u udp=%s:%u", config_.control.address.c_str(),
                     static_cast<unsigned int>(config_.control.port), config_.tcp.address.c_str(),
                     static_cast<unsigned int>(config_.tcp.port), config_.datagram.address.c_str(),
                     static_cast<unsigned int>(config_.datagram.port));
}

bool RelayNode::stop()
{
    const auto state = state_.load();
    if (state == State::Stopped)
    {
        return stop_ok_;
    }
    if (state != State::Created)
    {
        state_.store(State::Stopping);
        auto self = shared_from_this();
        const bool control_ok = asio::co_spawn(control_executor_, stop_control(), asio::use_future).get();
        stop_ok_ = control_ok && stop_ok_;

        asio::post(transfer_tcp_executor_, asio::use_future([self] {
                       self->metrics_->stop_tcp();
                       self->tcp_pipeline_->stop();
                   }))
            .get();
        tcp_pipeline_->wait_for_setup_tasks();

        asio::post(transfer_udp_executor_, asio::use_future([self] {
                       self->metrics_->stop_udp();
                       self->datagram_mgr_->stop();
                   }))
            .get();
    }

    state_.store(State::Stopped);
    PROXY_INFO_PRINT("Node stopped");
    return stop_ok_;
}

asio::awaitable<bool> RelayNode::stop_control()
{
    metrics_->stop_control();
    asio::error_code error;
    control_acceptor_.close(error);
    if (error)
    {
        PROXY_ERROR_PRINT("Control listener close failed reason=%s", error.message().c_str());
    }
    registry_.stop();

    co_await stop_relays();
    const bool links_ok = co_await nodelink_mgr_->stop();
    co_await topology_->close();
    const bool cluster_ok = co_await cluster_mgr_->async_stop();
    if (active_control_sessions_ != 0)
    {
        co_await control_sessions_done_.async_wait(use_nothrow_awaitable);
    }
    co_return !error && links_ok && cluster_ok;
}

asio::awaitable<void> RelayNode::control_accept_loop()
{
    for (;;)
    {
        tcp::endpoint source;
        auto [error, socket] = co_await control_acceptor_.async_accept(source, use_nothrow_awaitable);
        const auto state = state_.load();
        if (state != State::Running || error == asio::error::operation_aborted)
        {
            co_return;
        }
        if (error)
        {
            journal_.record(NodeJournal::Level::Error, "control.accept_failed", {"Could not accept connection"});
            PROXY_ERROR_PRINT("Control accept failed reason=%s category=%s", error.message().c_str(),
                              error.category().name());
            continue;
        }
        if (control_blacklist_.blocked(source.address().to_v4()))
        {
            continue;
        }
        if (registry_.full())
        {
            journal_.record(NodeJournal::Level::Warn, "control.capacity", {"Control session limit reached"});
            PROXY_ERROR_PRINT("Control rejected active=%zu limit=%zu", registry_.session_count(),
                              config_.control.max_connections);
            continue;
        }

        auto session =
            std::make_shared<ControlSession>(std::move(socket), ssl_context_, TLSChannelRole::S, config_.channel);
        const auto session_id = registry_.add(session);
        ++active_control_sessions_;
        ScopeGuard task_rollback([this, session_id]() noexcept {
            registry_.remove(session_id);
            --active_control_sessions_;
        });
        asio::co_spawn(
            control_executor_,
            [self = shared_from_this(), session_id, session, address = source.address().to_v4()] {
                return self->run_control_session(session_id, session, address);
            },
            asio::detached);
        task_rollback.dismiss();
    }
}

asio::awaitable<void> RelayNode::run_control_session(SessionId id, ControlSessionPtr session,
                                                     asio::ip::address_v4 source)
{
    ScopeGuard session_done([this]() noexcept {
        assert(active_control_sessions_ != 0);
        --active_control_sessions_;
        if (state_.load() == State::Stopping && active_control_sessions_ == 0)
        {
            try
            {
                control_sessions_done_.cancel();
            }
            catch (...)
            {
            }
        }
    });
    std::string failure;
    bool connected = false;
    try
    {
        co_await session->start({});
        connected = true;
        PROXY_INFO_PRINT("Control [+] session_id=%llu peer=%.*s", static_cast<unsigned long long>(id),
                         static_cast<int>(session->peer().size()), session->peer().data());
        for (;;)
        {
            auto message = co_await session->async_receive();
            if (state_.load() == State::Running)
            {
                handle_control_message(id, session, message);
            }
        }
    }
    catch (const asio::system_error &exception)
    {
        if (exception.code() != asio::experimental::error::channel_cancelled &&
            exception.code() != asio::experimental::error::channel_closed)
        {
            failure = exception.what();
        }
    }
    catch (const std::exception &exception)
    {
        failure = exception.what();
    }
    catch (...)
    {
        failure = "unknown exception";
    }

    if (!connected && state_.load() == State::Running)
    {
        control_blacklist_.record_failure(source, "control authentication incomplete");
    }
    if (connected)
        detach({"", id, {}});
    registry_.remove(id);
    co_await session->async_disconnect();
    if (!failure.empty() && state_.load() == State::Running)
    {
        journal_.record(NodeJournal::Level::Warn, connected ? "control.failed" : "control.handshake_failed",
                        {connected ? "Control session interrupted" : "Control handshake incomplete"});
        PROXY_ERROR_PRINT("Control failed session_id=%llu peer=%.*s reason=%s", static_cast<unsigned long long>(id),
                          static_cast<int>(session->peer().size()), session->peer().data(), failure.c_str());
    }
    else if (connected)
    {
        PROXY_INFO_PRINT("Control [x] session_id=%llu peer=%.*s reason=%s", static_cast<unsigned long long>(id),
                         static_cast<int>(session->peer().size()), session->peer().data(),
                         state_.load() != State::Running ? "node stopping" : "channel closed");
    }
}

void RelayNode::detach(const AgentPeer &peer)
{
    for (const auto &relay : relay_sessions_)
        relay->control_disconnected(peer);
    if (peer.node.empty() && state_.load() == State::Running && topology_->members().size() > 1)
        cluster_mgr_->broadcast(CtrlMessage(CtrlCommand::RelayDetach, njson{{"agent_session_id", peer.session_id}}));
}

void RelayNode::cluster_failed(std::string reason)
{
    const auto state = state_.load();
    if (state != State::Running && state != State::Stopping)
    {
        return;
    }
    state_.store(State::Stopping);
    // Wake Flow cleanup before stop_control() waits for the relay tasks to exit.
    nodelink_mgr_->control_failed(reason);
    invalidate_relays(reason);
    journal_.record(NodeJournal::Level::Error, "cluster.failed", {"Fatal cluster control failure"});
    PROXY_ERROR_PRINT("Node failed reason=%s", reason.c_str());
    if (failure_handler_)
    {
        failure_handler_(std::move(reason));
    }
}

void RelayNode::handle_cluster_message(CtrlCommand command, CtrlMessage message)
{
    const auto group = ctrl_command_group(command);
    const auto subgroup = ctrl_command_subgroup(command);
    if (group == CtrlCommand::Relay && subgroup != CtrlCommand::RelayPeer)
    {
        handle_cluster_relay(command, std::move(message));
        return;
    }
    if (group == CtrlCommand::Link || group == CtrlCommand::Flow)
    {
        if (state_.load() == State::Running || command != CtrlCommand::FlowOpen)
        {
            nodelink_mgr_->handle(command, std::move(message));
        }
        return;
    }
    if (subgroup == CtrlCommand::RelayPeer)
    {
        if (state_.load() == State::Running)
        {
            handle_relay_peer(command, message);
        }
        return;
    }

    switch (command)
    {
    case CtrlCommand::TopologyMembers:
        if (topology_->update_members(config::message_params(message)) && state_.load() == State::Running)
        {
            nodelink_mgr_->members_changed();
            invalidate_relays();
        }
        break;
    case CtrlCommand::TopologyReport:
        topology_->update_report(config::message_params(message));
        break;
    case CtrlCommand::ClusterError: {
        auto reason = config::message_params(message).value("reason", "");
        if (reason.empty())
        {
            reason = "cluster control failed";
        }
        journal_.record(NodeJournal::Level::Error, "cluster.disconnected", {"Master control unavailable"});
        nodelink_mgr_->control_failed(reason);
        invalidate_relays(reason);
        break;
    }
    default:
        control_->handle_cluster(command, std::move(message));
        break;
    }
}

void RelayNode::handle_control_message(SessionId id, const ControlSessionPtr &session, const CtrlMessage &message)
{
    const auto &params = config::message_params(message);
    const auto command = message.type();
    switch (command)
    {
    case CtrlCommand::RelayOpen:
    case CtrlCommand::RelayAttach:
    case CtrlCommand::RelayReject:
    case CtrlCommand::RelayCancel:
        if (const auto target = config::optional_string(params, "node_id", config_.cluster.node_id);
            target != config_.cluster.node_id)
        {
            auto values = params;
            values["agent_session_id"] = id;
            if (command == CtrlCommand::RelayOpen)
            {
                values["accessor"] = std::string(session->peer());
            }
            if (cluster_mgr_->send(target, CtrlMessage(command, std::move(values))) !=
                    ClusterMgr::SendResult::Submitted &&
                command == CtrlCommand::RelayOpen)
            {
                session->send(CtrlMessage(CtrlCommand::RelayError,
                    njson{{"request_id", config::require_unsigned(params, "request_id", true)},
                          {"node_id", target}, {"reason", "entry unavailable"}}));
            }
        }
        else
        {
            handle_relay(command, AgentPeer{"", id, std::string(session->peer())}, message);
        }
        return;
    default:
        if (!control_->handle_client(id, session, command, params))
        {
            throw std::invalid_argument("Unknown control command: " + message.command);
        }
    }
}

bool RelayNode::RequestKey::operator<(const RequestKey &other) const noexcept
{
    return std::tie(peer.node, peer.session_id, request) <
           std::tie(other.peer.node, other.peer.session_id, other.request);
}

NodeSessionList::iterator RelayNode::track_relay(std::unique_ptr<NodeSession> relay)
{
    const auto position = relay_sessions_.insert(relay_sessions_.end(), std::move(relay));
    auto &session = **position;
    ScopeGuard rollback([&]() noexcept { relay_sessions_.erase(position); });
    auto *multi = session.multi();
    if (const auto *consumer = session.consumer())
    {
        if (!requests_.emplace(RequestKey{*consumer, session.request_id_}, &session).second)
        {
            throw std::invalid_argument("duplicate relay request");
        }
    }
    else
    {
        // Egress must accept duplicate peer.open even before its coroutine starts.
        bind_flow(*multi);
    }
    // Commit capacity only after the initial identity has been indexed.
    udp_count_ += session.protocol() == RelayProtocol::Udp;
    multi_count_ += multi != nullptr;
    rollback.dismiss();
    return position;
}

void RelayNode::bind_endpoint(NodeSession &relay)
{
    endpoints_.insert_or_assign(relay.uuid(), &relay);
}

void RelayNode::bind_flow(MultiSession &relay)
{
    if (!flows_.emplace(relay.flow_key(), &relay).second)
    {
        throw std::invalid_argument("duplicate relay flow");
    }
}

// A draining relay must never erase a later owner's index entry.
template <class Index>
static void erase_owned(Index &index, const typename Index::key_type &key, const NodeSession &owner) noexcept
{
    const auto it = index.find(key);
    if (it != index.end() && it->second == &owner)
        index.erase(it);
}

void RelayNode::release_request(NodeSession &session) noexcept
{
    if (const auto *consumer = session.consumer(); consumer && session.request_id_)
    {
        erase_owned(requests_, {*consumer, session.request_id_}, session);
        session.request_id_ = 0;
    }
}

void RelayNode::remove_relay(NodeSessionList::iterator position) noexcept
{
    auto &session = **position;
    release_request(session);
    if (const auto uuid = session.uuid())
        erase_owned(endpoints_, uuid, session);
    if (auto *multi = session.multi())
    {
        erase_owned(flows_, multi->flow_key(), session);
        --multi_count_;
    }
    udp_count_ -= session.protocol() == RelayProtocol::Udp;
    relay_sessions_.erase(position);
}

void RelayNode::start_relay(std::unique_ptr<NodeSession> relay)
{
    if (relay->multi() && multi_count_ >= config_.control.max_connections)
    {
        throw std::runtime_error("relay path capacity reached");
    }
    const bool datagram = relay->protocol() == RelayProtocol::Udp;
    const auto capacity = datagram ? config_.datagram.max_relays : config_.tcp.max_relays;
    const auto count = datagram ? udp_count_ : relay_sessions_.size() - udp_count_;
    if (count >= capacity)
    {
        throw std::runtime_error("relay capacity reached");
    }
    const auto position = track_relay(std::move(relay));
    ScopeGuard rollback([&]() noexcept { remove_relay(position); });
    auto &session = **position;
    asio::co_spawn(control_executor_, session.run(),
                   asio::bind_cancellation_slot(
                       session.cancellation_slot(), [self = shared_from_this(), position](std::exception_ptr error) {
                           if (error)
                           {
                               PROXY_ERROR_PRINT("Relay task failed reason=%s", exception_description(error).c_str());
                           }
                           self->remove_relay(position);
                           if (self->relay_sessions_.empty())
                           {
                               self->relays_done_.cancel();
                           }
                       }));
    rollback.dismiss();
}

void RelayNode::handle_relay(CtrlCommand command, const AgentPeer &session, const CtrlMessage &message)
{
    switch (command)
    {
    case CtrlCommand::RelayAttach: {
        RelayAttach request{};
        try
        {
            request = RelayAttach::from_msg(message);
        }
        catch (const std::invalid_argument &error)
        {
            PROXY_DEBUG_PRINT("Relay attach ignored reason=%s", error.what());
            return;
        }
        if (const auto it = endpoints_.find(request.uuid); it != endpoints_.end())
        {
            it->second->handle_attach(session, request);
        }
        break;
    }
    case CtrlCommand::RelayCancel:
    case CtrlCommand::RelayReject: {
        const auto &params = *message.params;
        const auto request = config::optional_unsigned(params, "request_id", true);
        const auto uuid = config::optional_unsigned(params, "uuid", true);
        if (request.has_value() == uuid.has_value() || (command == CtrlCommand::RelayReject && !uuid))
        {
            throw std::invalid_argument("invalid relay cancellation identity");
        }
        auto reason = config::optional_string(
            params, "reason", command == CtrlCommand::RelayReject ? "producer rejected relay" : "relay cancelled");
        if (uuid)
        {
            if (const auto it = endpoints_.find(*uuid); it != endpoints_.end())
            {
                it->second->handle_cancel(command, session, std::move(reason));
            }
        }
        else if (const auto it = requests_.find({session, *request}); it != requests_.end())
        {
            it->second->handle_cancel(command, session, std::move(reason));
        }
        break;
    }
    case CtrlCommand::RelayOpen: {
        const auto &params = *message.params;
        const auto request = config::require_unsigned(params, "request_id", true);
        const auto service = config::message_service(params);
        const auto protocol = config::message_protocol(params);
        const bool multi = params.contains("path");
        try
        {
            if (params.contains("uuid"))
            {
                throw std::invalid_argument("relay.open requires request_id only");
            }
            RelayRequest values{service, protocol, request};
            if (multi)
            {
                values.path = params.at("path").get<std::vector<std::string>>();
                values.epoch = config::require_unsigned(params, "epoch", true);
                const auto &path = values.path;
                if (path.size() < 2 || path.front() != config_.cluster.node_id ||
                    values.epoch != topology_->epoch())
                {
                    throw std::invalid_argument("invalid path or stale epoch");
                }
            }
            if (const auto it = requests_.find({session, request}); it != requests_.end())
            {
                it->second->replay_open(values);
                return;
            }
            if (multi)
            {
                start_relay(std::make_unique<MultiSession>(*this, session, std::move(values), true));
            }
            else
            {
                auto producer = registry_.find_service(service);
                if (!producer || producer->protocol != protocol)
                {
                    throw std::runtime_error(!producer ? relay_reason::service_unavailable : relay_reason::protocol_mismatch);
                }
                start_relay(std::make_unique<SingleSession>(*this, session, producer->peer, std::move(values),
                                                            std::move(producer->traffic)));
            }
        }
        catch (const std::exception &error)
        {
            const std::string_view reason = error.what();
            journal_.record(NodeJournal::Level::Warn, "relay.rejected",
                            {reason == relay_reason::service_unavailable || reason == relay_reason::protocol_mismatch
                                 ? reason : "Relay admission failed",
                             " · ", service, "/", relay_protocol_name(protocol)});
            send_relay_error(session, request, service, protocol, error.what(), multi ? "validate" : "");
        }
        break;
    }
    default:
        break;
    }
}

void RelayNode::handle_relay_peer(CtrlCommand command, const CtrlMessage &message)
{
    const auto &params = *message.params;
    PeerEvent event{config::require_unsigned(params, "epoch", true), config::require_unsigned(params, "flow_id", true),
                    params.at("source").get<std::string>()};
    if (command == CtrlCommand::RelayPeerAttached || command == CtrlCommand::RelayPeerReady)
    {
        event.limits = UdpLimits::read(params);
    }
    if (command == CtrlCommand::RelayPeerClose)
    {
        event.stage = config::optional_string(params, "stage", "control");
        event.reason = config::optional_string(params, "reason", "peer closed");
    }
    if (const auto it = flows_.find({event.epoch, event.flow_id}); it != flows_.end())
    {
        it->second->handle_peer(command, event);
        return;
    }
    if (command != CtrlCommand::RelayPeerOpen)
    {
        return;
    }
    try
    {
        const auto protocol = config::message_protocol(params);
        if (!nodelink_mgr_->egress_ready(event.epoch, event.flow_id, event.source,
                                         protocol == RelayProtocol::Udp ? RelayProtocol::Udp : RelayProtocol::Tcp))
        {
            throw std::runtime_error("flow unavailable or wrong endpoint");
        }
        const auto service_name = config::message_service(params);
        auto service = registry_.find_service(service_name);
        if (!service || service->protocol != protocol)
        {
            throw std::runtime_error(!service ? relay_reason::service_unavailable : relay_reason::protocol_mismatch);
        }
        RelayRequest request{service_name, protocol};
        request.epoch = event.epoch;
        request.flow_id = event.flow_id;
        request.peer = event.source;
        request.accessor = config::optional_string(params, "accessor", "");
        start_relay(std::make_unique<MultiSession>(*this, service->peer, std::move(request), false,
                                                   std::move(service->traffic)));
    }
    catch (const std::exception &error)
    {
        PROXY_DEBUG_PRINT("Relay peer command=%s reason=%s", message.command.c_str(), error.what());
        cluster_mgr_->send(event.source, CtrlMessage(CtrlCommand::RelayPeerClose, njson{{"epoch", event.epoch},
                                                                                        {"flow_id", event.flow_id},
                                                                                        {"stage", "bind"},
                                                                                        {"reason", error.what()}}));
    }
}

void RelayNode::invalidate_relays(std::string reason)
{
    for (const auto &relay : relay_sessions_)
    {
        relay->invalidate(topology_->epoch(), reason);
    }
}

asio::awaitable<void> RelayNode::stop_relays()
{
    for (const auto &relay : relay_sessions_)
    {
        relay->cancel("control", "node stopping");
    }
    while (!relay_sessions_.empty())
    {
        relays_done_.expires_at(std::chrono::steady_clock::time_point::max());
        co_await relays_done_.async_wait(use_nothrow_awaitable);
    }
}

void RelayNode::send_relay_error(const AgentPeer &route, std::uint64_t request, const std::string &service,
                                 RelayProtocol protocol, const std::string &reason, std::string_view stage,
                                 std::string_view destination)
{
    njson values{{"request_id", request}, {"reason", reason}};
    if (!stage.empty())
    {
        values["stage"] = stage;
    }
    if (reason == relay_reason::service_unavailable || reason == relay_reason::protocol_mismatch)
    {
        values["service"] = service;
        values["protocol"] = relay_protocol_name(protocol);
        if (!destination.empty())
        {
            values["destination"] = destination;
        }
    }
    send_relay(route, CtrlMessage(CtrlCommand::RelayError, std::move(values)));
}

bool RelayNode::send_relay(const AgentPeer &route, CtrlMessage message)
{
    auto &params = *message.params;
    params["node_id"] = config_.cluster.node_id;
    const auto command = message.type();
    if (command == CtrlCommand::RelayOpened || command == CtrlCommand::RelayOffer)
    {
        params.update(config_.cluster.network_ports.to_params());
    }
    if (route.node.empty())
    {
        const auto session = registry_.find_session(route.session_id);
        if (!session)
        {
            return false;
        }
        session->send(std::move(message));
        return true;
    }
    params["agent_session_id"] = route.session_id;
    return cluster_mgr_->send(route.node, std::move(message)) == ClusterMgr::SendResult::Submitted;
}

void RelayNode::handle_cluster_relay(CtrlCommand command, CtrlMessage message)
{
    auto &params = *message.params;
    const auto source = params.at("source").get<std::string>();
    const auto id = config::require_unsigned(params, "agent_session_id", true);
    switch (command)
    {
    case CtrlCommand::RelayOpen:
    case CtrlCommand::RelayCancel:
    case CtrlCommand::RelayAttach:
    case CtrlCommand::RelayReject:
        if (state_.load() == State::Running || command != CtrlCommand::RelayOpen)
        {
            handle_relay(command, AgentPeer{source, id, config::optional_string(params, "accessor", "")}, message);
        }
        return;
    case CtrlCommand::RelayDetach:
        detach({source, id, {}});
        return;
    case CtrlCommand::RelayOpened:
    case CtrlCommand::RelayReady:
    case CtrlCommand::RelayClosed:
    case CtrlCommand::RelayError:
    case CtrlCommand::RelayOffer:
        if (const auto session = registry_.find_session(id))
        {
            params["node_id"] = source;
            params.erase("source");
            params.erase("agent_session_id");
            params.erase("target");
            session->send(std::move(message));
        }
        return;
    default:
        return;
    }
}
