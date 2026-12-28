#include "member_access.h"
#include "node_test_config.h"
#include "node_session.h"
#include <array>
#include <future>
#include <iostream>

TEST_MEMBER(RelayNode, start_relay)
TEST_MEMBER(RelayNode, track_relay)
TEST_MEMBER(RelayNode, bind_endpoint)
TEST_MEMBER(RelayNode, release_request)
TEST_MEMBER(RelayNode, remove_relay)
TEST_MEMBER(RelayNode, requests_)
TEST_MEMBER(RelayNode, endpoints_)
TEST_MEMBER(RelayNode, flows_)
TEST_MEMBER(RelayNode, udp_count_)
TEST_MEMBER(RelayNode, multi_count_)
TEST_MEMBER(RelayNode, relay_sessions_)
TEST_MEMBER(RelayNode, journal_)
TEST_MEMBER(RelayNode, udp_capacity_log_)
TEST_MEMBER(RelayNode, state_)
TEST_MEMBER(RelayNode, stop_relays)
TEST_MEMBER(RelayNode, handle_relay_peer)
TEST_MEMBER(RelayNode, handle_relay)
TEST_MEMBER(RelayNode, handle_cluster_message)
TEST_MEMBER(NodeSession, stage_)
TEST_MEMBER(NodeSession, progress_)
TEST_MEMBER(NodeSession, close_reason_)
TEST_MEMBER(NodeSession, transfer_)
TEST_MEMBER(SessionTransfer, authorized_)
TEST_MEMBER(SingleSession, endpoint_)
TEST_MEMBER(MultiSession, endpoint_)

using namespace std::chrono_literals;

static void require_capacity(bool value, const char *reason)
{
    if (!value)
        throw std::runtime_error(reason);
}

/** @brief Reject malformed business fields before dispatch even when there is no matching session. */
static void verify_relay_entry_validation(RelayNode &node, const AgentPeer &agent)
{
    const std::array<njson, 9> invalid_requests{
        njson::object(), njson{{"request_id", 7.0}}, njson{{"request_id", 0U}}, njson{{"uuid", 0U}},
        njson{{"uuid", 41.0}}, njson{{"request_id", 7U}, {"uuid", 42U}}, njson{{"uuid", 41U}, {"reason", false}},
        njson{{"uuid", 41U}, {"reason", nullptr}}, njson{{"request_id", 7U}, {"uuid", nullptr}}};
    for (const auto command : {CtrlCommand::RelayCancel, CtrlCommand::RelayReject})
    {
        for (const auto &params : invalid_requests)
        {
            bool rejected = false;
            try
            {
                test_access::RelayNode_handle_relay(node, command, agent, CtrlMessage(command, params));
            }
            catch (const std::invalid_argument &)
            {
                rejected = true;
            }
            require_capacity(rejected, "Malformed cancellation depended on finding a matching session");
        }
    }
    for (const auto *field : {"stage", "reason"})
    {
        njson params{{"epoch", 17U}, {"flow_id", 39U}, {"source", "peer"}};
        params[field] = false;
        bool rejected = false;
        try
        {
            test_access::RelayNode_handle_relay_peer(node, CtrlCommand::RelayPeerClose,
                                                     CtrlMessage(CtrlCommand::RelayPeerClose, params));
        }
        catch (const std::invalid_argument &)
        {
            rejected = true;
        }
        require_capacity(rejected, "Malformed peer diagnostics depended on finding a matching session");
    }
    require_capacity(test_access::RelayNode_relay_sessions_(node).empty(), "Invalid business messages created a session");
}

/** @brief Preserve authenticated ownership, single-key dispatch and cancellation defaults through the real entry. */
static void verify_cancellation_dispatch(RelayNode &node, const AgentPeer &consumer,
                                          const AgentPeer &producer, const AgentPeer &unrelated)
{
    auto &relays = test_access::RelayNode_relay_sessions_(node);
    auto local = std::make_unique<SingleSession>(node, consumer, producer,
                                                RelayRequest{"events", RelayProtocol::Tcp, 7}, SRVTrafficPtr{});
    test_access::SingleSession_endpoint_(*local) = {{41, 21, 4444}, {41, 22, 4444}};
    auto ingress = std::make_unique<MultiSession>(
        node, consumer, RelayRequest{"events", RelayProtocol::Tcp, 8, {"test-master", "peer"}, 17}, true);
    test_access::MultiSession_endpoint_(*ingress) = {42, 23, 4444};
    auto egress = std::make_unique<MultiSession>(
        node, producer, RelayRequest{"events", RelayProtocol::Tcp, 0, {}, 17, 39, "peer"}, false);
    test_access::MultiSession_endpoint_(*egress) = {43, 24, 4444};
    const auto first = test_access::RelayNode_track_relay(node, std::move(local));
    const auto second = test_access::RelayNode_track_relay(node, std::move(ingress));
    const auto third = test_access::RelayNode_track_relay(node, std::move(egress));
    for (auto it : {first, second, third})
    {
        test_access::RelayNode_bind_endpoint(node, **it);
    }
    bool duplicate = false;
    try
    {
        test_access::RelayNode_track_relay(node, std::make_unique<MultiSession>(
            node, producer, RelayRequest{"events", RelayProtocol::Udp, 0, {}, 17, 39, "peer"}, false));
    }
    catch (const std::invalid_argument &)
    {
        duplicate = true;
    }
    require_capacity(duplicate && test_access::RelayNode_multi_count_(node) == 2 &&
                         test_access::RelayNode_udp_count_(node) == 0 &&
                         test_access::RelayNode_flows_(node).at({17, 39}) == third->get(),
                     "Failed insertion changed the original flow or retained capacity");
    duplicate = false;
    try
    {
        test_access::RelayNode_track_relay(node, std::make_unique<SingleSession>(
            node, consumer, producer, RelayRequest{"events", RelayProtocol::Udp, 8}, SRVTrafficPtr{}));
    }
    catch (const std::invalid_argument &)
    {
        duplicate = true;
    }
    require_capacity(duplicate && test_access::RelayNode_requests_(node).size() == 2 &&
                         test_access::RelayNode_udp_count_(node) == 0 && relays.size() == 3,
                     "Duplicate request changed the original session or retained capacity");
    test_access::RelayNode_handle_relay_peer(node, CtrlCommand::RelayPeerOpen,
        CtrlMessage(CtrlCommand::RelayPeerOpen, njson{{"epoch", 17U}, {"flow_id", 39U}, {"source", "peer"}}));
    require_capacity(relays.size() == 3 && !test_access::NodeSession_close_reason_(**third),
                     "Duplicate peer open parsed creation fields before matching its existing session");
    const auto deliver = [&](CtrlCommand command, const AgentPeer &agent, njson params) {
        test_access::RelayNode_handle_relay(node, command, agent, CtrlMessage(command, std::move(params)));
    };
    const auto reject_invalid = [&](CtrlCommand command, njson params) {
        try
        {
            deliver(command, consumer, std::move(params));
        }
        catch (const std::invalid_argument &)
        {
            return;
        }
        throw std::runtime_error("Ambiguous or wrong-role relay identity was accepted");
    };
    reject_invalid(CtrlCommand::RelayCancel, {{"request_id", 7U}, {"uuid", 42U}});
    reject_invalid(CtrlCommand::RelayReject, {{"request_id", 7U}});
    deliver(CtrlCommand::RelayCancel, unrelated, {{"request_id", 7U}});
    deliver(CtrlCommand::RelayCancel, unrelated, {{"uuid", 42U}});
    deliver(CtrlCommand::RelayReject, consumer, {{"uuid", 41U}});
    for (const auto &relay : relays)
    {
        require_capacity(!test_access::NodeSession_close_reason_(*relay),
                         "Unrelated Agent or wrong-role rejection cancelled a session");
    }
    deliver(CtrlCommand::RelayCancel, consumer, {{"request_id", 7U}, {"reason", ""}});
    require_capacity(test_access::NodeSession_close_reason_(**first) == std::optional<std::string>("") &&
                         !test_access::NodeSession_close_reason_(**second),
                     "Request cancellation affected another session or lost an empty cause");
    deliver(CtrlCommand::RelayCancel, consumer, {{"uuid", 41U}, {"reason", "later failure"}});
    require_capacity(test_access::NodeSession_close_reason_(**first) == std::optional<std::string>(""),
                     "A late cancellation replaced the first cause");
    deliver(CtrlCommand::RelayCancel, consumer, {{"uuid", 42U}});
    require_capacity(test_access::NodeSession_close_reason_(**second) ==
                         std::optional<std::string>("relay cancelled"),
                     "UUID cancellation lost its default reason");
    test_access::RelayNode_release_request(node, **second);
    const auto replacement = test_access::RelayNode_track_relay(node, std::make_unique<SingleSession>(
        node, consumer, producer, RelayRequest{"replacement", RelayProtocol::Tcp, 8}, SRVTrafficPtr{}));
    require_capacity(relays.size() == 4 && test_access::RelayNode_endpoints_(node).at(42) == second->get(),
                     "Releasing a request freed the draining endpoint or capacity");
    test_access::RelayNode_remove_relay(node, second);
    deliver(CtrlCommand::RelayCancel, consumer, {{"request_id", 8U}, {"reason", "replacement"}});
    require_capacity(test_access::NodeSession_close_reason_(**replacement) == "replacement",
                     "Draining the previous relay erased a reused request ID");
    deliver(CtrlCommand::RelayReject, consumer, {{"uuid", 43U}});
    require_capacity(!test_access::NodeSession_close_reason_(**third), "Wrong Agent rejected a peer endpoint");
    deliver(CtrlCommand::RelayReject, producer, {{"uuid", 43U}});
    require_capacity(test_access::NodeSession_close_reason_(**third) ==
                         std::optional<std::string>("producer rejected relay"),
                     "Producer rejection lost its default reason");
    test_access::RelayNode_track_relay(node, std::make_unique<MultiSession>(
        node, producer, RelayRequest{"events", RelayProtocol::Tcp, 0, {}, 17, 40, "peer"}, false));
    test_access::RelayNode_handle_relay_peer(node, CtrlCommand::RelayPeerClose,
        CtrlMessage(CtrlCommand::RelayPeerClose, njson{{"epoch", 17U}, {"flow_id", 40U}, {"source", "peer"}}));
    require_capacity(test_access::NodeSession_close_reason_(*relays.back()) ==
                         std::optional<std::string>("peer closed") &&
                         test_access::NodeSession_stage_(*relays.back()) == "control",
                     "Peer close lost its default diagnostics");
    while (!relays.empty())
    {
        test_access::RelayNode_remove_relay(node, relays.begin());
    }
}

// Exercise instance events on control_io before any endpoint or business task is installed.
static void verify_session_events(RelayNode &node, const AgentPeer &consumer,
                                  const AgentPeer &producer, const AgentPeer &unrelated)
{
    for (const auto *field : {"epoch", "flow_id"})
    {
        njson invalid{{"epoch", 17U}, {"flow_id", 39U}, {"source", "peer"}};
        invalid.erase(field);
        bool rejected = false;
        try
        {
            test_access::RelayNode_handle_relay_peer(node, CtrlCommand::RelayPeerOpen,
                                                     CtrlMessage(CtrlCommand::RelayPeerOpen, invalid));
        }
        catch (const std::invalid_argument &error)
        {
            rejected = error.what() == std::string(field) + " is required";
        }
        require_capacity(rejected, "Invalid peer identity lost its original error while constructing a reply");
    }

    const RelayRequest request{"events", RelayProtocol::Tcp, 7, {"test-master", "peer"}, 17};
    MultiSession ingress(node, consumer, request, true);
    SingleSession single(node, consumer, producer,
                       RelayRequest{"events", RelayProtocol::Tcp, 7},
                       std::make_shared<ServiceTraffic>());
    unsigned ingress_cancelled = 0;
    unsigned single_cancelled = 0;
    ingress.cancellation_slot().assign([&](asio::cancellation_type) { ++ingress_cancelled; });
    single.cancellation_slot().assign([&](asio::cancellation_type) { ++single_cancelled; });
    ingress.replay_open(request);
    ingress.replay_open(request);
    single.replay_open(RelayRequest{"events", RelayProtocol::Tcp, 7});
    require_capacity(ingress_cancelled == 0 && single_cancelled == 0,
                     "Opening duplicate cancelled a business instance");
    for (const auto *field : {"path", "epoch", "service", "protocol"})
    {
        auto conflict = request;
        if (std::string_view(field) == "path")
        {
            conflict.path = {"test-master", "other"};
        }
        else if (std::string_view(field) == "epoch")
        {
            conflict.epoch = 18;
        }
        else if (std::string_view(field) == "protocol")
        {
            conflict.protocol = RelayProtocol::Tls;
        }
        else
        {
            conflict.service = "other-service";
        }
        bool rejected = false;
        try
        {
            ingress.replay_open(conflict);
        }
        catch (const std::invalid_argument &error)
        {
            rejected = std::string_view(error.what()) == "relay request conflicts with existing request";
        }
        require_capacity(rejected && ingress_cancelled == 0, "Conflicting duplicate changed the existing instance");
    }
    ingress.invalidate(17, {});
    ingress.control_disconnected(unrelated);
    single.invalidate(18, "cluster control failed");
    single.control_disconnected(unrelated);
    require_capacity(ingress_cancelled == 0 && single_cancelled == 0,
                     "Unrelated disconnect or unchanged epoch cancelled a healthy instance");
    ingress.control_disconnected(consumer);
    single.control_disconnected(producer);
    require_capacity(ingress_cancelled == 1 && single_cancelled == 1,
                     "Owning control disconnect did not cancel its instance");

    for (const bool force : {false, true})
    {
        MultiSession invalidated(node, consumer, request, true);
        unsigned cancelled = 0;
        invalidated.cancellation_slot().assign([&](asio::cancellation_type) { ++cancelled; });
        invalidated.invalidate(force ? 17 : 18, force ? "cluster control failed" : "");
        invalidated.invalidate(18, "later failure");
        require_capacity(cancelled == 1, "Epoch or cluster failure did not cancel exactly once");
    }

    auto peer_params = request;
    peer_params.flow_id = 39;
    peer_params.peer = "peer";
    const auto position = test_access::RelayNode_track_relay(
        node, std::make_unique<MultiSession>(node, producer, peer_params, false));
    auto &egress = **position;
    unsigned egress_cancelled = 0;
    egress.cancellation_slot().assign([&](asio::cancellation_type) { ++egress_cancelled; });
    const auto deliver = [&](CtrlCommand command, njson params) {
        test_access::RelayNode_handle_relay_peer(node, command, CtrlMessage(command, std::move(params)));
    };
    const njson identity{{"epoch", 17U}, {"flow_id", 39U}, {"source", "peer"}, {"reason", ""}};
    for (const auto *field : {"epoch", "flow_id", "source"})
    {
        auto wrong = identity;
        wrong[field] = std::string_view(field) == "source" ? njson("other-peer") : njson(99U);
        deliver(CtrlCommand::RelayPeerClose, wrong);
        require_capacity(egress_cancelled == 0, "Unmatched peer message cancelled an unrelated instance");
    }
    for (const auto command : {CtrlCommand::RelayPeerReady, CtrlCommand::RelayPeerFinished})
    {
        deliver(command, identity);
        deliver(command, identity);
        require_capacity(egress_cancelled == 0, "Duplicate peer notification cancelled its instance");
    }
    deliver(CtrlCommand::RelayPeerClose, identity);
    require_capacity(egress_cancelled == 1, "Authenticated matching peer close did not cancel its instance");
    egress.cancel("late", "later failure");
    const auto &peer_reason = test_access::NodeSession_close_reason_(egress);
    require_capacity(peer_reason && peer_reason->empty() && egress_cancelled == 1,
                     "An empty peer close reason was lost or cancellation was repeated");
    deliver(CtrlCommand::RelayPeerOpen, identity);
    require_capacity(egress_cancelled == 1 && test_access::RelayNode_flows_(node).contains({17, 39}),
                     "Closing instance released its peer identity before draining");
    test_access::RelayNode_remove_relay(node, position);
}

// One cluster failure must retain the same cause across every affected session type.
static void verify_cluster_failure_reason(RelayNode &node, const AgentPeer &agent)
{
    const std::array cases{
        std::pair{njson{{"reason", "specific cluster failure"}}, std::string("specific cluster failure")},
        std::pair{njson::object(), std::string("cluster control failed")},
        std::pair{njson{{"reason", ""}}, std::string("cluster control failed")}};
    auto &relays = test_access::RelayNode_relay_sessions_(node);
    for (const auto &[params, expected] : cases)
    {
        test_access::RelayNode_track_relay(node, std::make_unique<SingleSession>(
            node, agent, agent, RelayRequest{"local", RelayProtocol::Tcp, 1}, std::make_shared<ServiceTraffic>()));
        test_access::RelayNode_track_relay(node, std::make_unique<SingleSession>(
            node, agent, AgentPeer{"peer", 42, "producer"}, RelayRequest{"remote", RelayProtocol::Tcp, 2},
            std::make_shared<ServiceTraffic>()));
        for (const bool ingress : {true, false})
        {
            test_access::RelayNode_track_relay(node, std::make_unique<MultiSession>(
                node, agent, RelayRequest{"multi", RelayProtocol::Tcp, 3, {"test-master", "peer"}, 17, 39, "peer"},
                ingress));
        }
        test_access::RelayNode_handle_cluster_message(node, CtrlCommand::ClusterError,
                                                      CtrlMessage(CtrlCommand::ClusterError, params));
        test_access::RelayNode_handle_cluster_message(
            node, CtrlCommand::ClusterError, CtrlMessage(CtrlCommand::ClusterError, njson{{"reason", "later failure"}}));
        require_capacity(!test_access::NodeSession_close_reason_(*relays.front()),
                         "Cluster failure cancelled a relay with only local Agents");
        for (auto it = std::next(relays.begin()); it != relays.end(); ++it)
        {
            const auto &reason = test_access::NodeSession_close_reason_(**it);
            require_capacity(reason && *reason == expected && test_access::NodeSession_stage_(**it) == "control",
                             "Cluster failure lost its original cause or a later failure replaced it");
        }
        while (!relays.empty())
        {
            test_access::RelayNode_remove_relay(node, relays.begin());
        }
    }
}


// A stopped control lifetime must finish without starting either transfer executor.
static asio::awaitable<void> verify_cancelled_before_start(RelayNode &node, const AgentPeer &agent)
{
    for (const std::string reason : {"first stop", ""})
    {
        for (unsigned mode = 0; mode < 3; ++mode)
        {
            auto traffic = std::make_shared<ServiceTraffic>();
            std::weak_ptr<ServiceTraffic> retained = traffic;
            std::unique_ptr<NodeSession> relay;
            if (mode == 0)
            {
                relay = std::make_unique<SingleSession>(node, agent, agent,
                                                      RelayRequest{"early-stop", RelayProtocol::Tcp, 9}, traffic);
            }
            else
            {
                relay = std::make_unique<MultiSession>(
                    node, agent, RelayRequest{"early-stop", RelayProtocol::Tcp, 9, {"test-master", "peer"}, 17, 39, "peer"},
                    mode == 1, traffic);
            }
            relay->cancel("control", reason);
            relay->cancel("late", "later failure");
            co_await relay->run();
            const auto &first_reason = test_access::NodeSession_close_reason_(*relay);
            require_capacity(test_access::NodeSession_stage_(*relay) == "control" &&
                                 first_reason && *first_reason == reason,
                             "Cleanup replaced the original cancellation cause");
            relay.reset();
            traffic.reset();
            require_capacity(retained.expired(), "An unstarted relay retained its accounting record");
        }
    }
}

int main()
{
    try
    {
        asio::io_context control(1);
        asio::io_context tcp_io(1);
        asio::io_context udp_io(1);
        asio::io_context data(1);
        asio::ssl::context ssl(asio::ssl::context::tls_server);
        auto config = make_test_node_config();
        config.control.address = config.tcp.address = config.datagram.address = "127.0.0.1";
        config.control.max_connections = 2;
        config.tcp.max_relays = 1;

        config.datagram.max_relays = 3;
        constexpr std::array cases{
            std::pair{RelayProtocol::Tcp, 1}, std::pair{RelayProtocol::Tls, 0},
            std::pair{RelayProtocol::Udp, 3}, std::pair{RelayProtocol::Dtls, 0}};
        RelayNode node(control, tcp_io, udp_io, data, ssl, config);
        const AgentPeer session{"", 1, "consumer"};
        const AgentPeer producer{"", 2, "producer"};
        const AgentPeer unrelated{"", 3, "unrelated"};
        auto early_stop = asio::co_spawn(control, verify_cancelled_before_start(node, session), asio::use_future);
        control.poll();
        require_capacity(early_stop.wait_for(0s) == std::future_status::ready,
                         "Pre-cancelled relay required a data task to finish");
        early_stop.get();

        std::uint64_t next_request = 100;
        auto make_relay = [&](RelayProtocol protocol) {
            return std::make_unique<SingleSession>(node, session, session,
                RelayRequest{"capacity", protocol, next_request++},
                std::make_shared<ServiceTraffic>());
        };
        auto poll_control = [&] { control.restart(); control.poll(); };
        auto reject = [&](RelayProtocol protocol) {
            bool rejected = false;
            try
            {
                test_access::RelayNode_start_relay(node, make_relay(protocol));
            }
            catch (const std::runtime_error &error)
            {
                rejected = std::string_view(error.what()) == "relay capacity reached";
            }
            require_capacity(rejected, "pending or closing Relay bypassed max_relays");
        };
        auto admit = [&] {
            for (auto [protocol, capacity] : cases)
            {
                for (int i = 0; i < capacity; ++i)
                {
                    test_access::RelayNode_start_relay(node, make_relay(protocol));
                }
                reject(protocol);
            }
        };
        const auto &relays = test_access::RelayNode_relay_sessions_(node);
        auto capacity_events = [&] {
            const auto report = test_access::RelayNode_journal_(node).report(njson::object(), "node");
            std::vector<std::string> events;
            for (const auto &entry : report.at("entries"))
            {
                if (entry.at("code") == "relay.capacity")
                {
                    require_capacity(entry.at("level") == "warn", "Wrong capacity event severity");
                    events.push_back(entry.at("detail").get<std::string>());
                }
            }
            return events;
        };
        auto cancel_all = [&] {
            for (const auto &relay : relays)
                relay->cancel("test", "cancelled");
        };
        auto drain = [&](bool shutdown = false) {
            std::future<void> stopped;
            if (shutdown)
            {
                // Only the last batch closes admission and exercises the one-shot shutdown wait.
                auto &state = test_access::RelayNode_state_(node);
                state.store(decltype(state.load())::Stopping);
                stopped = asio::co_spawn(control, test_access::RelayNode_stop_relays(node), asio::use_future);
            }
            else
            {
                asio::post(control, cancel_all);
            }
            const auto drained = [&] {
                return shutdown ? stopped.wait_for(0s) == std::future_status::ready : relays.empty();
            };
            for (unsigned step = 0; step < 128 && !drained(); ++step)
            {
                for (auto *io : {&control, &tcp_io, &udp_io, &data})
                {
                    io->restart();
                    io->poll();
                }
            }
            require_capacity(drained(), "closing Relays did not drain");
            if (shutdown)
                stopped.get();
            require_capacity(relays.empty() &&
                                 test_access::RelayNode_requests_(node).empty() &&
                                 test_access::RelayNode_endpoints_(node).empty() &&
                                 test_access::RelayNode_flows_(node).empty() &&
                                 test_access::RelayNode_udp_count_(node) == 0 &&
                                 test_access::RelayNode_multi_count_(node) == 0,
                             "Drained relays retained indices or capacity");
        };
        // TCP and TLS share one quota. UDP and DTLS share the other. Do not pump either transfer executor:
        // all admitted requests must remain counted while install is pending.
        asio::post(control, [&] {
            verify_relay_entry_validation(node, session);
            verify_cancellation_dispatch(node, session, producer, unrelated);
            verify_session_events(node, session, producer, unrelated);
            verify_cluster_failure_reason(node, session);
            admit();
            const auto events = capacity_events();
            require_capacity(events.size() == 2 &&
                             events[0].starts_with("pool=tcp used=1 limit=1 opening=1 active=0 closing=0 suppressed=0") &&
                             events[1].starts_with("pool=udp used=3 limit=3 opening=3 active=0 closing=0 suppressed=0"),
                             "Capacity samples mixed pools or logged every rejection");
            auto &progress = test_access::NodeSession_progress_(**std::next(relays.begin()));
            const auto original = progress;
            progress = decltype(original)::Ready;
            relays.back()->cancel("test", "draining");
            test_access::RelayNode_udp_capacity_log_(node).next = {};
            reject(RelayProtocol::Dtls);
            require_capacity(capacity_events().back().starts_with(
                                 "pool=udp used=3 limit=3 opening=1 active=1 closing=1 suppressed=1"),
                             "Capacity sample lost active, closing or suppressed counts");
            progress = original;
        });
        poll_control();
        require_capacity(test_access::RelayNode_relay_sessions_(node).size() == 4, "shared stream or UDP quota was exceeded");
        asio::post(control, [&] {
            cancel_all();
            for (const auto &entry : cases)
            {
                reject(entry.first);
            }
        });
        poll_control();
        drain();

        // Install a real pair, then pause TCP while the missing Agent forces run() into stop().
        asio::post(control, [&] { test_access::RelayNode_start_relay(node, make_relay(RelayProtocol::Tcp)); });
        poll_control();
        tcp_io.restart();
        tcp_io.poll();
        poll_control();
        asio::post(control, [&] {
            require_capacity(relays.size() == 1 && test_access::NodeSession_close_reason_(*relays.front()),
                             "Failed notification did not leave a draining session");
            auto &relay = static_cast<SingleSession &>(*relays.front());
            const auto &endpoint = test_access::SingleSession_endpoint_(relay).consumer;
            require_capacity(test_access::RelayNode_endpoints_(node).at(endpoint.uuid) == &relay,
                             "Draining relay lost its endpoint before data completion");
            const RelayAttach request{RelayAttach::Consumer, endpoint.uuid, endpoint.ticket, RelayAttach::ConnectionId{}};
            test_access::RelayNode_handle_relay(node, CtrlCommand::RelayAttach, session, RelayAttach::to_msg(request));
            const auto &roles = test_access::SessionTransfer_authorized_(test_access::NodeSession_transfer_(relay));
            require_capacity(!roles[0] && !roles[1], "Closing relay submitted a late attachment");
            cancel_all();
            cancel_all();
            reject(RelayProtocol::Tcp);
        });
        poll_control();
        drain();

        asio::post(control, admit);
        poll_control();
        require_capacity(test_access::RelayNode_relay_sessions_(node).size() == 4, "released quotas were not reusable");
        drain();

        auto make_multi = [&](bool ingress) {
            return std::make_unique<MultiSession>(
                node, session,
                RelayRequest{"capacity", RelayProtocol::Udp, 7, {"test-master", "peer"}, 17, 39, "peer"},
                ingress);
        };
        auto reject_multi = [&](bool ingress) {
            bool rejected = false;
            try
            {
                test_access::RelayNode_start_relay(node, make_multi(ingress));
            }
            catch (const std::runtime_error &error)
            {
                rejected = std::string_view(error.what()) == "relay path capacity reached";
            }
            require_capacity(rejected, "Ingress/egress bypassed the shared multi Relay quota");
        };
        for (unsigned attempt = 0; attempt < 2; ++attempt)
        {
            asio::post(control, [&] {
                auto ingress = make_multi(true);
                auto egress = make_multi(false);
                auto *ingress_session = ingress.get();
                auto *egress_session = egress.get();
                test_access::RelayNode_start_relay(node, std::move(ingress));
                test_access::RelayNode_start_relay(node, std::move(egress));
                reject_multi(true);
                reject_multi(false);
                if (attempt == 0)
                {
                    const auto sample = capacity_events().back();
                    require_capacity(sample.starts_with("pool=path used=2 limit=2 ") &&
                                         sample.find("suppressed=0 role=ingress") != std::string::npos,
                                     "Multi-hop quota did not report both endpoint roles");
                }
                ingress_session->cancel("test", "cancelled");
                egress_session->cancel("test", "cancelled");
                reject_multi(true);
                reject_multi(false);
                test_access::RelayNode_start_relay(node, make_relay(RelayProtocol::Tcp));
                require_capacity(test_access::RelayNode_relay_sessions_(node).size() == 3,
                                 "Multi quota affected Single admission or released closing instances early");
            });
            poll_control();
            drain(attempt == 1);
        }
        std::cout << "[PASS] Relay count includes pending, active and draining tasks per protocol\n";
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
