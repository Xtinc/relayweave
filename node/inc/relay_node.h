#ifndef RELAYWEAVE_RELAY_NODE_H
#define RELAYWEAVE_RELAY_NODE_H

#include "async_event.h"
#include "cluster_mgr.h"
#include "datagram_mgr.h"
#include "node_config.h"
#include "node_control.h"
#include "node_session.h"
#include "node_journal.h"
#include "nodelink_mgr.h"
#include "tls_channel.h"
#include "pipeline_mgr.h"
#include "registry_mgr.h"
#include "topology.h"
#include <atomic>
#include <functional>

/**
 * @brief Own Node modules and coordinate control sessions, relay admission, and shutdown.
 * @details Control state belongs to control_io; TCP/TLS, UDP, and NodeLink data each use a
 * distinct single-threaded executor. Members are ordered so borrowers are destroyed before
 * their dependencies. The io_context instances and external TLS context must outlive the Node.
 */
class RelayNode
{
    using tcp = asio::ip::tcp;
    using SessionId = RegistryMgr::SessionId;

    enum class State
    {
        Created,
        Running,
        Stopping,
        Stopped,
    };

  public:
    /**
     * @brief Construct modules with four distinct execution domains without starting listeners.
     * @param control_io Single-threaded io_context owning control sessions, topology, and business
     * coordination.
     * @param transfer_tcp_io Distinct single-threaded io_context owning raw TCP carriers and copy tasks.
     * @param transfer_udp_io Distinct single-threaded io_context owning the shared Agent UDP listener and
     * bindings.
     * @param cluster_data_io Distinct single-threaded io_context owning FlowProtocol and NodeLink data state.
     * @param ssl_context TLS server context borrowed for Agent control mTLS handshakes.
     * @param config Validated settings owned by this Node. Modules borrow them until all workers exit.
     * @pre All four io_context instances are distinct and each is driven by a single thread.
     * @throws std::invalid_argument If execution domains overlap or cluster credentials are inconsistent.
     */
    RelayNode(asio::io_context &control_io, asio::io_context &transfer_tcp_io, asio::io_context &transfer_udp_io,
              asio::io_context &cluster_data_io, asio::ssl::context &ssl_context, NodeConfig config);
    RelayNode(const RelayNode &) = delete;
    RelayNode &operator=(const RelayNode &) = delete;
    RelayNode(RelayNode &&) = delete;
    RelayNode &operator=(RelayNode &&) = delete;

    /**
     * @brief Start listeners and publish owned tasks exactly once.
     * @pre Called before worker run() calls, or on control_io, without overlapping stop().
     * @throws std::exception On setup failure; keep executors running and call stop() to drain tasks.
     * @param failure_handler Optional fatal-error notification on control_io; arrange owner-thread stop().
     */
    void start(std::function<void(std::string)> failure_handler = {});
    /**
     * @brief Stop admission, drain relays and shut down their dependencies.
     * @pre Called sequentially by the owner outside server executors, with workers still running.
     * @return False after fatal control failure or a handled shutdown error; repeated calls reuse the result.
     * @details Cluster, topology, control sessions and link events finish on control_io. Keep it running
     * until the data workers exit, then drain and join it before destroying the node. Submission or drain
     * exceptions leave shutdown retryable in the Stopping state.
     */
    bool stop();

  private:
    friend class ClusterMgr;
    friend class NodeSession;
    friend class SingleSession;
    friend class MultiSession;

    njson manage_revocations(const PeerIdentity &peer, bool admin, CtrlCommand command, const njson &params);
    void sync_revocations(const njson &policy);
    void publish_revocations(const njson &policy);
    asio::awaitable<void> control_accept_loop();
    /** @brief Count explicit handshake violations on control_io only while the Node is running. */
    void record_handshake_failure(PeerBlacklist &list, asio::ip::address_v4 source, const asio::system_error &error);
    asio::awaitable<void> run_control_session(SessionId id, ControlSessionPtr session, asio::ip::address_v4 source);
    void handle_cluster_message(CtrlCommand command, CtrlMessage message);
    /** @brief Stop admission and invalidate business state before notifying the external owner. */
    void cluster_failed(std::string reason);
    /** @brief Authorize the authenticated sender before local handling or forwarding to another Node. */
    void handle_control_message(SessionId id, const ControlSessionPtr &session, const PeerIdentity &peer,
                                bool dashboard_admin, const CtrlMessage &message);
    void detach(const AgentPeer &peer);

    void handle_relay(CtrlCommand command, const AgentPeer &session, const CtrlMessage &message);
    /** @brief Send a business notification directly or back through the Agent's primary Node. */
    bool send_relay(const AgentPeer &route, CtrlMessage message);
    void send_relay_error(const AgentPeer &route, std::uint64_t request, const std::string &service,
                          RelayProtocol protocol, const std::string &reason, std::string_view stage = {},
                          std::string_view destination = {});
    /** @brief Route incoming business messages without creating remote control sessions. */
    void handle_cluster_relay(CtrlCommand command, CtrlMessage message);
    void handle_relay_peer(CtrlCommand command, const CtrlMessage &message);
    void start_relay(std::unique_ptr<NodeSession> relay);
    /** @brief Sample the saturated quota on control_io at most once per second per pool. */
    void log_relay_capacity(NodeSession &request, bool path, std::size_t limit);
    NodeSessionList::iterator track_relay(std::unique_ptr<NodeSession> relay);
    void bind_endpoint(NodeSession &relay);
    void bind_flow(MultiSession &relay);
    void release_request(NodeSession &session) noexcept;
    void remove_relay(NodeSessionList::iterator position) noexcept;
    void invalidate_relays(std::string reason = {});
    /** @brief Stop control admission and drain relays before shutting down the data services. */
    asio::awaitable<bool> stop_control();
    asio::awaitable<void> stop_relays();

    asio::io_context::executor_type control_executor_;

    const NodeConfig config_;
    Revocations revocations_;
    asio::ssl::context &ssl_context_;
    asio::ssl::context cluster_context_{asio::ssl::context::tls};

    tcp::acceptor control_acceptor_;
    PeerBlacklist control_blacklist_{"agent-control"};
    AsyncEvent relays_done_;

    bool stop_ok_ = true;
    std::atomic<State> state_{State::Created};
    std::function<void(std::string)> failure_handler_;

    NodeJournal journal_;
    RegistryMgr registry_;
    RelayIdAllocator relay_id_allocator_;
    StreamPipeline tcp_pipeline_;
    DatagramMgr datagram_mgr_;
    ClusterMgr cluster_mgr_;
    NodeMetrics metrics_;
    Topology topology_;
    NodeLinkMgr nodelink_mgr_;
    // All indices borrow stable session storage on control_io until the root task drains.
    struct RequestKey
    {
        const AgentPeer &peer;
        std::uint64_t request;
        bool operator<(const RequestKey &other) const noexcept;
    };
    NodeSessionList relay_sessions_;
    std::map<RequestKey, NodeSession *> requests_;
    std::map<std::uint64_t, NodeSession *> endpoints_;
    std::map<std::pair<std::uint64_t, std::uint64_t>, MultiSession *> flows_;
    std::size_t udp_count_ = 0;
    std::size_t multi_count_ = 0;
    /** @brief Throttle rejection diagnostics independently for each Node admission limit. */
    struct CapacityLog
    {
        std::chrono::steady_clock::time_point next{};
        std::size_t suppressed = 0;
    };
    CapacityLog tcp_capacity_log_;
    CapacityLog udp_capacity_log_;
    CapacityLog path_capacity_log_;
    NodeControl control_;
};

#endif
