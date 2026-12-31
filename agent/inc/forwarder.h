#ifndef RELAYWEAVE_FORWARDER_H
#define RELAYWEAVE_FORWARDER_H

#include "agent_session.h"
#include <map>
#include <unordered_map>
#include <unordered_set>

class RelayAgent;

/**
 * @brief Own the service and session indexes of one transport worker.
 * @details RelayAgent outlives the worker and all registered sessions. Each worker
 * accesses only its own indexes. The endpoint key borrows the Node name from
 * the indexed session until relay_finished() removes it.
 */
class Forwarder
{
  public:
    Forwarder(const Forwarder &) = delete;
    Forwarder &operator=(const Forwarder &) = delete;
    virtual ~Forwarder() = default;
    RelayAgent &agent;
    const AgentConfig &config;
    /**
     * @brief Select this transport's execution domain for cross-thread delivery.
     * @return Executor valid until worker shutdown.
     */
    asio::any_io_executor executor() const { return executor_; }
    /**
     * @brief Identify the installed primary on this worker.
     * @return Local connection generation or zero when disconnected.
     */
    std::uint64_t generation() const noexcept { return generation_; }

    /** @brief Bind listeners and queue loops before starting the worker. */
    virtual void start() = 0;
    /** @brief Stop admission and cancel all sessions on the owning executor. */
    void stop();
    /**
     * @brief Publish a service location and retire obsolete UDP associations.
     * @param service Consumer service and exact protocol.
     * @param node Destination Node ID.
     */
    void set_service(ServiceKey service, std::string node);
    /**
     * @brief Invalidate a cached destination and dependent openings.
     * @param service Consumer service and exact protocol.
     * @param reason Cancellation cause for affected sessions.
     */
    void clear_service(const ServiceKey &service, std::string reason = relay_service_unavailable);
    /**
     * @brief Retire the current primary and its relays, ignoring stale disconnects.
     * @param generation Connection that was closed.
     */
    void control_disconnected(std::uint64_t generation);
    /**
     * @brief Revalidate local sessions against a topology snapshot.
     * @param nodes IDs of live Nodes, borrowed for this invocation.
     * @param epoch Topology version used to check pending paths.
     */
    void retain_nodes(const std::unordered_set<std::string> &nodes, std::uint64_t epoch);
    /**
     * @brief Match one notification to local roles, leaving unmatched opens to expire.
     * @param route Primary generation, weak channel and logical Node.
     * @param command Node relay command.
     * @param protocol Exact service protocol validated by AgentControl.
     * @param params Borrowed command parameters.
     */
    void relay_message(const ServerRoute &route, CtrlCommand command, RelayProtocol protocol, const njson &params);
    /**
     * @brief Install the control snapshot and cancel newly denied peers.
     * @param generation Primary connection publishing the snapshot.
     * @param policy Immutable validated policy retained by this worker.
     * @return Installed version after checking all current sessions.
     */
    asio::awaitable<std::uint64_t> apply_revocations(std::uint64_t generation,
                                                    std::shared_ptr<const Revocations> policy);

    /**
     * @brief Count a newly constructed session on this worker.
     * @pre Admission checked capacity on this worker with no intervening suspension.
     */
    void acquire_session() noexcept;
    /** @brief Return one slot on destruction after all outstanding I/O releases the session. */
    void release_session() noexcept;
    /**
     * @brief Check this worker's current revocation snapshot.
     * @param identity Borrowed business peer identity.
     * @return True if the peer is revoked or expired.
     */
    bool denied(const PeerIdentity &identity) const { return revocations_->denied(identity); }
    /**
     * @brief Send through the session's primary route from this worker.
     * @param route Borrowed logical Node and primary generation.
     * @param message Owned control message with a parameters object.
     * @return False if the generation changed or the channel expired.
     */
    bool send_control(const ServerRoute &route, CtrlMessage message) const;

  protected:
    static constexpr std::size_t stream_capacity = 750;
    static constexpr std::size_t datagram_capacity = 250;
    Forwarder(RelayAgent &agent, asio::any_io_executor executor, const AgentConfig &config,
              std::size_t capacity, std::shared_ptr<const Revocations> policy);
    template <typename Listener>
    void configure(asio::ssl::context &identity, bool datagram, std::optional<asio::ssl::context> &context,
                   std::vector<Listener> &listeners)
    {
        const auto prepare = [&](RelayProtocol protocol) {
            if (is_encrypted(protocol) && !context)
            {
                context.emplace(make_business_context(identity, config.business_ca_file, protocol));
            }
        };
        for (const auto &service : config.services)
        {
            if (is_datagram(service.protocol) != datagram)
            {
                continue;
            }
            prepare(service.protocol);
            services_.emplace(service.name, &service);
        }
        for (const auto &forward : config.forwards)
        {
            if (is_datagram(forward.protocol) == datagram)
            {
                prepare(forward.protocol);
                listeners.emplace_back(executor_, forward);
            }
        }
    }
    virtual void close_listeners() = 0;
    virtual std::shared_ptr<AgentSession> make_producer(AgentSession::Start start) = 0;
    std::optional<AgentSession::Start> prepare_consumer(const ServiceKey &service, std::string_view expected_peer);
    void start_relay(std::shared_ptr<AgentSession> relay, std::vector<std::string> path = {});
    void spawn_task(asio::awaitable<void> task, std::string_view context, AgentSession *relay = nullptr);

    asio::any_io_executor executor_;
    bool running_ = false;

  private:
    bool at_capacity() const noexcept { return live_sessions_ >= capacity_; }
    void relay_finished(AgentSession &relay);
    const std::size_t capacity_;
    // Pending UDP sends retain their slots even after registry removal.
    std::size_t live_sessions_ = 0;
    std::uint64_t generation_ = 0;
    std::shared_ptr<const Revocations> revocations_;
    std::unordered_map<std::string_view, const AgentServiceConfig *> services_;
    std::unordered_map<ServiceKey, std::string> service_nodes_;
    std::unordered_set<ServiceKey> unavailable_reported_;
    std::map<std::uint64_t, std::shared_ptr<AgentSession>> relays_;
    std::multimap<AgentSession::EndpointKey, AgentSession *> endpoints_;
};

#endif
