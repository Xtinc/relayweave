#ifndef RELAYWEAVE_AGENT_SESSION_H
#define RELAYWEAVE_AGENT_SESSION_H

#include "agent_common.h"
#include "agent_config.h"
#include "xfr_channel.h"
#include <memory>
#include <optional>
#include <tuple>
#include <unordered_set>

class Forwarder;

/**
 * @brief Run one relay on its owning Forwarder's single-threaded executor.
 * @details The Agent and worker outlive the session. The registry owns the task
 * through completion. An independent datagram send may retain the session and
 * its slot until the last write drains.
 */
class AgentSession : public std::enable_shared_from_this<AgentSession>
{
  public:
    /**
     * @brief Carry the request identity and absolute setup deadline into a session.
     * @details expected_peer borrows the Producer ID from the immutable forward configuration.
     */
    struct Start
    {
        std::uint64_t request;
        ServiceKey service;
        std::string destination;
        std::chrono::steady_clock::time_point deadline;
        std::string_view expected_peer{};
    };
    using EndpointKey = std::tuple<std::uint64_t, std::string_view, std::uint64_t>;
    const std::uint64_t request;

    virtual ~AgentSession();
    /**
     * @brief Identify the local relay role.
     * @return True after accepting a Producer offer.
     */
    bool producer() const noexcept { return target != nullptr; }
    /**
     * @brief Read the endpoint index key on the owning worker.
     * @return No key before installation. The Node name borrows session storage until removal.
     */
    std::optional<EndpointKey> endpoint_key() const noexcept;
    /**
     * @brief Initialize a Producer before publishing it to the registry.
     * @param service_config Matching service borrowed from the immutable Agent configuration.
     * @param route Owned business route on the current primary.
     * @param params Borrowed relay.offer parameters.
     * @param uuid Validated nonzero endpoint identity.
     * @throws std::exception If the endpoint cannot be installed.
     */
    void accept_offer(const AgentServiceConfig &service_config, ServerRoute route, const njson &params,
                      std::uint64_t uuid);
    /**
     * @brief Check the source of a reply found by request ID.
     * @param route Borrowed source route.
     * @return True for a Consumer on the same primary generation and logical Node.
     */
    bool matches_request(const ServerRoute &route) const noexcept
    {
        return !producer() && server.generation == route.generation && server.node == route.node;
    }
    /**
     * @brief Apply a notification matched by request or endpoint on this worker.
     * @param command Relay notification type.
     * @param protocol Exact protocol from the control message.
     * @param params Borrowed notification payload.
     * @return A key borrowing the session's Node name only on first Consumer endpoint installation.
     * @throws std::exception If the matched payload is malformed.
     */
    std::optional<EndpointKey> deliver(CtrlCommand command, RelayProtocol protocol, const njson &params);
    /** @brief Cancel an authenticated peer denied by the latest worker snapshot. */
    void recheck_peer();
    /**
     * @brief Cancel a Consumer that still depends on a removed service.
     * @param key Borrowed service identity and exact protocol.
     * @param cause Cancellation reason copied only for affected sessions.
     */
    void service_removed(const ServiceKey &key, const std::string &cause);
    /**
     * @brief Cancel sessions bound to a retired primary.
     * @param retired Generation of the disconnected primary.
     */
    void control_disconnected(std::uint64_t retired);
    /**
     * @brief Revalidate this session against a topology update.
     * @param nodes Borrowed set of live Node IDs.
     * @param current_epoch Current topology epoch for pending multi-hop routes.
     */
    void retain_nodes(const std::unordered_set<std::string> &nodes, std::uint64_t current_epoch);
    /** @brief Register transport state once after registry insertion, before starting run(). */
    virtual void on_start() {}
    /** @brief Undo registration on startup failure or completion before removing the session. */
    virtual void on_finish() noexcept {}
    /**
     * @brief Own the session lifecycle on the owning transport worker, using a one-shot preferred path for consumers.
     * @param configured_path Validated configured Node sequence; empty selects automatically.
     * @return Completes after transfer tasks and sockets drain. Forwarder removes the session on completion.
     * @pre The caller retains the session until the task completes.
     */
    asio::awaitable<void> run(std::vector<std::string> configured_path);
    /**
     * @brief Cancel outstanding I/O and wake the session.
     * @param cause First terminal reason, or empty for a generic cancellation.
     * @return True only for the call that initiated cancellation.
     */
    bool cancel(std::string cause);
    /**
     * @brief Cancel outstanding I/O and log only the first failure.
     * @param cause Owned diagnostic or an empty string for the default reason.
     */
    void fail(std::string cause);

  protected:
    AgentSession(Forwarder &owner, Start start);
    bool send_control(CtrlMessage message);
    bool cancelled() const noexcept { return !reason.empty(); }

    virtual void configure(const njson &, bool) {}
    virtual void activate(const njson &) {}
    virtual void on_ready() noexcept {}
    virtual void close_transport() = 0;
    virtual asio::awaitable<void> attach_transport(RelayAttach attachment, asio::any_io_executor probes) = 0;
    virtual asio::awaitable<void> establish() = 0;
    virtual asio::awaitable<void> transfer_data(std::string &stage) = 0;

    struct RelayEndpoint
    {
        std::uint64_t uuid = 0;
        std::uint64_t ticket = 0;
        std::string address;
        std::uint16_t port = 0;
    };

    void authorize(PeerIdentity identity);
    void throw_if_cancelled() const;
    std::chrono::steady_clock::duration remaining(std::chrono::steady_clock::duration timeout) const;
    bool ready() const { return phase == Phase::Ready; }
    bool tunnel_ready() const { return phase >= Phase::TunnelReady; }

    // Downcasts rely on each concrete session constructor taking its matching Forwarder type.
    Forwarder &owner;
    const ServiceKey service;
    const std::chrono::steady_clock::time_point deadline;
    std::optional<RelayEndpoint> endpoint;
    const AgentServiceConfig *target = nullptr;
    // Streams keep the setup deadline. Datagram retries may shorten individual waits.
    asio::steady_timer changed;

  private:
    enum class Phase { Opening, TunnelReady, Ready };
    bool depends_on_service() const;
    void install_endpoint(const njson &params, std::uint64_t uuid);
    void handle_terminal(CtrlCommand command, const njson &params);
    void close_io();
    asio::awaitable<void> attach();

    // Capture the generation at admission, before the route is known.
    ServerRoute server;
    std::string reason;
    const std::string destination;
    std::uint64_t epoch = 0;
    asio::system_timer expiry;
    const std::string_view expected_peer;
    std::optional<PeerIdentity> peer;
    Phase phase = Phase::Opening;
    bool multi_hop = false;
    bool node_closed = false;
    bool io_closed = false;
};

#endif
