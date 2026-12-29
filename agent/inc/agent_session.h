#ifndef RELAYWEAVE_AGENT_SESSION_H
#define RELAYWEAVE_AGENT_SESSION_H

#include "agent_common.h"
#include "agent_config.h"
#include "xfr_channel.h"
#include <memory>

class Forwarder;

/**
 * @brief Run one relay on its owning Forwarder's single-threaded executor.
 * @details The registry owns the task through completion. An independent datagram
 * send may retain the session and its slot until the last write drains.
 */
class AgentSession : public std::enable_shared_from_this<AgentSession>
{
  public:
    /** @brief Carry the request identity and absolute setup deadline into a session. */
    struct Start
    {
        std::uint64_t request;
        ServiceKey service;
        std::string destination;
        std::chrono::steady_clock::time_point deadline;
    };
    virtual ~AgentSession();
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

  protected:
    friend class Forwarder;
    friend class StreamForwarder;
    friend class DatagramForwarder;
    AgentSession(Forwarder &owner, Start start);

    virtual void configure(const njson &, bool) {}
    virtual void activate(const njson &) {}
    virtual void on_start() {}
    virtual void on_ready() noexcept {}
    virtual void on_finish() noexcept {}
    virtual void close_transport() = 0;
    virtual asio::awaitable<void> attach_transport(RelayAttach attachment, asio::any_io_executor probes) = 0;
    virtual asio::awaitable<void> establish() = 0;
    virtual asio::awaitable<void> transfer_data(std::string &stage) = 0;

    /** @brief Node attachment retained on the owning transport worker for all transport types. */
    struct RelayEndpoint
    {
        std::uint64_t uuid = 0;
        std::uint64_t ticket = 0;
        std::string address;
        std::uint16_t port = 0;
    };

    bool producer() const
    {
        return target != nullptr;
    }

    /** @brief Validate the attachment and prepare UDP framing before publishing the endpoint. */
    void install_endpoint(const njson &params, std::uint64_t uuid);
    /** @brief Validate matching events before committing them, including terminal replies after cancellation. */
    void handle(CtrlCommand command, const njson &params);
    void handle_terminal(CtrlCommand command, const njson &params);
    void fail(std::string cause);
    /** @brief Check the signed peer on the owning transport worker and arm expiry before service exchange. */
    void authorize(PeerIdentity identity);
    /** @brief Cancel timers and release transport resources before derived state is destroyed. */
    void close_io();
    void throw_if_cancelled() const;
    asio::awaitable<void> attach();
    /** @brief Limit one setup operation to its remaining absolute establishment budget. */
    std::chrono::steady_clock::duration remaining(std::chrono::steady_clock::duration timeout) const;
    enum class Phase { Opening, TunnelReady, Ready };
    bool ready() const { return phase == Phase::Ready; }
    bool tunnel_ready() const { return phase >= Phase::TunnelReady; }

    Forwarder &owner;
    const std::uint64_t generation;
    std::uint64_t request;
    ServiceKey service;
    std::string destination;
    std::chrono::steady_clock::time_point deadline;
    ServerRoute server;
    std::uint64_t epoch = 0;
    std::optional<RelayEndpoint> endpoint;
    const AgentServiceConfig *target = nullptr;
    asio::steady_timer changed;
    asio::system_timer expiry;
    /** @brief Borrowed from the immutable forward configuration. */
    std::string_view expected_peer;
    std::optional<PeerIdentity> peer;
    Phase phase = Phase::Opening;
    bool multi_hop = false;
    bool node_closed = false;
    bool io_closed = false;
    std::string reason;
};

#endif
