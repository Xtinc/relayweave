#ifndef RELAYWEAVE_FORWARDER_H
#define RELAYWEAVE_FORWARDER_H

#include "agent_common.h"
#include "agent_config.h"
#include "xfr_channel.h"
#include <map>
#include <unordered_map>
#include <unordered_set>

class AgentSession;
class RelayAgent;

/**
 * @brief Own local forwards, business sessions, UDP associations, and idle expiry on transfer_io.
 * @details Borrows RelayAgent through shutdown and owns its business TLS contexts. Owns all listeners and session
 * associations. Task completion removes the session and its indices, including on exceptional exit.
 * stop() cancels work. The owner drains transfer_io before destroying this object.
 */
class Forwarder
{
  public:
    /**
     * @brief Construct listeners and session settings without starting I/O.
     * @param agent Borrowed composition root used for cross-domain entrance selection.
     * @param executor Single-threaded transfer executor owning all forward and session state.
     * @param ssl_context Existing control identity; its certificate and key are retained by the business context.
     * @param config Immutable settings and listener descriptions borrowed until all sessions drain.
     */
    Forwarder(RelayAgent &agent, asio::any_io_executor executor, asio::ssl::context &ssl_context,
              const AgentConfig &config);
    Forwarder(const Forwarder &) = delete;
    Forwarder &operator=(const Forwarder &) = delete;
    Forwarder(Forwarder &&) = delete;
    Forwarder &operator=(Forwarder &&) = delete;

    /** @brief Read the business execution domain. @return Executor owning every session socket. */
    asio::any_io_executor executor() const
    {
        return executor_;
    }

    /**
     * @brief Bind listeners and start owned tasks once, before the transfer worker runs.
     * @throws std::exception On setup failure; call stop() and drain transfer_io even on partial startup.
     */
    void start();
    /** @brief Apply a new policy and close denied sessions on transfer_io. */
    asio::awaitable<void> apply_revocations(const njson &policy);
    /**
     * @brief Publish service availability; a changed location cancels its old UDP associations.
     * @param service Service name and transport.
     * @param node Destination Node identity, independent of entrance connections.
     */
    void set_service(ServiceKey service, std::string node);
    /**
     * @brief Clear availability and cancel affected opening/UDP sessions on transfer_io.
     * @param service Service name and transport to invalidate.
     * @param reason First cancellation cause retained by affected sessions.
     */
    void clear_service(const ServiceKey &service, std::string reason = relay_service_unavailable);
    /** @brief Clear service availability and cancel all relays on primary disconnection. */
    void control_disconnected();
    /**
     * @brief Apply membership changes and cancel stale multi-hop openings on transfer_io.
     * @param epoch Epoch of the accepted topology.
     * @param nodes Member IDs from the latest accepted topology snapshot.
     */
    void retain_nodes(const std::unordered_set<std::string> &nodes, std::uint64_t epoch);
    /**
     * @brief Match a business message or create its producer session on transfer_io.
     * @param route Primary control source and logical business Node.
     * @param command Decoded relay command.
     * @param params Message parameters validated as an object before posting to transfer_io.
     */
    void relay_message(const ServerRoute &route, CtrlCommand command, const njson &params);
    /** @brief Stop admission and cancel all listeners, idle expiry and sessions once on transfer_io. */
    void stop();

  private:
    friend class AgentSession;
    /** @brief Mark a fully attached session ready and release its UDP setup slot on transfer_io. */
    void relay_ready(AgentSession &relay) noexcept;
    /** @brief Send a Consumer reply through its original listener. The session retains the buffer and peer. */
    asio::awaitable<std::size_t> send_local_reply(std::size_t forward, asio::const_buffer payload,
                                                  const asio::ip::udp::endpoint &peer);
    /**
     * @brief Submit output through a weak control route; TLSChannel serializes its own executor.
     * @param route Entrance metadata with a weak TLS channel.
     * @param message Owned protocol message.
     * @pre Message parameters are an object and the route identifies a selected Node.
     * @return False if the channel has expired; true means queued, not acknowledged.
     */
    static bool send_control(const ServerRoute &route, CtrlMessage message);

    using DatagramForwardId = std::size_t;
    struct StreamForward
    {
        StreamForward(asio::any_io_executor executor, const AgentForwardConfig &config);
        asio::ip::tcp::acceptor acceptor;
        const AgentForwardConfig &config;
    };

    using Relays = std::map<std::uint64_t, std::shared_ptr<AgentSession>>;
    struct DatagramForward
    {
        DatagramForward(asio::any_io_executor executor, const AgentForwardConfig &config);
        asio::ip::udp::socket listener_socket;
        const AgentForwardConfig &config;
        // Map iterators stay valid across insertions. relay_finished erases this index before the session.
        std::map<asio::ip::udp::endpoint, Relays::const_iterator> clients;
    };

    /** @brief Resolve a new local consumer and bind its expected Producer on transfer_io. */
    std::shared_ptr<AgentSession> make_consumer(const ServiceKey &service, const AgentForwardConfig &config);
    asio::awaitable<void> accept_stream(StreamForward &forward);
    asio::awaitable<void> receive_local_datagrams(DatagramForwardId forward_id);
    asio::awaitable<void> expire_datagrams();
    bool can_start_relay() const noexcept { return relays_.size() < relay_capacity; }
    void start_relay(std::shared_ptr<AgentSession> relay, std::vector<std::string> path = {});
    void index_endpoint(AgentSession &relay);
    void relay_finished(AgentSession &relay);
    // A session stays in relays_ until its completion handler calls relay_finished().
    void spawn_task(asio::awaitable<void> task, std::string_view context, AgentSession *relay = nullptr);

    static constexpr std::size_t relay_capacity = 1000;
    static constexpr std::size_t udp_opening_capacity = 100;
    RelayAgent &agent_;
    asio::any_io_executor executor_;
    std::optional<asio::ssl::context> tls_context_;
    std::optional<asio::ssl::context> dtls_context_;
    const AgentConfig &config_;
    Revocations revocations_;
    asio::steady_timer udp_idle_timer_;
    std::unordered_map<std::string_view, const AgentServiceConfig *> services_;
    std::vector<StreamForward> stream_forwards_;
    std::vector<DatagramForward> datagram_forwards_;
    std::unordered_map<ServiceKey, std::string> service_nodes_;
    std::unordered_set<ServiceKey> unavailable_reported_;
    Relays relays_;
    // Keys borrow immutable selected Node names until relay_finished removes the corresponding entry.
    std::multimap<std::pair<std::string_view, std::uint64_t>, AgentSession *> endpoints_;
    std::size_t udp_opening_ = 0;
    std::uint64_t next_request_id_ = 1;
    bool running_ = false;
};

#endif
