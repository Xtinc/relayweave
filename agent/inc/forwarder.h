#ifndef RELAYWEAVE_FORWARDER_H
#define RELAYWEAVE_FORWARDER_H

#include "async_event.h"
#include "relay_agent.h"
#include "xfr_channel.h"
#include <map>
#include <unordered_map>
#include <unordered_set>

class AgentSession;

/**
 * @brief Own local forwards, business sessions, UDP associations, and idle expiry on transfer_io.
 * @details Borrows RelayAgent through shutdown and owns its business RPK context. Owns all listeners and session
 * associations. Task completion removes the session and its indices, including on exceptional exit.
 * stop() cancels all work. close() drains tasks before releasing the transfer work guard.
 */
class Forwarder
{
  public:
    /**
     * @brief Construct listeners and session settings without starting I/O.
     * @param agent Borrowed composition root used for cross-domain entrance selection.
     * @param executor Single-threaded transfer executor owning all forward and session state.
     * @param ssl_context Existing control identity; its certificate and key are retained by the business context.
     * @param config Settings and listener descriptions copied during construction.
     */
    Forwarder(RelayAgent &agent, asio::any_io_executor executor, asio::ssl::context &ssl_context,
              const AgentConfig &config);
    /** @brief Immutable connection settings borrowed by sessions for their owner's lifetime. */
    struct SessionOptions
    {
        asio::ssl::context &ssl_context;
        std::chrono::steady_clock::duration handshake_timeout;
        std::chrono::steady_clock::duration connect_timeout;
        std::chrono::steady_clock::duration disconnect_timeout;
        std::string network_label = "default";
    };
    /** @brief Read the business execution domain. @return Executor owning every session socket. */
    asio::any_io_executor executor() const
    {
        return transfer_work_.get_executor();
    }
    /** @brief Read shared session configuration. @return Immutable options, valid until owner destruction. */
    const SessionOptions &session_options() const
    {
        return session_options_;
    }
    /**
     * @brief Obtain an identified business entrance through RelayAgent's control executor.
     * @param service Discovered service name and protocol.
     * @param destination Expected destination Node identity.
     * @param deadline Original absolute steady-clock establishment deadline.
     * @param path Configured preferred Node sequence; empty selects automatically.
     * @return Selection result on transfer_io after control-side lookup/connection completes.
     */
    asio::awaitable<RelaySelection> select_relay(ServiceKey service, std::string destination,
                                                 std::chrono::steady_clock::time_point deadline,
                                                 std::vector<std::string> path = {});
    /** @brief Mark a fully attached session ready and release its UDP setup slot on transfer_io. */
    void relay_ready(AgentSession &relay) noexcept;
    /**
     * @brief Send the cached first packet, then return Node datagrams through the local UDP listener.
     * @param relay Attached, ready consumer with an owned forward and a cached first packet.
     * @return Completes on session cancellation or throws the original receive/send error.
     */
    asio::awaitable<void> relay_datagrams(AgentSession &relay);
    /**
     * @brief Submit output through a weak control route; TLSChannel serializes its own executor.
     * @param route Entrance metadata with a weak TLS channel.
     * @param message Owned protocol message.
     * @pre Message parameters are an object and the route identifies a selected Node.
     * @return False if the channel has expired; true means queued, not acknowledged.
     */
    static bool send_control(const ServerRoute &route, CtrlMessage message);
    /**
     * @brief Bind listeners and start owned tasks once, before the transfer worker runs.
     * @throws std::exception On setup failure; call stop() and await close() to drain partial startup.
     */
    void start();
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
    void clear_service(const ServiceKey &service, std::string reason = relay_reason::service_unavailable);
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
     * @param message Owned message, routed by source Node and either Consumer request ID or endpoint UUID.
     * @pre AgentControl has validated that message parameters are an object before posting to transfer_io.
     */
    void relay_message(ServerRoute route, CtrlMessage message);
    /** @brief Stop admission and cancel all listeners, idle expiry and sessions once on transfer_io. */
    void stop();
    /**
     * @brief Drain all tasks and release the transfer work guard on transfer_io.
     * @pre stop() has been submitted. Keep the owner and executors alive until close() returns.
     * @return Completes after every owned task has exited.
     */
    asio::awaitable<void> close();

  private:
    enum class State
    {
        Created,
        Running,
        Stopping,
        Stopped,
    };

    using DatagramForwardId = std::size_t;
    struct StreamForward
    {
        StreamForward(asio::any_io_executor executor, AgentForwardConfig config);
        asio::ip::tcp::acceptor acceptor;
        AgentForwardConfig config;
    };

    struct DatagramForward
    {
        DatagramForward(asio::any_io_executor executor, AgentForwardConfig config);
        asio::ip::udp::socket listener_socket;
        AgentForwardConfig config;
        std::map<asio::ip::udp::endpoint, std::uint64_t> clients;
    };

    asio::awaitable<void> accept_stream(StreamForward &forward);
    asio::awaitable<void> receive_local_datagrams(DatagramForwardId forward_id);
    asio::awaitable<void> send_datagram(AgentSession &relay, std::span<const std::uint8_t> payload);
    asio::awaitable<void> expire_datagrams();
    bool can_start_relay() const noexcept { return relays_.size() < relay_capacity; }
    void start_relay(std::shared_ptr<AgentSession> relay, std::vector<std::string> path = {});
    void index_endpoint(AgentSession &relay);
    void relay_finished(AgentSession &relay);
    void spawn_task(asio::awaitable<void> task, std::string_view context, std::shared_ptr<AgentSession> relay = {});
    void finish_if_stopped();
    std::uint64_t allocate_request_id();

    static constexpr std::size_t relay_capacity = 1000;
    static constexpr std::size_t udp_opening_capacity = 100;
    RelayAgent &agent_;
    asio::executor_work_guard<asio::any_io_executor> transfer_work_;
    asio::ssl::context business_context_{asio::ssl::context::tls};
    SessionOptions session_options_;
    std::chrono::steady_clock::duration relay_open_timeout_;
    std::chrono::steady_clock::duration udp_idle_timeout_;
    asio::steady_timer udp_idle_timer_;
    std::unordered_map<std::string, AgentServiceConfig> services_;
    std::vector<StreamForward> stream_forwards_;
    std::vector<DatagramForward> datagram_forwards_;
    std::unordered_map<ServiceKey, std::string> service_nodes_;
    std::map<std::uint64_t, std::shared_ptr<AgentSession>> relays_;
    // Keys borrow immutable selected Node names until relay_finished removes the corresponding entry.
    std::multimap<std::pair<std::string_view, std::uint64_t>, AgentSession *> endpoints_;
    std::size_t udp_opening_ = 0;
    std::uint64_t next_request_id_ = 1;
    AsyncEvent stopped_event_;
    std::size_t active_tasks_ = 0;
    State state_ = State::Created;
};

#endif
