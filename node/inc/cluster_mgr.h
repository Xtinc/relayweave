#ifndef PROXY_CLUSTER_MGR_H
#define PROXY_CLUSTER_MGR_H

#include "node_config.h"
#include <map>
#include <memory>
#include <optional>
#include <unordered_map>

class RelayNode;

inline constexpr std::size_t cluster_message_headroom = 1024;
inline constexpr std::size_t cluster_max_message_length = WireMessage::max_message_length - cluster_message_headroom;
// Allow space for the identity and a generous routing-envelope overhead.
static_assert(cluster_message_headroom >= cluster_max_node_id_length + 64);

/**
 * @brief Own cluster control transport and route authenticated messages on control_io.
 * @details A master hosts a participant room; a slave directly owns resolution, connection,
 * retry timing and joined-channel state. All operations require control_io. The RelayNode
 * and TLS context are borrowed and must outlive all owned tasks.
 */
class ClusterMgr
{
    using tcp = asio::ip::tcp;
    using message_channel = asio::experimental::channel<void(asio::error_code, CtrlMessage)>;

  public:
    /** @brief Local submission result; success does not acknowledge remote delivery. */
    enum class SendResult
    {
        Submitted = 0,
        NotConnected = 1,
        Stopped = 2,
        InvalidMessage = 3,
        QueueFull = 4,
    };

    /**
     * @brief Construct cluster control resources without starting the master or slave loop.
     * @param server Owning RelayNode receiving validated cluster messages.
     * @param executor Single-threaded control executor owning cluster sockets and member routing.
     * @param context TLS context borrowed for the lifetime of the connection resources.
     * @param config Node-owned cluster, control admission and TLS settings borrowed through shutdown.
     */
    ClusterMgr(RelayNode &server, asio::any_io_executor executor, asio::ssl::context &context, const NodeConfig &config);
    ClusterMgr(const ClusterMgr &) = delete;
    ClusterMgr &operator=(const ClusterMgr &) = delete;
    ClusterMgr(ClusterMgr &&) = delete;
    ClusterMgr &operator=(ClusterMgr &&) = delete;

    /** @brief Start once during bootstrap or on control_io; the owner must retain this manager until drainage. */
    void start();
    bool policy_ready() const noexcept { return room_ || joined_; }
    void publish_revocations(const SharedControlFrame &frame);
    /**
     * @brief Stop admission and cancel cluster I/O on control_io without waiting for loop completion.
     * @details Keep this manager and its dependencies alive until control_io drains.
     * @return False after a fatal control failure or synchronous shutdown error.
     */
    bool stop();
    /**
     * @brief Submit a unicast directly on control_io; delivery is not acknowledged by this call.
     * @param target Destination Node identity, or the reserved broadcast target where supported.
     * @param message Control message to dispatch; ownership of its parameters may be transferred.
     * @return Submission status. A full master outbox fails the cluster control module and its Node.
     */
    SendResult send(std::string target, CtrlMessage message);
    /**
     * @brief Queue a broadcast to joined participants on control_io.
     * @details Broadcasts omit their authenticated source, including the local master.
     * Publishers apply any required local work themselves; explicit self-unicast remains supported.
     * @param message Control message to dispatch; ownership of its parameters may be transferred.
     * @return Local submission result, with the same meaning as send().
     */
    SendResult broadcast(CtrlMessage message);

  private:
    class ClusterParticipant;
    class ClusterSession;
    class LocalParticipant;

    /** @brief Master-only room. Remote readers borrow it until their completion handlers call leave(). */
    class ClusterRoom
    {
      public:
        explicit ClusterRoom(ClusterMgr &manager);
        ~ClusterRoom();

        void join(std::unique_ptr<ClusterParticipant> participant);
        void ready(ClusterParticipant &member);
        bool available(std::string_view node_id) const;
        void leave(ClusterParticipant &participant);
        std::size_t size() const noexcept { return participants_.size(); }
        void deliver_remote(std::string_view source, CtrlMessage message);
        void deliver_local(CtrlMessage message);
        void publish_revocations(const SharedControlFrame &frame);
        void stop();

      private:
        void route(std::string_view source, CtrlMessage message);
        void broadcast(std::string_view source, CtrlMessage message);
        void publish_members();

        std::unordered_map<ClusterParticipant *, std::unique_ptr<ClusterParticipant>> participants_;
        // Each index key borrows the immutable node ID of a participant.
        std::map<std::string_view, ClusterParticipant *> members_;
        ClusterMgr &manager_;
        std::uint64_t epoch_;
        std::uint64_t version_ = 0;
    };

    asio::awaitable<void> accept_loop();
    /** @brief Resolve, connect, join and receive on control_io. Retire the old channel before retrying. */
    asio::awaitable<void> slave_loop();
    asio::awaitable<void> accept_sessions();
    asio::awaitable<void> deliver_messages();
    void receive(CtrlMessage message);
    /** @brief Fail a running master: reject submissions, close transport and notify its owner. */
    void fail(std::string reason);

    RelayNode &server_;
    asio::any_io_executor executor_;
    asio::ssl::context &context_;
    const NodeConfig &config_;
    tcp::acceptor acceptor_;
    PeerBlacklist blacklist_{"cluster-control"};
    tcp::resolver resolver_;
    tcp::socket connect_socket_;
    asio::steady_timer retry_timer_;
    message_channel outbound_channel_;
    std::shared_ptr<TLSChannel> master_channel_;
    std::optional<ClusterRoom> room_;
    bool running_ = false;
    bool joined_ = false;
    bool stop_ok_ = true;
};

#endif
