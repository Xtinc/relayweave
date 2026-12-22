#ifndef PROXY_DATAGRAM_MANAGER_HEADER
#define PROXY_DATAGRAM_MANAGER_HEADER

#include "node_common.h"
#include "xfr_channel.h"

/**
 * @brief Own the shared Agent UDP listener, source bindings, and relay resources.
 * @details Pair operations require transfer_udp_io; RelayNode calls start() during serialized startup.
 * Local pairs forward through the shared receive loop; remote pairs bridge a FlowDatagram.
 * Controllers drain pair tasks before close. Closing erases bindings before waking waiters;
 * invalid, oversized, rate-limited, or congested datagrams are dropped as whole packets.
 */
class DatagramMgr : public RelayTransport, public std::enable_shared_from_this<DatagramMgr>
{
    using udp = asio::ip::udp;

    enum class Side
    {
        Producer,
        Consumer,
    };

    struct LocalPair;
    struct RemotePair;
    /** @brief Map a UDP session ID to a relay resource and its Agent role. */
    struct Binding
    {
        std::uint64_t relay_uuid;
        Side side;
    };

  public:
    asio::any_io_executor executor() const override
    {
        return executor_;
    }
    /**
     * @brief Configure the listener, shared relay ID allocator, capacity, and service traffic limits.
     * @param executor Single-threaded transfer_udp_io executor owning socket, bindings, and pair state.
     * @param id_allocator Node-wide allocator shared by TCP, TLS, and UDP relay resources.
     * @param listen_endpoint Local endpoint of the shared Agent UDP socket.
     * @param capacity Combined limit for local pairs and remote endpoints managed by this listener.
     * @param config Per-direction service byte rates and burst sizes; excess datagrams are dropped.
     */
    DatagramMgr(asio::any_io_executor executor, std::shared_ptr<RelayIdAllocator> id_allocator,
                udp::endpoint listen_endpoint, std::size_t capacity, TrafficLimitConfig config);

    /** @brief Open the listener and launch its receive or accept task exactly once during bootstrap. */
    void start();
    /**
     * @brief Reserve a relay ID and return attachment credentials for one multi-node Agent role.
     * @param role Local Agent role: RelayAttach::Producer or RelayAttach::Consumer.
     * @return Agent attachment information with uuid, ticket, data_port, and a nonzero UDP session_id.
     * @throws std::invalid_argument If role is not Producer or Consumer.
     * @throws std::runtime_error If the manager is stopped or its combined relay capacity is exhausted.
     */
    AttachInfo install_remote_pair(int role) override;
    /**
     * @brief Reserve one relay ID and return separate Producer and Consumer attachment credentials.
     * @return Producer and Consumer attachment descriptors sharing one uuid and using distinct tickets.
     * @throws std::runtime_error If the manager is stopped or its combined relay capacity is exhausted.
     */
    AttachPair install_local_pair() override;

    asio::awaitable<UdpLimits> prepare_pair(std::uint64_t uuid, Authorizations &authorizations, Setup &setup) override;
    void activate_pair(std::uint64_t uuid) override;
    asio::awaitable<void> run_pair(std::uint64_t uuid) override;
    void close_pair(std::uint64_t uuid) override;

    /** @brief Reject admission and close the listener and all pairs on the owning transfer executor. */
    void stop();

  private:
    /** @brief Receive Agent datagrams and forward accepted payloads to a local Agent or a Flow. */
    asio::awaitable<void> receive_datagram();
    /** @brief Authenticate an attachment and bind its UDP source without forwarding the control datagram. */
    void handle_attach(std::span<const std::uint8_t> datagram, const udp::endpoint &source);
    std::uint64_t allocate_session_id() const;

    asio::any_io_executor executor_;
    std::shared_ptr<RelayIdAllocator> id_allocator_;
    udp::endpoint listen_endpoint_;
    udp::socket socket_;
    std::size_t capacity_;
    TrafficLimitConfig config_;
    std::unordered_map<std::uint64_t, Binding> bindings_;
    std::unordered_map<std::uint64_t, std::shared_ptr<LocalPair>> local_pairs_;
    std::unordered_map<std::uint64_t, std::shared_ptr<RemotePair>> remote_pairs_;
    bool started_ = false;
    bool stopped_ = false;
};

#endif
