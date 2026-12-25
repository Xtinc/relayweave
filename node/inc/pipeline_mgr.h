#ifndef RELAYWEAVE_STREAM_PIPELINE_H
#define RELAYWEAVE_STREAM_PIPELINE_H

#include "node_common.h"
#include "node_journal.h"
#include "tls_channel.h"
#include "xfr_channel.h"
#include <map>
#include <stdexcept>

/**
 * @brief Own one Agent stream listener and its local pairs and remote Flow bridges.
 * @details Pair operations require transfer_tcp_io. RelayNode calls start() during serialized startup;
 * SessionTransfer drains copy tasks before close. The TCP worker drains pending greetings
 * before the owner destroys this pipeline.
 * Closing removes lookup entries before waking tasks that still retain a pair.
 */
class StreamPipeline : public RelayTransport
{
    using tcp = asio::ip::tcp;
    using ConnectionId = RelayAttach::ConnectionId;

    struct LocalPair;
    struct RemotePair;

  public:
    /**
     * @brief Configure listener, setup admission, relay capacity, deadline, and traffic limits.
     * @param executor Single-threaded transfer_tcp_io executor owning listener, pair state, and stream I/O.
     * @param journal Borrowed Node journal for posting blacklist notices to control_io.
     * @param id_allocator Borrowed Node-wide allocator for TCP, TLS, and UDP relay resources.
     * @param config Node-owned stream settings borrowed until all data tasks drain.
     */
    StreamPipeline(asio::any_io_executor executor, NodeJournal &journal, RelayIdAllocator &id_allocator,
                   const StreamNodeConfig &config);

    asio::any_io_executor executor() const override
    {
        return executor_;
    }
    /** @brief Open the listener and launch its receive or accept task exactly once during bootstrap. */
    void start();
    /**
     * @brief Reserve a relay ID and return attachment credentials for one multi-node Agent role.
     * @param role Local Agent role: RelayAttach::Producer or RelayAttach::Consumer.
     * @return Agent attachment information with uuid, ticket, data_port, and a zero session_id.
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
    /** @brief Consume one validated authorization per Agent role inside the preparing task. */
    asio::awaitable<void> attach_streams(Authorizations &authorizations, int count);
    /** @brief Await greeting completion and claim the socket; authorizations are already deduplicated. */
    asio::awaitable<void> bind(RelayAttach request);
    asio::awaitable<void> accept_loop();
    void record_failure(asio::ip::address_v4 source);
    struct PendingConnection;
    asio::awaitable<void> run_transfer_session(ConnectionId id, std::shared_ptr<PendingConnection> pending,
                                               asio::ip::address_v4 source);
    // run_pair retains the endpoint and drains both directions before releasing it.
    asio::awaitable<void> read_remote_pair(RemotePair &endpoint, StreamActivity &activity);
    asio::awaitable<void> write_remote_pair(RemotePair &endpoint, StreamActivity &activity);

    asio::any_io_executor executor_;
    NodeJournal &journal_;
    RelayIdAllocator &id_allocator_;
    const StreamNodeConfig &config_;
    tcp::acceptor acceptor_;
    PeerBlacklist blacklist_{"agent-data"};
    std::unordered_map<std::uint64_t, std::shared_ptr<LocalPair>> local_pairs_;
    std::unordered_map<std::uint64_t, std::shared_ptr<RemotePair>> remote_pairs_;
    /** @brief Unclaimed sockets on the data executor; its size controls setup admission. */
    std::map<ConnectionId, std::shared_ptr<PendingConnection>> unbound_;
    bool stopped_ = false;
};

#endif
