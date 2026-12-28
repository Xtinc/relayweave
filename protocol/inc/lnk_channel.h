#ifndef RELAYWEAVE_LNK_CHANNEL_H
#define RELAYWEAVE_LNK_CHANNEL_H
#include "node_journal.h"
#include "fair_queue.h"
#include "tls_channel.h"
#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cstring>
#include <deque>
#include <map>
#include <memory>
#include <memory_resource>
#include <set>
#include <utility>

class FlowProtocol;
struct FlowState;

/**
 * @brief Own uninitialised, movable bytes and retain their allocator across executors.
 * @details Own the complete allocation until it is moved or destroyed.
 */
class PooledBuffer
{
  private:
    struct Deleter
    {
        std::size_t size = 0;
        std::shared_ptr<std::pmr::memory_resource> resource;

        void operator()(std::uint8_t *storage) const noexcept
        {
            resource->deallocate(storage, size);
        }
    };

  public:
    PooledBuffer() noexcept = default;

    PooledBuffer(std::shared_ptr<std::pmr::memory_resource> resource, std::size_t size)
        : storage_(size ? static_cast<std::uint8_t *>(resource->allocate(size)) : nullptr, Deleter{size, resource})
    {
    }

    PooledBuffer(std::shared_ptr<std::pmr::memory_resource> resource, std::span<const std::uint8_t> bytes)
        : PooledBuffer(std::move(resource), bytes.size())
    {
        if (!bytes.empty())
        {
            std::memcpy(data(), bytes.data(), bytes.size());
        }
    }

    PooledBuffer(PooledBuffer &&other) noexcept = default;
    PooledBuffer &operator=(PooledBuffer &&other) noexcept = default;

    std::uint8_t *data() noexcept
    {
        return storage_.get();
    }

    const std::uint8_t *data() const noexcept
    {
        return storage_.get();
    }

    std::size_t size() const noexcept
    {
        return storage_ ? storage_.get_deleter().size : 0;
    }

    std::span<std::uint8_t> bytes() noexcept
    {
        return {data(), size()};
    }

    std::span<const std::uint8_t> bytes() const noexcept
    {
        return {data(), size()};
    }

  private:
    std::unique_ptr<std::uint8_t, Deleter> storage_{nullptr, Deleter{}};
};

struct FlowWriteTag
{
    const FlowState *flow;
    bool reverse;
    bool operator==(const FlowWriteTag &) const = default;
};

struct FlowWriteHash
{
    std::size_t operator()(const FlowWriteTag &tag) const noexcept
    {
        return std::hash<const FlowState *>{}(tag.flow) ^ std::size_t(tag.reverse);
    }
};

struct LnkFrame
{
    // Logical charge for frame management; not a measurement of allocator or socket memory.
    static constexpr std::size_t buffer_overhead = 128;
    LnkFrameHeader header;
    PooledBuffer payload;
    // Shared Link writes can outlive map removal. Keep the exact Flow identity for completion.
    // Flow-owned queues leave this empty to avoid a self-reference.
    std::shared_ptr<FlowState> owner;
    // Logical charge for local budgets and wire credit, independent of allocator block sizes.
    static std::size_t charge_for_payload(std::size_t size) noexcept
    {
        return buffer_overhead + (size ? std::bit_ceil(std::max(size, std::size_t{256})) : 0);
    }
    std::size_t charge() const noexcept
    {
        return charge_for_payload(payload.size());
    }
};
static_assert(sizeof(LnkFrame) <= LnkFrame::buffer_overhead, "review frame management charge after changing LnkFrame layout");

struct LinkSpec
{
    std::uint64_t id = 0;
    std::uint64_t epoch = 0;
    RelayProtocol transport = RelayProtocol::Tcp;
    std::string peer;
    std::string peer_address;
    std::string token;
    std::uint16_t tcp_port = 0;
    std::uint16_t udp_port = 0;
    bool initiator = false;
};
// Shared only by neighbour transport and Flow routing; not a component interface.
struct NodeLink
{
    using Clock = std::chrono::steady_clock;
    enum class Phase
    {
        Preparing,
        Resolving,
        Prepared,
        WaitingForPeer,
        Connecting,
        Attaching,
        Ready,
        Closed
    };

    NodeLink(asio::any_io_executor executor, LinkSpec spec);

    const LinkSpec spec;

    std::optional<asio::ip::tcp::socket> socket;
    asio::ip::tcp::resolver resolver;
    asio::experimental::channel<void(asio::error_code)> writable;
    FairQueue<FlowWriteTag, LnkFrame, FlowWriteHash> writes;
    std::deque<LnkFrame> controls;
    // Coalesced outgoing control frames, not a second set of Flow credit counters.
    std::map<std::pair<std::uint64_t, bool>, LnkFrameHeader> credits;
    asio::ip::udp::endpoint endpoint;

    Clock::time_point deadline;
    Phase phase = Phase::Preparing;
    // UDP Attach and its acknowledgement can arrive in either order.
    bool attached = false;
    bool acknowledged = false;

    Clock::time_point last_response = Clock::now();
    Clock::time_point last_ping = Clock::now();
    std::uint64_t ping = 0;
    std::uint64_t last_ack_ping = 0;
};

// Physical neighbour transport. All operations require the protocol's data executor,
// except start/rollback during startup. Its owner drains all transport tasks before destruction.
class LnkChannel
{
  public:
    LnkChannel(FlowProtocol &protocol, asio::any_io_executor executor, std::string node_id, std::string tcp_address,
               std::uint16_t tcp_port, std::string udp_address, std::uint16_t udp_port,
               NodeJournal &journal);
    void start();
    void rollback() noexcept;
    void prepare(LinkSpec spec);
    void connect(std::uint64_t id);
    void close(std::uint64_t id);

  private:
    friend class FlowProtocol;
    using tcp = asio::ip::tcp;
    using udp = asio::ip::udp;
    using Clock = std::chrono::steady_clock;
    // The channel owns these values directly, so its message layout belongs here.
    struct DatagramWrite
    {
        LnkFrame frame;
        std::uint64_t link_id;
    };
    bool enqueue(NodeLink &link, LnkFrame frame);
    void discard(std::uint64_t link_id, const std::shared_ptr<FlowState> &flow);
    Clock::time_point poll(Clock::time_point now);
    void close_all();
    void release_link(NodeLink &link);
    /** @brief Queue a Link acknowledgement or failure from the data executor to the control executor. */
    void notify(const NodeLink &link, CtrlCommand command, std::string reason = {}, std::string_view stage = {});
    void fail(NodeLink &link, std::string reason, std::string_view stage = {});
    void mark_ready(NodeLink &link);
    bool matches(const NodeLink &link, const CtrlMessage &message) const;
    CtrlMessage attach_message(const NodeLink &link, CtrlCommand command) const;

    void process(NodeLink &link, const LnkFrameHeader &header, PooledBuffer payload);
    asio::awaitable<void> accept_loop();
    void record_failure(asio::ip::address_v4 source, std::string_view reason);
    asio::awaitable<void> accept(std::unique_ptr<tcp::socket> socket, asio::ip::address_v4 source);
    asio::awaitable<void> prepare_udp(std::shared_ptr<NodeLink> link);
    asio::awaitable<void> establish(std::shared_ptr<NodeLink> link);
    // The establishment/accept task owns the Link and joins both borrowed I/O loops here.
    asio::awaitable<void> tcp_run(NodeLink &link);
    asio::awaitable<void> tcp_read(NodeLink &link);
    asio::awaitable<void> tcp_write(NodeLink &link);
    asio::awaitable<void> udp_read();
    asio::awaitable<void> udp_write();

    FlowProtocol &protocol_;
    asio::any_io_executor executor_;
    std::string node_id_;
    tcp::acceptor acceptor_;
    PeerBlacklist blacklist_{"nodelink-tcp", PeerBlacklist::Renewal::ExtendOnReject};
    NodeJournal &journal_;
    udp::socket udp_socket_;
    std::string tcp_address_;
    std::string udp_address_;
    std::uint16_t tcp_port_;
    std::uint16_t udp_port_;

    std::map<std::uint64_t, std::shared_ptr<NodeLink>> connections_;
    // Bootstrap coroutines own the sockets; this index only lets stop() close them.
    std::set<tcp::socket *> accepting_;
    asio::experimental::channel<void(asio::error_code, DatagramWrite)> udp_writes_;
    std::size_t udp_pending_data_ = 0;
};
#endif
