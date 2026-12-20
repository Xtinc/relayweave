#ifndef RELAYWEAVE_UDP_CHANNEL_H
#define RELAYWEAVE_UDP_CHANNEL_H

#include "icmp.h"
#include "message.h"
#include <algorithm>
#include <asio.hpp>
#include <map>

/** @brief Carry directional fragment payload budgets on the existing attachment and ready messages.
 * Zero in both directions selects legacy unframed datagrams. Values always use Consumer perspective. */
struct UdpLimits
{
    static constexpr std::size_t header = 8;
    static constexpr std::size_t access = 20 + 8 + DatagramHeader::length + header;
    static constexpr std::size_t transit = access + LnkFrameHeader::length;
    static constexpr std::uint16_t smallest = PathMTU::minimum - transit;
    static constexpr std::uint16_t largest = PathMTU::maximum - access;
    // Every fragment of one maximum routed datagram at the smallest budget.
    static constexpr std::size_t routed_burst = (LnkFrameHeader::maximum_payload + smallest - 1) / smallest;

    std::uint16_t forward = 0;
    std::uint16_t reverse = 0;

    /** @brief Compute the per-hop user budget. @param mtu IPv4 bytes or zero for unknown.
     * @param link True for NodeLink encapsulation. @return Bytes available after all headers. */
    static std::uint16_t budget(std::uint16_t mtu, bool link)
    {
        return (mtu ? mtu : PathMTU::fallback) - (link ? transit : access);
    }

    /** @brief Fall back to a conservative NodeLink size for a missing hop or an older Master. */
    static UdpLimits unknown_link()
    {
        const auto size = budget(0, true);
        return {size, size};
    }

    /** @brief Intersect two path sections. @param other Other endpoint's capabilities.
     * @return Smaller limits or legacy mode if either participant lacks support. */
    UdpLimits intersect(UdpLimits other) const noexcept
    {
        return {std::min(forward, other.forward), std::min(reverse, other.reverse)};
    }

    /** @brief Add negotiated fields for capable peers. @param params Outgoing object. */
    void write(njson &params) const
    {
        if (forward && reverse)
        {
            params["udp_fragment_version"] = 1u;
            params["udp_forward_bytes"] = forward;
            params["udp_reverse_bytes"] = reverse;
        }
    }

    /** @brief Decode the extension. @param params Incoming object.
     * @return Validated budgets or legacy mode for absent or unsupported versions. */
    static UdpLimits read(const njson &params)
    {
        if (!params.contains("udp_fragment_version") || config::require_unsigned(params, "udp_fragment_version") != 1)
        {
            return {};
        }
        const auto f = config::require_unsigned(params, "udp_forward_bytes");
        const auto r = config::require_unsigned(params, "udp_reverse_bytes");
        if (f < smallest || r < smallest || f > largest || r > largest)
        {
            throw std::invalid_argument("invalid UDP fragment budget");
        }
        return {static_cast<std::uint16_t>(f), static_cast<std::uint16_t>(r)};
    }
};

/** @brief Own one Agent association's fragmentation and bounded reassembly on transfer_io.
 * Both directions borrow the same connected relay socket until their operations drain. */
class UdpChannel
{
    using Clock = std::chrono::steady_clock;
    using Socket = asio::ip::udp::socket;
    using Bytes = std::span<const std::uint8_t>;

  public:
    /** @brief Bind the session header and original datagram limit from the relay endpoint. */
    void configure(DatagramHeader::Buffer header, std::size_t limit);

    /** @brief Select the outgoing budget from relay.ready and enable DF for negotiated sessions. */
    void activate(Socket &socket, const UdpLimits &limits, bool producer);

    /** @brief Send a local datagram as one or more relay packets.
     * @param socket Connected relay socket. @param payload Borrowed until completion.
     * @return True after sending all fragments, false for an oversized packet. */
    asio::awaitable<bool> send(Socket &socket, Bytes payload);

    /** @brief Receive one complete datagram, reassembling fragments internally.
     * @param socket Connected relay socket. @param output Writable buffer of at least the configured limit.
     * @return User byte count, including zero for an empty datagram. */
    asio::awaitable<std::size_t> receive(Socket &socket, std::span<std::uint8_t> output);

    /** @brief Consume one session-stripped data fragment on transfer_io.
     * @param frame Fragment header and data. @param output Reconstructed user datagram storage.
     * @param now Monotonic arrival time. @return Complete length, or empty for discarded or pending input. */
    std::optional<std::size_t> accept(Bytes frame, std::span<std::uint8_t> output, Clock::time_point now);

    /** @brief Encode one fragment header in network order.
     * @param id Nonzero datagram sequence. @param offset First user byte. @param total Original user bytes.
     * @return Eight wire bytes. */
    static std::array<std::uint8_t, UdpLimits::header> encode(std::uint32_t id, std::uint16_t offset,
                                                             std::uint16_t total);

  private:
    /** @brief Store disjoint ranges of one incomplete datagram for at most two seconds. */
    struct Partial
    {
        Partial(std::size_t length, Clock::time_point now);
        ~Partial();
        Partial(const Partial &) = delete;
        Partial &operator=(const Partial &) = delete;
        BytesBuf data;
        std::map<std::size_t, std::size_t> ranges;
        std::size_t received = 0;
        Clock::time_point expires;
    };

    void expire(Clock::time_point now);

    DatagramHeader::Buffer header_{};
    std::size_t limit_ = 0;

    // The negotiated outgoing budget is fixed for this association.
    std::uint32_t sequence_ = 0;
    std::uint16_t budget_ = 0;

    // Incoming fragments are independent of our outgoing size.
    std::map<std::uint32_t, Partial> pending_;
    Clock::time_point next_expiry_ = Clock::time_point::max();
    std::array<std::uint32_t, 64> completed_{};
};

/** @brief Relay UDP in both directions on the Producer transfer executor.
 * @param local_socket Connected target. @param transfer_socket Connected relay.
 * @param channel Negotiated association borrowed until both directions drain.
 * @return Completes after cancellation or failure of either direction. */
asio::awaitable<void> relay_udp_connected(asio::ip::udp::socket &local_socket,
                                          asio::ip::udp::socket &transfer_socket, UdpChannel &channel);
#endif
