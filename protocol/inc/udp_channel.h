#ifndef RELAYWEAVE_UDP_CHANNEL_H
#define RELAYWEAVE_UDP_CHANNEL_H

#include "icmp.h"
#include "message.h"
#include <algorithm>
#include <asio.hpp>
#include <bitset>
#include <memory>

/** @brief Carry directional fragment payload budgets on the existing attachment and ready messages.
 * Zero in both directions selects legacy unframed datagrams. Values always use Consumer perspective. */
struct UdpLimits
{
    static constexpr std::size_t header = 8;
    static constexpr std::size_t access = 20 + 8 + DatagramHeader::length + header;
    static constexpr std::size_t transit = access + LnkFrameHeader::length;
    static constexpr std::uint16_t smallest = PathMTU::minimum - transit;
    static constexpr std::uint16_t largest = PathMTU::maximum - access;
    /** @brief DTLS 1.2 record limits, including the largest negotiated AEAD overhead (AES-GCM). */
    static constexpr std::size_t dtls_plaintext = 1u << 14;
    static constexpr std::size_t dtls_segment = dtls_plaintext - header;
    static constexpr std::size_t dtls_sealed = dtls_plaintext + 13 + 8 + 16;

    /** @brief Reserve one maximum routed datagram at the minimum MTU, rounding each record separately. */
    static constexpr std::size_t udp_burst = (LnkFrameHeader::maximum_payload + smallest - 1) / smallest;
    static constexpr std::size_t dtls_records = (LnkFrameHeader::maximum_payload + dtls_segment - 1) / dtls_segment;
    static constexpr std::size_t dtls_burst = dtls_records * ((dtls_sealed + smallest - 1) / smallest);
    static constexpr std::size_t routed_burst = std::max(udp_burst, dtls_burst);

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

/** @brief Reassemble bounded datagrams on transfer_io, shared by UDP fragments and DTLS plaintext records. */
class DatagramAssembly
{
  public:
    /** @brief Encode a fragment header in network order.
     * @param id Nonzero datagram sequence.
     * @param offset Payload offset in bytes.
     * @param total Original payload length in bytes.
     * @return Header shared by both fragmentation layers. */
    static std::array<std::uint8_t, UdpLimits::header> encode(std::uint32_t id, std::uint16_t offset,
                                                             std::uint16_t total);

    /** @brief Validate and merge one fragment into the two-slot window.
     * @param frame Header and fragment bytes borrowed through delivery.
     * @param budget Full fragment size in bytes, at least UdpLimits::smallest.
     * @param limit Maximum user datagram size in bytes.
     * @return Complete borrowed datagram until next accept, or empty optional for dropped/incomplete input. */
    std::optional<asio::const_buffer> accept(std::span<const std::uint8_t> frame, std::size_t budget, std::size_t limit);

  private:
    friend class UdpChannel;
    struct Assembly
    {
        using Buffer = std::array<std::uint8_t, DatagramHeader::maximum_wire_payload + 1>;
        std::unique_ptr<Buffer> data;
        std::uint32_t id = 0;
        std::uint16_t total = 0;
        std::uint16_t received = 0;
        std::bitset<UdpLimits::routed_burst> fragments;

        Buffer &buffer()
        {
            if (!data)
                data = std::make_unique_for_overwrite<Buffer>();
            return *data;
        }
    };
    Assembly current_;
    Assembly previous_;
    std::array<std::uint32_t, 64> completed_{};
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

    /** @brief Select both directional budgets from relay.ready and enable DF for negotiated sessions. */
    void activate(Socket &socket, const UdpLimits &limits, bool producer);

    /** @brief Read the application datagram limit. @return Single-hop or routed limit in bytes. */
    std::size_t limit() const noexcept { return limit_; }

    /** @brief Send a local datagram as one or more relay packets.
     * @param socket Connected relay socket. @param payload Borrowed until completion.
     * @param until Absolute cutoff shared by all fragments, or maximum for normal traffic.
     * @return True after all fragments, false for oversize. Expiry throws timed_out. */
    asio::awaitable<bool> send(Socket &socket, Bytes payload, Clock::time_point until = Clock::time_point::max());

    /** @brief Keep one receiver alive for the entire receive loop on transfer_io. */
    class Receiver
    {
      public:
        explicit Receiver(const UdpChannel &channel) : channel_(channel) {}

        /** @brief Borrow a complete datagram, including an empty one, until the next receive. */
        asio::awaitable<asio::const_buffer> receive(Socket &socket);

        /** @brief Wait for one complete datagram or a DTLS timer, retaining partial fragments.
         * @param socket Connected relay socket.
         * @param until Absolute deadline or maximum time point to disable the timer.
         * @return Borrowed datagram, or no value on timeout. Cancellation throws. */
        asio::awaitable<std::optional<asio::const_buffer>> receive_until(Socket &socket,
                                                                         std::chrono::steady_clock::time_point until);

      private:
        const UdpChannel &channel_;
        // Receive one extra byte to distinguish oversized datagrams from a full buffer.
        std::array<std::uint8_t, DatagramHeader::length + UdpLimits::header + UdpLimits::largest + 1> packet_;
        DatagramAssembly assembly_;
    };

  private:
    DatagramHeader::Buffer header_{};
    std::size_t limit_ = 0;
    std::uint32_t sequence_ = 0;
    std::uint16_t send_budget_ = 0;
    std::uint16_t receive_budget_ = 0;
};

/** @brief Relay UDP in both directions on the Producer transfer executor.
 * @param local_socket Connected target. @param transfer_socket Connected relay.
 * @param channel Negotiated association borrowed until both directions drain.
 * @return Completes after cancellation or failure of either direction. */
asio::awaitable<void> relay_udp_connected(asio::ip::udp::socket &local_socket,
                                          asio::ip::udp::socket &transfer_socket, UdpChannel &channel);
#endif
