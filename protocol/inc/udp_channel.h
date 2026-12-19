#ifndef RELAYWEAVE_UDP_CHANNEL_H
#define RELAYWEAVE_UDP_CHANNEL_H

#include "path_mtu.h"
#include "udp_limits.h"
#include <map>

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

    /** @brief Offer access limits in relay.attach and retain only the pending ICMP result. */
    void offer(njson &params, const pmtu::Estimate &path);

    /** @brief Select the outgoing budget from relay.ready and enable DF for negotiated sessions. */
    void activate(Socket &socket, const UdpLimits &limits, bool producer);

    /** @brief Send a local datagram as one or more relay packets.
     * @param socket Connected relay socket. @param payload Borrowed until completion.
     * @return True after sending all fragments, false for an oversized packet. */
    asio::awaitable<bool> send(Socket &socket, Bytes payload);

    /** @brief Receive one complete datagram, consuming path probes and partial packets internally.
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
    void reduce_budget();
    void update_access();
    asio::awaitable<void> probe(Socket &socket, Clock::time_point now);
    asio::awaitable<void> handle_probe(Socket &socket, Bytes frame);

    DatagramHeader::Buffer header_{};
    std::size_t limit_ = 0;

    // Outgoing fragments and the one probe currently awaiting acknowledgement.
    std::uint32_t sequence_ = 0;
    std::uint16_t budget_ = 0;
    std::uint16_t testing_ = 0;
    std::uint16_t upper_ = 0;
    std::uint32_t token_ = 0;
    unsigned misses_ = 0;
    Clock::time_point next_probe_{};
    std::shared_ptr<const std::atomic_uint16_t> pending_mtu_;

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
