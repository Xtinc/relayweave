#ifndef RELAYWEAVE_DTLS_CHANNEL_H
#define RELAYWEAVE_DTLS_CHANNEL_H

#include "udp_channel.h"
#include "peer_identity.h"
#include <functional>
#include <vector>
#include <asio/ssl/context.hpp>

/**
 * @brief Own one endpoint's DTLS state on transfer_io above a borrowed UDP association.
 * @details Handshake and confirmation precede the single reader and single application writer.
 * Each direction owns one wire buffer through its last asynchronous fragment. The application writer
 * reuses its plaintext scratch after SSL_write_ex consumes it. Control output belongs to the reader.
 * The session retains the carrier and socket until both directions and any outstanding sends drain.
 */
class DtlsChannel
{
    using Clock = std::chrono::steady_clock;
    using Socket = asio::ip::udp::socket;
    using Bytes = std::span<const std::uint8_t>;
    static_assert(UdpLimits::dtls_plaintext == SSL3_RT_MAX_PLAIN_LENGTH);
    static constexpr std::size_t wire_size = UdpLimits::dtls_plaintext + 2048 + DTLS1_RT_HEADER_LENGTH;
    using Packet = std::array<std::uint8_t, wire_size>;

  public:
    /**
     * @brief Prepare mutually authenticated DTLS over the negotiated relay carrier.
     * @param context Forwarder's business DTLS context.
     * @param channel Activated UDP association borrowed for the session lifetime.
     * @param producer True for the server endpoint.
     * @param service Registered service name to verify inside the encrypted channel.
     */
    DtlsChannel(asio::ssl::context &context, UdpChannel &channel, bool producer, std::string_view service);

    /**
     * @brief Authenticate the peer and exchange the service request within one setup budget.
     * @param socket Connected relay socket.
     * @param deadline Absolute deadline shared by handshake and service exchange.
     * @param handshake_until Optional earlier cutoff for the cryptographic handshake alone.
     * @param authorize Optional device policy invoked before service exchange, throwing on denial.
     * @return Producer completes after verifying the request, Consumer after receiving confirmation.
     */
    asio::awaitable<void> handshake(Socket &socket, Clock::time_point deadline,
                                    Clock::time_point handshake_until = Clock::time_point::max(),
                                    std::function<void(PeerIdentity)> authorize = {});

    /**
     * @brief Acknowledge the verified request after connecting the Producer target.
     * @param socket Connected relay socket.
     * @param deadline Original absolute deadline passed to handshake().
     * @return Completes after the first reply within the setup deadline. Later retries have no setup timer.
     */
    asio::awaitable<void> confirm(Socket &socket, Clock::time_point deadline);

    /**
     * @brief Encrypt one application datagram without retransmitting lost records.
     * @param socket Connected relay socket.
     * @param payload Datagram borrowed until completion, including zero bytes.
     * @return False if the application or carrier size limit was exceeded.
     */
    asio::awaitable<bool> send(Socket &socket, Bytes payload);

    /**
     * @brief Receive one authenticated datagram, discarding incomplete messages.
     * @param socket Connected relay socket.
     * @return Plaintext borrowed until the next receive.
     */
    asio::awaitable<asio::const_buffer> receive(Socket &socket);

  private:
    asio::awaitable<void> exchange_service(Socket &socket);

    /** @brief Drain BIO output synchronously and return the carrier send directly for a single packet. */
    asio::awaitable<bool> flush(Socket &socket, Packet &packet);
    /** @brief Retain additional BIO packets until the full flight has been sent in order. */
    asio::awaitable<bool> send_flight(Socket &socket, Bytes first, std::vector<BytesBuf> extra);
    /** @brief Bound the next carrier read by the caller's deadline and OpenSSL's event timer. */
    Clock::time_point input_deadline(Clock::time_point until) const;
    /** @brief Feed a carrier packet or handle a timer expiry. Return true for pending retransmissions. */
    bool process_input(asio::const_buffer packet, Clock::time_point until);
    enum class ReadMode { Handshake, Service, Datagram };
    /** @brief Drive DTLS on transfer_io until handshake completion, a service record or a complete datagram. */
    asio::awaitable<asio::const_buffer> read(Socket &socket, ReadMode mode, Clock::time_point until = Clock::time_point::max());
    /** @brief Encrypt and submit one bounded record before processing another. */
    asio::awaitable<bool> write_record(Socket &socket, Bytes record, Packet &packet);

    UdpChannel &channel_;
    DatagramAssembly assembly_;
    std::unique_ptr<SSL, decltype(&SSL_free)> ssl_;
    std::unique_ptr<BIO, decltype(&BIO_free)> network_{nullptr, BIO_free};
    const bool producer_;
    BytesBuf request_;
    std::uint32_t sequence_ = 0;
    std::array<std::uint8_t, UdpLimits::dtls_plaintext> plaintext_;
    Packet control_;
    Packet outgoing_;
};

#endif
