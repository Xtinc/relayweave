#ifndef RELAYWEAVE_DATAGRAM_SESSION_H
#define RELAYWEAVE_DATAGRAM_SESSION_H

#include "agent_session.h"
#include "dtls_channel.h"

class DatagramForwarder;

/** @brief Own UDP/DTLS sockets and business state on udp_io, borrowed by the relay coroutine. */
class DatagramSession final : public AgentSession
{
  public:
    /**
     * @brief Bind a new UDP/DTLS endpoint to its transport worker.
     * @param owner Forwarder retained by RelayAgent until all operations drain.
     * @param start Owned service, request ID and absolute establishment deadline.
     */
    DatagramSession(DatagramForwarder &owner, Start start);

    /**
     * @brief Create a Consumer on udp_io with its first local datagram.
     * @param owner Datagram worker that outlives the session.
     * @param start Request, deadline and borrowed peer ID from the worker.
     * @param forward_id Stable index of the receiving listener.
     * @param source Client endpoint copied into the association.
     * @param payload First datagram copied before the listener resumes.
     */
    DatagramSession(DatagramForwarder &owner, Start start, std::size_t forward_id,
                    const asio::ip::udp::endpoint &source, std::span<const std::uint8_t> payload);

    /**
     * @brief Check whether a local client can send another datagram.
     * @pre Called on udp_io for an indexed Consumer.
     * @return True after the first send completes and until cancellation.
     */
    bool active_datagram() const;
    /**
     * @brief Forward a local datagram through the negotiated channel.
     * @param payload Bytes borrowed through send completion.
     * @return True on a successful send.
     */
    asio::awaitable<bool> send_datagram(std::span<const std::uint8_t> payload);
    /** @brief Refresh the idle timer after successful traffic on udp_io. */
    void record_activity() noexcept { sockets.last_activity = std::chrono::steady_clock::now(); }
    /**
     * @brief Cancel an idle client after its first send.
     * @param cutoff Last activity at or before this time expires the association.
     */
    void expire_datagram(std::chrono::steady_clock::time_point cutoff);

  private:
    void configure(const njson &params, bool multi) override;
    void activate(const njson &params) override;
    void on_start() override;
    void on_ready() noexcept override;
    void on_finish() noexcept override;
    void close_transport() override;
    asio::awaitable<void> attach_transport(RelayAttach attachment, asio::any_io_executor probes) override;
    asio::awaitable<void> establish() override;
    asio::awaitable<void> transfer_data(std::string &stage) override;
    asio::awaitable<void> connect_udp_target();

    std::optional<std::size_t> forward;
    struct DatagramData
    {
        explicit DatagramData(asio::any_io_executor executor) : resolver(executor), transfer(executor)
        {
        }
        asio::ip::udp::resolver resolver;
        asio::ip::udp::socket transfer;
        std::optional<asio::ip::udp::socket> target;
        UdpChannel channel;
        std::unique_ptr<DtlsChannel> dtls;
        asio::ip::udp::endpoint local_peer;
        std::optional<BytesBuf> first_packet;
        std::chrono::steady_clock::time_point last_activity;
    } sockets;
    asio::awaitable<void> relay_client(auto &channel);
};

#endif
