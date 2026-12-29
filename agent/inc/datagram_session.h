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

  private:
    friend class DatagramForwarder;
    void configure(const njson &params, bool multi) override;
    void activate(const njson &params) override;
    void on_start() override;
    void on_ready() noexcept override;
    void on_finish() noexcept override;
    void release_opening() noexcept;
    void close_transport() override;
    asio::awaitable<void> attach_transport(RelayAttach attachment, asio::any_io_executor probes) override;
    asio::awaitable<void> establish() override;
    asio::awaitable<void> transfer_data(std::string &stage) override;
    asio::awaitable<void> connect_udp_target();
    /** @brief Indexed clients retain the first packet throughout setup and its initial send. */
    bool active_datagram() const;
    void expire_datagram(std::chrono::steady_clock::time_point cutoff);

    DatagramForwarder &datagram_;
    std::optional<std::size_t> forward;
    /** @brief Keep transport resources alive until all socket operations complete. */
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

        /** @brief Submit one datagram using the association's selected transport. */
        asio::awaitable<bool> send(std::span<const std::uint8_t> payload)
        {
            if (dtls)
            {
                return dtls->send(transfer, payload);
            }
            return channel.send(transfer, payload);
        }
    } sockets;
    /** @brief Send the first client packet and forward replies on the UDP worker. */
    asio::awaitable<void> relay_client(auto &channel);
};

#endif
