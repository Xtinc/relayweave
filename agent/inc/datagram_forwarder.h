#ifndef RELAYWEAVE_DATAGRAM_FORWARDER_H
#define RELAYWEAVE_DATAGRAM_FORWARDER_H

#include "forwarder.h"

class DatagramSession;

/** @brief Own UDP/DTLS listeners and the shared business context on udp_io until shutdown. */
class DatagramForwarder final : public Forwarder
{
  public:
    /**
     * @brief Prepare UDP/DTLS services and listeners before startup.
     * @param agent Owner retained through shutdown.
     * @param executor Single-threaded udp_io executor.
     * @param identity TLS credentials used to initialize the business context.
     * @param config Immutable configuration borrowed from the Agent.
     */
    DatagramForwarder(RelayAgent &agent, asio::any_io_executor executor, asio::ssl::context &identity,
                      const AgentConfig &config);
    /** @copydoc Forwarder::start */
    void start() override;

  private:
    friend class DatagramSession;
    using DatagramForwardId = std::size_t;
    /** @brief Associate a listener with its immutable configuration through shutdown. */
    struct DatagramForward
    {
        DatagramForward(asio::any_io_executor executor, const AgentForwardConfig &config);
        asio::ip::udp::socket listener_socket;
        const AgentForwardConfig &config;
        /** @brief Borrow sessions from the registry until on_finish removes each entry. */
        std::map<asio::ip::udp::endpoint, DatagramSession *> clients;
    };
    void close_listeners() override;
    std::shared_ptr<AgentSession> make_producer(AgentSession::Start start) override;
    asio::awaitable<void> receive_local_datagrams(DatagramForwardId forward_id);
    asio::awaitable<void> expire_datagrams();
    asio::awaitable<std::size_t> send_local_reply(std::size_t forward, asio::const_buffer payload,
                                                  const asio::ip::udp::endpoint &peer);
    static constexpr std::size_t udp_opening_capacity = 100;
    std::optional<asio::ssl::context> dtls_context_;
    asio::steady_timer udp_idle_timer_;
    std::vector<DatagramForward> datagram_forwards_;
    std::size_t udp_opening_ = 0;
};

#endif
