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
     * @param policy Initial non-null revocation snapshot shared with the Agent.
     */
    DatagramForwarder(RelayAgent &agent, asio::any_io_executor executor, asio::ssl::context &identity,
                      const AgentConfig &config, std::shared_ptr<const Revocations> policy);
    /** @copydoc Forwarder::start */
    void start() override;

    using DatagramForwardId = std::size_t;
    /**
     * @brief Borrow the business context on udp_io.
     * @return The context shared by DTLS sessions.
     * @pre A DTLS service or forward is configured.
     */
    asio::ssl::context &dtls_context() { return dtls_context_.value(); }
    /**
     * @brief Index a Consumer and reserve its opening slot on udp_io.
     * @param id Stable listener index.
     * @param peer Local client address.
     * @param session Consumer retained by the registry until unregistration.
     * @throws std::logic_error If the client already has a session.
     */
    void register_client(DatagramForwardId id, const asio::ip::udp::endpoint &peer, DatagramSession &session);
    /** @brief Return one registered Consumer's opening slot when it becomes ready. */
    void release_opening() noexcept;
    /**
     * @brief Remove a matching client and return any outstanding opening slot.
     * @param id Stable listener index.
     * @param peer Local client address.
     * @param session Consumer being removed.
     * @param opening True if the Consumer has yet to reach Ready.
     */
    void unregister_client(DatagramForwardId id, const asio::ip::udp::endpoint &peer, DatagramSession &session,
                           bool opening) noexcept;
    /**
     * @brief Send a reply from the original listener on udp_io.
     * @param id Stable listener index.
     * @param peer Local client address.
     * @param payload Bytes borrowed through send completion.
     * @return Deferred socket send operation.
     */
    auto send_to_client(DatagramForwardId id, const asio::ip::udp::endpoint &peer, asio::const_buffer payload)
    {
        return datagram_forwards_[id].listener_socket.async_send_to(payload, peer, asio::deferred);
    }

  private:
    struct DatagramForward
    {
        DatagramForward(asio::any_io_executor executor, const AgentForwardConfig &config);
        asio::ip::udp::socket listener_socket;
        const AgentForwardConfig &config;
        // Remove borrowed pointers before releasing the registry's session references.
        std::map<asio::ip::udp::endpoint, DatagramSession *> clients;
    };
    void close_listeners() override;
    std::shared_ptr<AgentSession> make_producer(AgentSession::Start start) override;
    asio::awaitable<void> receive_local_datagrams(DatagramForwardId forward_id);
    asio::awaitable<void> expire_datagrams();
    static constexpr std::size_t udp_opening_capacity = 100;
    std::optional<asio::ssl::context> dtls_context_;
    asio::steady_timer udp_idle_timer_;
    std::vector<DatagramForward> datagram_forwards_;
    std::size_t udp_opening_ = 0;
};

#endif
