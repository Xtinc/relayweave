#ifndef RELAYWEAVE_STREAM_FORWARDER_H
#define RELAYWEAVE_STREAM_FORWARDER_H

#include "forwarder.h"

/** @brief Own TCP/TLS listeners and the shared business context on tcp_io until shutdown. */
class StreamForwarder final : public Forwarder
{
  public:
    /**
     * @brief Prepare TCP/TLS services and listeners before startup.
     * @param agent Owner retained through shutdown.
     * @param executor Single-threaded tcp_io executor.
     * @param identity TLS credentials used to initialize the business context.
     * @param config Immutable configuration borrowed from the Agent.
     */
    StreamForwarder(RelayAgent &agent, asio::any_io_executor executor, asio::ssl::context &identity,
                    const AgentConfig &config);
    /** @copydoc Forwarder::start */
    void start() override;

  private:
    friend class StreamSession;
    /** @brief Associate a listener with its immutable configuration through shutdown. */
    struct StreamForward
    {
        StreamForward(asio::any_io_executor executor, const AgentForwardConfig &config);
        asio::ip::tcp::acceptor acceptor;
        const AgentForwardConfig &config;
    };
    void close_listeners() override;
    std::shared_ptr<AgentSession> make_producer(AgentSession::Start start) override;
    asio::awaitable<void> accept_stream(StreamForward &forward);
    std::optional<asio::ssl::context> tls_context_;
    std::vector<StreamForward> stream_forwards_;
};

#endif
