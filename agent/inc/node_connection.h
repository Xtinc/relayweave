#ifndef RELAYWEAVE_NODE_CONNECTION_H
#define RELAYWEAVE_NODE_CONNECTION_H

#include "agent_common.h"

struct AgentConfig;
class AgentControl;

/**
 * @brief Own the Agent's sole primary control connection and its complete retry lifecycle.
 * @details RelayAgent owns this object directly. Mutable state and operations require control_io;
 * start() may also run before workers. The borrowed control, configuration and TLS context outlive
 * the control worker. Business sessions borrow the active TLSChannel through a weak pointer.
 */
class NodeConnection
{
  public:
    /**
     * @brief Configure the primary connection without starting I/O.
     * @param executor Single-threaded control executor.
     * @param ssl_context Client TLS context, borrowed through shutdown.
     * @param config Immutable Agent configuration, borrowed through shutdown.
     */
    NodeConnection(asio::any_io_executor executor, asio::ssl::context &ssl_context, const AgentConfig &config);
    NodeConnection(const NodeConnection &) = delete;
    NodeConnection &operator=(const NodeConnection &) = delete;
    NodeConnection(NodeConnection &&) = delete;
    NodeConnection &operator=(NodeConnection &&) = delete;

    /**
     * @brief Start the primary connection once, before workers or on control_io.
     * @param control Receiver of connection events and replies, borrowed until control_io drains.
     */
    void start(AgentControl &control);
    /** @brief Cancel DNS, connect, retry and the primary TLS channel on control_io. */
    void stop();
    /** @brief Inspect identified connection readiness on control_io.
     * @return True only while running with a verified server.identified identity.
     */
    bool ready() const noexcept;
    /** @brief Read the identified primary Node on control_io.
     * @return Borrowed Node ID, possibly empty before primary identification.
     */
    const std::string &node_id() const noexcept;
    std::uint64_t generation() const noexcept { return generation_; }
    /** @brief Copy the primary control route on control_io.
     * @return Identified Node and weak primary control channel.
     */
    ServerRoute route() const { return route(node_id_); }
    /** @brief Address the given business Node through the current primary. */
    ServerRoute route(std::string node) const;
    /** @brief Borrow the primary Node address selected for this Agent's label on control_io.
     * @return Selected address while ready(); valid until the next identification. */
    const std::string &address() const noexcept { return address_; }
    /** @brief Enqueue control output on control_io.
     * @param message Owned message to send.
     * @pre ready() is true on the same executor.
     */
    void send(CtrlMessage message) const;

  private:
    asio::awaitable<void> run(AgentControl &control);
    asio::any_io_executor executor_;
    asio::ssl::context &ssl_context_;
    const AgentConfig &config_;
    std::string node_id_;
    std::string address_;
    std::string id_;
    std::shared_ptr<TLSChannel> channel_;
    asio::ip::tcp::resolver resolver_;
    asio::ip::tcp::socket socket_;
    asio::steady_timer retry_;
    std::uint64_t generation_ = 0;
    bool running_ = true;
    bool connected_ = false;
};

#endif
