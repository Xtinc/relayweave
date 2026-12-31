#ifndef RELAYWEAVE_STREAM_SESSION_H
#define RELAYWEAVE_STREAM_SESSION_H

#include "agent_session.h"

class StreamForwarder;

/** @brief Own TCP/TLS sockets and business state on tcp_io, borrowed by the relay coroutine. */
class StreamSession final : public AgentSession
{
  public:
    /**
     * @brief Bind a new TCP/TLS endpoint to its transport worker.
     * @param owner Forwarder retained by RelayAgent until all operations drain.
     * @param start Owned service, request ID and absolute establishment deadline.
     */
    StreamSession(StreamForwarder &owner, Start start);

    /**
     * @brief Create a Consumer on tcp_io with its accepted connection.
     * @param owner Stream worker that outlives the session.
     * @param start Request, deadline and borrowed peer ID from the worker.
     * @param local Accepted socket moved into the session.
     */
    StreamSession(StreamForwarder &owner, Start start, asio::ip::tcp::socket local);

  private:
    void close_transport() override;
    asio::awaitable<void> attach_transport(RelayAttach attachment, asio::any_io_executor probes) override;
    asio::awaitable<void> establish() override;
    asio::awaitable<void> transfer_data(std::string &stage) override;
    asio::awaitable<void> finish_tls();
    asio::awaitable<void> connect_target();

    struct StreamData
    {
        explicit StreamData(asio::any_io_executor executor) : resolver(executor), local(executor), transfer(executor)
        {
        }
        asio::ip::tcp::resolver resolver;
        asio::ip::tcp::socket local;
        asio::ip::tcp::socket transfer;
        std::optional<TLSStream> tls;
    } sockets;
};

#endif
