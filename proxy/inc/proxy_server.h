#ifndef RELAYWEAVE_PROXY_SERVER_H
#define RELAYWEAVE_PROXY_SERVER_H

#include "proxy_config.h"
#include "proxy_resolver.h"
#include <memory>
#include <vector>

inline constexpr char proxy_io_config[] = "scheduler.concurrency_hint=1\nresolver.threads=2\n";

class ProxySession;

/**
 * @brief Own listeners, shared DNS state and active sessions on a single server executor.
 * @details The owner must keep the server alive until io.run() drains all completions.
 */
class ProxyServer
{
  public:
    /**
     * @brief Prepare a server without opening sockets.
     * @param io Borrowed single-threaded context that outlives the server.
     * @param config Validated settings owned by the server.
     */
    ProxyServer(asio::io_context &io, ProxyConfig config);
    ~ProxyServer();

    /** @brief Bind all enabled listeners before starting any accept loop. Start only once. */
    void start();
    /** @brief Request cancellation on the server executor. Session completions release capacity. */
    void stop();
    /** @brief On the server executor, replace credentials and cancel revoked sessions. */
    void reload_socks5_auth();

  private:
    /** @brief Own one acceptor and its retry timer until the accept loop drains. */
    struct Listener
    {
        asio::ip::tcp::acceptor acceptor;
        asio::steady_timer retry;
        ProxyProtocol protocol;
    };
    asio::awaitable<void> accept_loop(Listener &listener);
    void session_finished(ProxySession &session, std::exception_ptr failure);

    asio::any_io_executor executor_;
    ProxyConfig config_;
    ProxyResolver resolver_;
    std::vector<Listener> listeners_;
    std::vector<std::unique_ptr<ProxySession>> sessions_;
    bool started_ = false;
    bool running_ = false;
};

#endif
