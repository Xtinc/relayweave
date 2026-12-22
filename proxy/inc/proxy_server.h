#ifndef RELAYWEAVE_PROXY_SERVER_H
#define RELAYWEAVE_PROXY_SERVER_H

#include "proxy_resolver.h"
#include <chrono>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

inline constexpr char proxy_io_config[] = "scheduler.concurrency_hint=1\nresolver.threads=2\n";

struct ProxyListenerConfig
{
    std::string address;
    std::uint16_t port = 0; // An omitted listener stays disabled.
};

struct HttpProxyListenerConfig : ProxyListenerConfig
{
    std::size_t max_header_bytes = 32 * 1024;
};

struct ProxyConfig
{
    std::size_t max_connections = 512;
    std::chrono::steady_clock::duration handshake_timeout = std::chrono::seconds(10);
    std::chrono::steady_clock::duration connect_timeout = std::chrono::seconds(10);
    std::size_t udp_max_targets = 256;
    std::chrono::steady_clock::duration udp_target_timeout = std::chrono::seconds(60);
    ProxyListenerConfig socks5;
    HttpProxyListenerConfig http;
};

ProxyConfig load_proxy_config(const std::filesystem::path &path);

class ProxySession;

enum class ProxyProtocol
{
    Http,
    Socks5,
};

// All operations use one executor. The owner keeps this object alive until io.run() and workers finish.
// stop() requests cancellation; the executor drains listener and session completions afterwards.
class ProxyServer
{
  public:
    ProxyServer(asio::io_context &io, ProxyConfig config);
    ~ProxyServer();

    void start();
    void stop();

  private:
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
    // Own each session through its coroutine completion; stop() only cancels its I/O.
    std::vector<std::unique_ptr<ProxySession>> sessions_;
    bool started_ = false;
    bool running_ = false;
};

#endif
