#ifndef PROXY_TRANSFER_CHANNEL_H
#define PROXY_TRANSFER_CHANNEL_H

#include "tls_channel.h"
#include <array>
#include <atomic>
#include <chrono>
#include <optional>
#include <span>
#include <string_view>

/**
 * @brief Name the calling worker on Linux without changing its scheduling policy.
 * @param name Null-terminated thread name of at most 15 bytes; ignored on other platforms.
 */
void set_current_thread_name(const char *name);

/**
 * @brief Format a TCP or UDP peer endpoint consistently for diagnostics.
 * @tparam Protocol Endpoint IP transport protocol.
 * @param endpoint Numeric peer address and port, including endpoints returned directly by accept.
 * @return Address and port as IPv4:port or [IPv6]:port.
 */
template <class Protocol> std::string socket_peer(const asio::ip::basic_endpoint<Protocol> &endpoint)
{
    const auto address = endpoint.address().to_string();
    return (endpoint.address().is_v6() ? "[" + address + "]" : address) + ":" + std::to_string(endpoint.port());
}

/**
 * @brief Query a socket's peer and delegate to the common endpoint formatter.
 * @tparam Socket A socket or TLS stream exposing its lowest transport layer.
 * @param socket Socket whose current remote endpoint is queried for diagnostics.
 * @return Formatted peer address and port, or "unknown" if the endpoint cannot be queried.
 */
template <class Socket> std::string socket_peer(const Socket &socket)
{
    asio::error_code error;
    const auto endpoint = socket.lowest_layer().remote_endpoint(error);
    if (error)
    {
        return "unknown";
    }
    return socket_peer(endpoint);
}

/** @brief Apply the peer MTU and retry ceiling before connecting to a selected TCP endpoint. */
asio::awaitable<asio::error_code> connect_relay_endpoint(asio::ip::tcp::socket &socket, asio::ip::tcp::endpoint peer,
                                                        std::chrono::steady_clock::time_point deadline,
                                                        std::uint16_t ceiling, asio::any_io_executor probes = {});

/** @brief Try resolved relay addresses in order, sharing a single deadline across probes and connections. */
asio::awaitable<asio::ip::tcp::endpoint> connect_relay(asio::ip::tcp::socket &socket,
                                                       const asio::ip::tcp::resolver::results_type &endpoints,
                                                       std::chrono::steady_clock::duration timeout,
                                                       std::uint16_t ceiling, asio::any_io_executor probes = {});

class TrafficCounter
{
  public:
    void add(std::size_t bytes) noexcept;
    std::uint64_t total() const noexcept;
    std::uint64_t take_interval() noexcept;

  private:
    static void saturating_add(std::atomic<std::uint64_t> &counter, std::uint64_t value) noexcept;
    alignas(64) std::atomic<std::uint64_t> total_{};
    alignas(64) std::atomic<std::uint64_t> interval_{};
};

class TokenBucket
{
  public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;

    TokenBucket(std::uint64_t bytes_per_second = 0, std::uint64_t burst_bytes = 0) noexcept;
    // Reserve stream bytes synchronously; an empty result means no wait is needed.
    std::optional<TimePoint> reserve(std::size_t bytes, TimePoint now = Clock::now());
    bool try_consume(std::size_t bytes);
    // Wait for a reserved deadline. Datagrams use try_consume and drop on failure.
    // All access stays on one executor, with at most one pending wait per bucket.
    asio::awaitable<void> wait_until(TimePoint deadline);

  private:
    void refill(TimePoint now) noexcept;
    Clock::duration duration_for(double bytes) const noexcept;

    std::uint64_t rate_{};
    std::uint64_t burst_{};
    double tokens_{};
    TimePoint last_update_{Clock::now()};
    std::optional<asio::steady_timer> timer_;
};

struct StreamActivity
{
    static constexpr auto idle_timeout = std::chrono::minutes(1);
    // await_transfers sets this after the first direction forwards FIN.
    std::optional<std::chrono::steady_clock::time_point> last_progress;

    static void shutdown_send(asio::ip::tcp::socket &socket);

    void record_progress()
    {
        if (last_progress)
        {
            last_progress = std::chrono::steady_clock::now();
        }
    }

    auto write_completion()
    {
        // async_write calls the completion condition between partial writes.
        return [this](const asio::error_code &error, std::size_t sent) {
            if (sent != 0)
            {
                record_progress();
            }
            return asio::transfer_all()(error, sent);
        };
    }
};

asio::awaitable<void> relay_tcp(asio::ip::tcp::socket &left, asio::ip::tcp::socket &right,
                                TokenBucket *left_to_right_limiter = nullptr,
                                TokenBucket *right_to_left_limiter = nullptr,
                                TrafficCounter *left_to_right_traffic = nullptr,
                                TrafficCounter *right_to_left_traffic = nullptr);

/** @brief Bound endpoint TLS frames independently of NodeLink transport and fragmentation. */
inline constexpr std::size_t tls_data_maximum_payload = 64 * 1024;

/** @brief Decode and validate a TLS DATA length; zero denotes business FIN. */
std::size_t decode_tls_data_size(std::span<const std::uint8_t, 4> header);

/** @brief Encode an already bounded TLS DATA length; zero denotes business FIN. */
std::array<std::uint8_t, 4> encode_tls_data_size(std::size_t size);

asio::awaitable<void> relay_tls(asio::ip::tcp::socket &left, TLSStream &right);
// Same executor: wait for both normal completions; on failure cancel and drain the sibling.
// Stream directions return after forwarding FIN. Supply shared activity to bound the half-close wait.
asio::awaitable<void> await_transfers(asio::awaitable<void> outgoing, asio::awaitable<void> incoming,
                                      StreamActivity *activity = nullptr);

#endif // PROXY_COROUTINE_RELAY_H
