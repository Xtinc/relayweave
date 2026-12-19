#ifndef RELAYWEAVE_PATH_MTU_H
#define RELAYWEAVE_PATH_MTU_H

#include <asio.hpp>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

class TLSChannel;

namespace pmtu
{
using Clock = std::chrono::steady_clock;
inline constexpr std::uint16_t minimum = 576;
inline constexpr std::uint16_t fallback = 1200;
inline constexpr std::uint16_t maximum = 1500;

/** @brief Carry the initial IPv4 packet size and a one-shot result across executors.
 * A completed search publishes the confirmed size or zero on failure. No socket or session is retained. */
struct Estimate
{
    static constexpr std::uint16_t probing = UINT16_MAX;
    std::uint16_t mtu = fallback;
    std::shared_ptr<const std::atomic_uint16_t> pending;
};

/** @brief Read the cache and start at most one background search per destination on the control executor.
 * @param destination Resolved IPv4 relay peer.
 * @return A cached measurement or the conservative initial size without waiting for an echo. */
asio::awaitable<Estimate> estimate(asio::ip::address_v4 destination);

/** @brief Own the bounds of one IPv4 search on the calling executor. Only replies establish a lower bound. */
class Search
{
  public:
    /** @brief Get the next IPv4 packet size in bytes. @return Zero when the search has converged. */
    std::uint16_t next() const noexcept { return candidate_; }
    /** @brief Apply the current probe result. @param passed Whether the full echo returned.
     * @param hint Validated next-hop IPv4 MTU, or zero for a silent drop or local size error. */
    void record(bool passed, std::uint16_t hint = 0) noexcept;
    /** @brief Get the largest confirmed packet. @return IPv4 size in bytes or zero without a reply. */
    std::uint16_t confirmed() const noexcept { return lower_; }
  private:
    std::uint16_t lower_ = 0;
    std::uint16_t upper_ = maximum;
    std::uint16_t candidate_ = maximum;
};

/** @brief Open the shared ICMP socket once on a serial executor.
 * @param executor I/O context for all quality and MTU probes. Throws if raw ICMP is unavailable. */
void open_icmp(asio::any_io_executor executor);

/** @brief Measure reachability with a small echo on the shared socket.
 * @param destination Actual IPv4 peer. @param deadline Absolute reply deadline.
 * @return True for a matching reply received before the deadline. */
asio::awaitable<bool> reachable(asio::ip::address_v4 destination, Clock::time_point deadline);

/** @brief Measure IPv4 PMTU on a serial executor with a bounded, executor-local cache.
 * @param destination Actual resolved unicast peer.
 * @param deadline Absolute time limit for the entire search.
 * @param refresh Bypass cached values for periodic measurements and confirm silent loss with retries.
 * @return Largest echo confirmed, or zero if unavailable. Cancellation propagates to the caller.
 */
asio::awaitable<std::uint16_t> measure(asio::ip::address_v4 destination, Clock::time_point deadline,
                                       bool refresh = false);

/** @brief Connect using each resolved address's MSS before its SYN, on the socket's serial executor.
 * @param socket Caller-owned socket. Closing it interrupts setup.
 * @param endpoints Ordered resolver candidates.
 * @param timeout Total remaining TCP setup budget. Background probes never block the SYN.
 * @param ceiling Optional conservative IPv4 ceiling on a retry after a stalled handshake.
 * @param probes Shared probe executor, empty selects the socket executor.
 * @return Connected endpoint. Throws on cancellation, timeout or exhaustion.
 */
asio::awaitable<asio::ip::tcp::endpoint> connect(asio::ip::tcp::socket &socket,
    const asio::ip::tcp::resolver::results_type &endpoints, Clock::duration timeout,
    std::uint16_t ceiling = maximum, asio::any_io_executor probes = {});

/** @brief Connect one selected NodeLink or resolver candidate, applying the MSS before the SYN.
 * Returns the socket error so a resolver loop can try another endpoint. */
asio::awaitable<asio::error_code> connect_one(asio::ip::tcp::socket &socket, asio::ip::tcp::endpoint peer,
    Clock::time_point deadline, asio::any_io_executor probes, std::uint16_t ceiling = maximum);

/** @brief Tighten the next control connection's MTU ceiling on TLS timeout and reset it on success. */
asio::awaitable<void> start_control(TLSChannel &channel, std::uint16_t &ceiling, std::string host,
                                    std::optional<std::string> sni = std::nullopt);
}
#endif
