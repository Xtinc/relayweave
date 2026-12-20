#ifndef RELAYWEAVE_PATH_MTU_H
#define RELAYWEAVE_PATH_MTU_H

#include <asio.hpp>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

class TLSChannel;

namespace pmtu
{
using Clock = std::chrono::steady_clock;
inline constexpr std::uint16_t minimum = 576;
inline constexpr std::uint16_t fallback = 1200;
inline constexpr std::uint16_t maximum = 1500;

/** @brief Read the cached IPv4 MTU or fallback on the probe executor. Refresh in the background if due. */
asio::awaitable<std::uint16_t> estimate(asio::ip::address_v4 destination);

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

/** @brief Open the shared raw socket once when starting quality sampling. */
void open_icmp(asio::any_io_executor executor);

/** @brief Send a small quality echo and refresh the path MTU when due. Only the small echo counts. */
asio::awaitable<bool> reachable(asio::ip::address_v4 peer, Clock::time_point deadline);

/** @brief Read the last confirmed, unexpired MTU for reporting. */
std::uint16_t measured(asio::io_context &io, asio::ip::address_v4 peer, Clock::time_point now);

/** @brief Connect using each resolved address's MTU before its SYN, on the socket's serial executor.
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

/** @brief Connect one selected NodeLink or resolver candidate, applying the MTU before the SYN.
 * Returns the socket error so a resolver loop can try another endpoint. */
asio::awaitable<asio::error_code> connect_one(asio::ip::tcp::socket &socket, asio::ip::tcp::endpoint peer,
    Clock::time_point deadline, asio::any_io_executor probes, std::uint16_t ceiling = maximum);

/** @brief Tighten the next control connection's MTU ceiling on TLS timeout and reset it on success. */
asio::awaitable<void> start_control(TLSChannel &channel, std::uint16_t &ceiling, std::string host,
                                    std::optional<std::string> sni = std::nullopt);
}
#endif
