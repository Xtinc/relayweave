#ifndef RELAYWEAVE_ICMP_H
#define RELAYWEAVE_ICMP_H

#include "asio.hpp"
#include "async_event.h"
#include "link_quality.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <span>
#include <vector>

/** @brief Per-address MTU state. Only an ordinary echo can advance the schedule. */
class PathMTU
{
  public:
    using Clock = std::chrono::steady_clock;
    static constexpr std::uint16_t minimum = 576;
    static constexpr std::uint16_t fallback = minimum;
    static constexpr std::uint16_t maximum = 1500;

    void sent() noexcept { ++transmitted_; }
    /** @brief After an RTT sample, issue the initial batch or at most one follow-up size. */
    std::span<const std::uint16_t> next(bool reachable, Clock::time_point now) noexcept;
    /** @brief Return true once a batch has a final result, including a batch with no replies. */
    bool record(std::uint16_t size, bool passed, std::uint16_t hint, Clock::time_point now) noexcept;
    bool pending() const noexcept { return outstanding_ != 0; }
    bool cached(Clock::time_point now) const noexcept { return now < expires_; }
    std::uint16_t measured(Clock::time_point now) const noexcept { return cached(now) ? mtu_ : 0; }

  private:
    // Keep the last measurement usable while a refresh is still searching.
    std::uint16_t lower_ = 0;
    std::uint16_t upper_ = maximum;
    std::uint16_t hint_ = 0;
    unsigned transmitted_ = 0;
    unsigned outstanding_ = 0;
    std::uint16_t candidate_ = 0;
    std::uint16_t mtu_ = 0;
    Clock::time_point expires_{};
};

class ICMP
{
  public:
    using Clock = std::chrono::steady_clock;
    using Duration = Clock::duration;

    /** @brief Use the cached MTU or start a shared cold lookup and immediately return the fallback. */
    static std::uint16_t estimate_now(asio::any_io_executor executor, asio::ip::address_v4 peer);

    /** @brief On the serial probe executor, reuse a measurement or await the size batch until the caller's deadline. */
    static asio::awaitable<std::uint16_t> estimate(asio::ip::address_v4 peer, Clock::time_point deadline);

    struct Metrics
    {
        std::size_t transmitted = 0;
        LinkQuality::Assessment assessment;
        std::uint16_t mtu = 0;
    };

    ICMP(asio::io_context &io_context, Duration interval, Duration timeout);
    ~ICMP() = default;

    ICMP(const ICMP &) = delete;
    ICMP &operator=(const ICMP &) = delete;
    ICMP(ICMP &&) = delete;
    ICMP &operator=(ICMP &&) = delete;

    // Persistent probe state. Cancelled sends still count as transmitted, but
    // do not enter the completed-sample statistics.
    struct ProbeState
    {
        std::size_t transmitted = 0;
        LinkQuality quality;
    };

    using History = std::map<asio::ip::address_v4, ProbeState>;
    // Call all instance methods on the supplied single-threaded io_context.
    // Keep the sampler alive until close() completes or the stopped group drains with its io_context.
    void run(std::vector<asio::ip::address_v4> destinations, const History &history = {});
    History history() const;
    bool active() const noexcept
    {
        return running_ && !stopping_;
    }

    /** @brief Evaluate one destination at a shared sampling time. Unknown destinations have no metrics. */
    std::optional<Metrics> metric(asio::ip::address_v4 destination, Clock::time_point now = Clock::now()) const;
    /** @brief Stop periodic scheduling and cancel the current tick without waiting for completion. */
    void stop();
    /** @brief Stop and wait for detachment before destroying a sampler on a live executor. */
    asio::awaitable<void> close();

  private:
    struct Probes;
    struct Session
    {
        ProbeState state;
        bool sampling = false;
    };

    /** @brief Share one periodic wakeup for all active destinations and both probe types on control_io. */
    asio::awaitable<void> schedule();

    asio::io_context &io_context_;
    const Duration interval_;
    const Duration timeout_;
    asio::steady_timer tick_;
    AsyncEvent finished_;
    std::map<asio::ip::address_v4, Session> sessions_;
    bool running_ = false;
    bool stopping_ = false;
};

#endif // RELAYWEAVE_ICMP_H
