#ifndef RELAYWEAVE_ICMP_H
#define RELAYWEAVE_ICMP_H

#include "asio.hpp"
#include "link_quality.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <vector>

class ICMP
{
  public:
    using Clock = std::chrono::steady_clock;
    using Duration = Clock::duration;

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
        std::uint16_t mtu = 0;
        Clock::time_point measured{};
    };

    using History = std::map<asio::ip::address_v4, ProbeState>;
    // Call run, metric and history on the supplied single-threaded io_context.
    // Once run has started, close must drain all coroutines before destruction.
    void run(std::vector<asio::ip::address_v4> destinations, const History &history = {});
    History history() const;
    bool active() const noexcept
    {
        return running_probes_ != 0 && !stopping_;
    }

    /** @brief Evaluate one destination at a shared sampling time. Unknown destinations have no metrics. */
    std::optional<Metrics> metric(asio::ip::address_v4 destination, Clock::time_point now = Clock::now()) const;
    asio::awaitable<void> close();

  private:
    struct Session
    {
        Session() = default;

        Session(const Session &) = delete;
        Session &operator=(const Session &) = delete;

        asio::cancellation_signal cancel_mtu;
        asio::cancellation_signal cancel_quality;
        ProbeState state;
        Clock::time_point next_mtu{};
        bool sampling = false;
    };

    /** @brief Share one periodic wakeup for all active destinations and both probe types on control_io. */
    asio::awaitable<void> schedule();
    void completed(std::exception_ptr failure) noexcept;
    asio::awaitable<void> close_on_executor();
    void stop() noexcept;

    asio::io_context &io_context_;
    const Duration interval_;
    const Duration timeout_;
    asio::steady_timer tick_;
    asio::steady_timer finished_wait_;
    std::map<asio::ip::address_v4, Session> sessions_;
    std::size_t running_probes_ = 0;
    bool stopping_ = false;
};

#endif // RELAYWEAVE_ICMP_H
