#include "path_mtu.h"
#include "icmp.h"

#include <stdexcept>

namespace
{
constexpr auto use_nothrow_awaitable = asio::as_tuple(asio::use_awaitable);
void cancel_timer_noexcept(asio::steady_timer &timer) noexcept
{
    try
    {
        timer.cancel();
    }
    catch (...)
    {
    }
}
} // namespace

ICMP::ICMP(asio::io_context &io_context, Duration interval, Duration timeout)
    : io_context_(io_context), interval_(interval), timeout_(timeout),
      tick_(io_context), finished_wait_(io_context)
{
    if (interval_ <= Duration::zero())
    {
        throw std::invalid_argument("ICMP interval must be positive");
    }
    if (timeout_ <= Duration::zero() || timeout_ >= interval_)
    {
        throw std::invalid_argument("ICMP timeout must be positive and shorter than the interval");
    }
}

void ICMP::run(std::vector<asio::ip::address_v4> destinations, const History &history)
{
    if (stopping_)
    {
        throw asio::system_error(asio::error::operation_aborted, "ICMP is closed");
    }

    if (!sessions_.empty())
    {
        throw std::logic_error("ICMP has already been started");
    }

    if (destinations.empty())
    {
        throw std::invalid_argument("ICMP requires at least one destination");
    }

    try
    {
        for (const auto &destination : destinations)
        {
            if (destination.is_unspecified() || destination.is_multicast() || destination.to_uint() == 0xffffffffU)
            {
                throw std::invalid_argument("ICMP destination must be a unicast IPv4 address");
            }
            auto [entry, inserted] = sessions_.try_emplace(destination);
            if (!inserted)
            {
                throw std::invalid_argument("ICMP destinations must be unique");
            }
            if (const auto previous = history.find(destination); previous != history.end())
            {
                entry->second.state = previous->second;
            }
        }
        pmtu::open_icmp(io_context_.get_executor());
    }
    catch (...)
    {
        sessions_.clear();
        throw;
    }
    finished_wait_.expires_at(Clock::time_point::max());
    ++running_probes_;
    try
    {
        asio::co_spawn(io_context_, schedule(), [this](std::exception_ptr error) { completed(error); });
    }
    catch (...)
    {
        --running_probes_;
        stop();
        throw;
    }
}

asio::awaitable<void> ICMP::schedule()
{
    auto next = Clock::now();
    while (!stopping_)
    {
        for (auto &[destination, session] : sessions_)
        {
            if (!session.sampling)
            {
                const auto sent = Clock::now();
                session.sampling = true;
                ++session.state.transmitted;
                auto sampled = [this, &session, sent](std::exception_ptr error, bool ok) {
                    session.sampling = false;
                    if (!error && !stopping_)
                    {
                        const auto received = Clock::now();
                        const std::chrono::duration<double, std::milli> rtt = received - sent;
                        session.state.quality.record(ok, rtt.count(), received);
                    }
                    completed(error);
                };
                asio::co_spawn(io_context_, pmtu::reachable(destination, sent + timeout_),
                               asio::bind_cancellation_slot(session.cancel.slot(), sampled));
                ++running_probes_;
            }
        }
        do
        {
            next += interval_;
        } while (next <= Clock::now());
        tick_.expires_at(next);
        co_await tick_.async_wait(asio::use_awaitable);
    }
}

void ICMP::completed(std::exception_ptr failure) noexcept
{
    if (failure && !stopping_)
    {
        stop();
    }
    if (--running_probes_ == 0)
    {
        cancel_timer_noexcept(finished_wait_);
    }
}

std::optional<ICMP::Metrics> ICMP::metric(asio::ip::address_v4 destination, Clock::time_point now) const
{
    const auto found = sessions_.find(destination);
    if (found == sessions_.end())
    {
        return std::nullopt;
    }
    const auto &state = found->second.state;
    return Metrics{state.transmitted, state.quality.assess(now), pmtu::measured(io_context_, destination, now)};
}

ICMP::History ICMP::history() const
{
    History result;
    for (const auto &[destination, session] : sessions_)
    {
        result.emplace(destination, session.state);
    }
    return result;
}

asio::awaitable<void> ICMP::close()
{
    co_await asio::this_coro::reset_cancellation_state(asio::disable_cancellation());
    co_await asio::co_spawn(io_context_, close_on_executor(), asio::use_awaitable);
}

asio::awaitable<void> ICMP::close_on_executor()
{
    stop();

    while (running_probes_ != 0)
    {
        auto [error] = co_await finished_wait_.async_wait(use_nothrow_awaitable);
        if (error && error != asio::error::operation_aborted)
        {
            throw asio::system_error(error, "ICMP close wait failed");
        }
    }
}

void ICMP::stop() noexcept
{
    if (!stopping_)
    {
        stopping_ = true;
        cancel_timer_noexcept(tick_);
        for (auto &entry : sessions_)
        {
            entry.second.cancel.emit(asio::cancellation_type::all);
        }
    }
}
