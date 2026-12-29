#ifndef RELAYWEAVE_BENCHMARK_WORKER_DELAY_H
#define RELAYWEAVE_BENCHMARK_WORKER_DELAY_H

#include <asio/steady_timer.hpp>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <memory>

/**
 * @brief Collect opt-in timer lateness samples on a single Agent executor.
 * @details Each wait owns the sampler. Buffered files are consumed after worker exit.
 */
class WorkerDelay : public std::enable_shared_from_this<WorkerDelay>
{
    asio::steady_timer timer_;
    const std::atomic_bool &running_;
    std::ofstream samples_;

    WorkerDelay(asio::io_context &io, const char *name, const std::atomic_bool &running)
        : timer_(io), running_(running), samples_(std::string(name) + ".delay")
    {
    }

    void schedule()
    {
        using namespace std::chrono;
        timer_.expires_after(milliseconds(5));
        timer_.async_wait([self = shared_from_this()](asio::error_code error) {
            if (error || !self->running_.load(std::memory_order_relaxed))
            {
                return;
            }
            const auto now = steady_clock::now();
            self->samples_ << duration_cast<microseconds>(now.time_since_epoch()).count() << ' '
                           << duration_cast<microseconds>(now - self->timer_.expiry()).count() << '\n';
            self->schedule();
        });
    }

  public:
    /**
     * @brief Arm a 5 ms timer only for benchmark runs requesting a trace.
     * @param io Context not yet running, retained until the final wait completes.
     * @param name Agent worker name used for its trace file.
     * @param running Set false before joining the workers, valid through shutdown.
     */
    static void start(asio::io_context &io, const char *name, const std::atomic_bool &running)
    {
        if (const char *prefix = std::getenv("RELAYWEAVE_BENCH_DELAY"))
        {
            const std::string file = std::string(prefix) + "-" + name;
            std::shared_ptr<WorkerDelay>(new WorkerDelay(io, file.c_str(), running))->schedule();
        }
    }
};

#endif
