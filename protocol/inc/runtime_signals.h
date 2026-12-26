#ifndef RELAYWEAVE_RUNTIME_SIGNALS_H
#define RELAYWEAVE_RUNTIME_SIGNALS_H

#include "tls_channel.h"
#include <csignal>

/** @brief Own process signal waits on the main thread until signal dispatch drains. */
class RuntimeSignals
{
  public:
    /**
     * @brief Wait for termination or repeated policy updates.
     * @param io Main-thread signal loop.
     * @param owner Session executor that outlives the signal loop.
     * @param reload Policy update posted to the owner on SIGHUP.
     */
    RuntimeSignals(asio::io_context &io, asio::io_context &owner, std::function<void()> reload)
        : signals_(io, SIGINT, SIGTERM), owner_(owner), reload_(std::move(reload))
    {
#ifdef SIGHUP
        signals_.add(SIGHUP);
#endif
        wait();
    }

    /** @brief Wake the main loop on a fatal worker failure. */
    void cancel() { signals_.cancel(); }

  private:
    /** @brief Only rearm after reload signals. */
    void wait()
    {
        signals_.async_wait([this](asio::error_code error, int signal) {
#ifdef SIGHUP
            if (!error && signal == SIGHUP)
            {
                asio::post(owner_, [reload = reload_] {
                    try
                    {
                        reload();
                    }
                    catch (const std::exception &e)
                    {
                        PROXY_ERROR_PRINT("Revocation reload failed reason=%s", e.what());
                    }
                });
                wait();
            }
#endif
        });
    }

    asio::signal_set signals_;
    asio::io_context &owner_;
    std::function<void()> reload_;
};

#endif
