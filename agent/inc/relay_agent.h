#ifndef RELAYWEAVE_RELAY_AGENT_H
#define RELAYWEAVE_RELAY_AGENT_H

#include "agent_config.h"
#include "agent_control.h"
#include "agent_routing.h"
#include "forwarder.h"
#include "node_connection.h"

/**
 * @brief Own Agent modules and coordinate startup, executor crossing, and shutdown.
 * @details Configuration outlives its borrowers. Control modules run on control_io; Forwarder and
 * business sockets run on transfer_io. Both executors and the external TLS context must outlive
 * stop() and all worker threads. Control borrows the earlier-declared connection owner, routing, and
 * Forwarder. The external owner keeps the Agent alive through stop() and worker joins.
 */
class RelayAgent
{
  public:
    /**
     * @brief Construct modules without starting the control connection or local listeners.
     * @param control_io Single-threaded control execution domain.
     * @param transfer_io Distinct single-threaded business execution domain.
     * @param ssl_context Borrowed client TLS context, valid through shutdown.
     * @param config Validated configuration, owned by value.
     * @throws std::invalid_argument If execution domains overlap.
     */
    RelayAgent(asio::io_context &control_io, asio::io_context &transfer_io, asio::ssl::context &ssl_context,
               AgentConfig config);
    RelayAgent(const RelayAgent &) = delete;
    RelayAgent &operator=(const RelayAgent &) = delete;
    RelayAgent(RelayAgent &&) = delete;
    RelayAgent &operator=(RelayAgent &&) = delete;

    /**
     * @brief Start local listeners and control tasks once, before workers run.
     * @throws std::exception On setup failure; keep executors running and call stop().
     */
    void start();
    /** @brief Apply an on-disk revocation update on transfer_io. */
    void reload_revocations() { forwarder_.reload_revocations(); }
    /**
     * @brief Stop admission and reconnects, cancel sessions and routing probes.
     * @pre Called sequentially by the owner outside Agent executors, without overlapping start();
     * after a start attempt both executors must remain running throughout stop().
     * @details Release transfer work and join its worker before releasing control work.
     * Keep the Agent alive until both workers have exited, including on partial startup.
     */
    void stop();
    /**
     * @brief Select an entrance on control_io and return to the caller's executor.
     * @param service Service name and transport identifying the discovered service.
     * @param destination Expected destination Node identity from Forwarder.
     * @param deadline Absolute steady-clock establishment deadline; never renewed.
     * @param path Configured preferred Node sequence; empty selects automatically.
     * @return Path, epoch, logical entrance, and primary control route.
     * @throws std::exception If selection fails, expires, or is invalidated by shutdown.
     */
    asio::awaitable<RelaySelection> select_relay(ServiceKey service, std::string destination,
                                                 std::chrono::steady_clock::time_point deadline,
                                                 std::vector<std::string> path);

  private:
    enum class State
    {
        Created,
        Running,
        Stopped,
    };
    asio::io_context::executor_type control_executor_;
    const AgentConfig config_;
    AgentRouting routing_;
    NodeConnection connection_;
    Forwarder forwarder_;
    AgentControl control_;
    State state_ = State::Created;
};

#endif
