#ifndef RELAYWEAVE_RELAY_AGENT_H
#define RELAYWEAVE_RELAY_AGENT_H

#include "agent_config.h"
#include "agent_control.h"
#include "agent_routing.h"
#include "stream_forwarder.h"
#include "datagram_forwarder.h"
#include "node_connection.h"
#include <atomic>
#include <exception>

/**
 * @brief Own Agent modules and coordinate startup, executor crossing, and shutdown.
 * @details Configuration outlives its borrowers. Control modules run on control_io; the stream and
 * datagram forwarders own separate workers. All three executors and the external TLS context must outlive
 * stop() and all worker threads. Control borrows the earlier-declared connection owner, routing, and
 * forwarders. The external owner keeps the Agent alive through stop() and worker joins.
 */
class RelayAgent
{
  public:
    /**
     * @brief Construct modules without starting the control connection or local listeners.
     * @param control_io Single-threaded control execution domain.
     * @param tcp_io Stream worker.
     * @param udp_io Datagram worker.
     * @param ssl_context Borrowed client TLS context, valid through shutdown.
     * @param config Validated configuration, owned by value.
     * @throws std::invalid_argument If execution domains overlap.
     */
    RelayAgent(asio::io_context &control_io, asio::io_context &tcp_io, asio::io_context &udp_io,
               asio::ssl::context &ssl_context, AgentConfig config);
    RelayAgent(const RelayAgent &) = delete;
    RelayAgent &operator=(const RelayAgent &) = delete;
    RelayAgent(RelayAgent &&) = delete;
    RelayAgent &operator=(RelayAgent &&) = delete;

    /**
     * @brief Start local listeners and control tasks once, before workers run.
     * @throws std::exception On setup failure; keep executors running and call stop().
     */
    void start();
    /**
     * @brief Stop admission and reconnects, cancel sessions and routing probes.
     * @pre Called sequentially by the owner outside Agent executors, without overlapping start();
     * after a start attempt all executors must remain running throughout stop().
     * @details Release transfer work and join both workers before releasing control work.
     * Keep the Agent alive until all workers have exited, including on partial startup.
     * @throws Re-throws the first error after joining all submitted stop tasks. The owner can retry before joining workers.
     */
    void stop();
    /**
     * @brief Stop for process exit while all workers are live, retrying at most once.
     * @param failure Preserve the first startup, signal or shutdown exception.
     * @return True if workers can drain normally, false if both stop attempts failed.
     */
    [[nodiscard]] bool stop_for_exit(std::exception_ptr &failure) noexcept;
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

    /**
     * @brief Post a timeout recheck from a transport worker to control_io.
     * @param generation Primary generation at admission.
     * @param service Owned service identity and exact protocol.
     * @param destination Expected destination Node before the timeout.
     */
    void recheck_service(std::uint64_t generation, ServiceKey service, std::string destination);
    /**
     * @brief Post a validated relay error for location invalidation on control_io.
     * @param generation Primary generation that delivered the error.
     * @param service Owned service identity and exact protocol.
     * @param destination Expected destination Node of the failed request.
     * @param reason Owned service failure reported by the Node.
     */
    void service_failed(std::uint64_t generation, ServiceKey service, std::string destination, std::string reason);
    /**
     * @brief Allocate a process-wide relay ID from either transport worker.
     * @return Unique nonzero request ID.
     * @throws std::overflow_error If the ID space has been exhausted.
     */
    std::uint64_t allocate_relay_request();

  private:
    enum class State
    {
        Created,
        Running,
        StopFailed,
        Stopped,
    };
    asio::io_context::executor_type control_executor_;
    const AgentConfig config_;
    AgentRouting routing_;
    NodeConnection connection_;
    std::atomic<std::uint64_t> next_relay_request_{1};
    std::shared_ptr<const Revocations> revocations_;
    StreamForwarder streams_;
    DatagramForwarder datagrams_;
    AgentControl control_;
    State state_ = State::Created;
};

#endif
