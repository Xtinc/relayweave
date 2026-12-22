#ifndef RELAYWEAVE_AGENT_CONTROL_H
#define RELAYWEAVE_AGENT_CONTROL_H

#include "agent_common.h"
#include "async_event.h"
#include <unordered_map>

struct AgentConfig;
class AgentRouting;
class NodeConnection;
class Forwarder;

/**
 * @brief Own service registration, discovery, path selection and primary business control dispatch.
 * @details All methods and mutable state require control_io, except construction/start before workers.
 * Borrows configuration, NodeConnection, AgentRouting, and Forwarder from RelayAgent. The owner
 * drains control producers before Forwarder and joins workers before destroying either module.
 * Queued transfer notifications borrow Forwarder until transfer shutdown drains them.
 */
class AgentControl
{
  public:
    /**
     * @brief Construct control state and derive discovery records from configured forwards.
     * @param control_executor Single-threaded control execution domain.
     * @param transfer_executor Forwarder execution domain for posted notifications.
     * @param config Borrowed immutable configuration, valid through shutdown.
     * @param connection Borrowed primary connection owner, valid through all connection notifications and selections.
     * @param routing Borrowed route state, valid through shutdown.
     * @param forwarder Borrowed transfer owner, drained by RelayAgent after all control producers exit.
     */
    AgentControl(asio::any_io_executor control_executor, asio::any_io_executor transfer_executor,
                 const AgentConfig &config, NodeConnection &connection, AgentRouting &routing, Forwarder &forwarder);
    /** @brief Start registration, probe and discovery maintenance. */
    void start();
    /** @brief Clear pending registrations and stop discovery on control_io. */
    void stop();
    /**
     * @brief Drain discovery on control_io after the owner requests control and routing shutdown.
     * @pre stop() has been called.
     * @return Completes when discovery no longer accesses the borrowed connection or route state.
     */
    asio::awaitable<void> close();
    /**
     * @brief Select a path and its logical entrance using the identified primary on control_io.
     * @param service Discovered service name and transport.
     * @param destination Expected destination Node identity.
     * @param deadline Absolute steady-clock deadline covering the whole establishment.
     * @param path Configured preferred Node sequence; empty selects automatically.
     * @return Primary control route, logical entrance, path, and epoch.
     * @throws std::exception On missing service, unavailable primary, or deadline expiry.
     */
    asio::awaitable<RelaySelection> select_relay(ServiceKey service, std::string destination,
                                                 std::chrono::steady_clock::time_point deadline,
                                                 std::vector<std::string> path = {});
    /** @brief Submit the initial registration batch before discovery on the identified primary. */
    void connection_ready();
    /** @brief Drop registration and discovery state and notify Forwarder of primary disconnection. */
    void connection_closed();
    /**
     * @brief Match discovery/control responses or post business messages to Forwarder.
     * @param message Owned control message whose source and pending identity are checked.
     */
    void handle_control_message(CtrlMessage message);

  private:
    using Clock = std::chrono::steady_clock;
    /** @brief Track a pending lookup or its resolved destination. */
    struct ServiceLocation
    {
        std::uint64_t request = 0;
        std::string node;
        std::string address;
    };
    /** @brief Submit the pending batch on the identified primary and arm its reply deadline. */
    void send_registration(Clock::time_point now);
    /** @brief Consume one matching result, retaining only retryable failures. */
    void registration_result(const njson &params, Clock::time_point now);
    void clear_registration();
    /** @brief Share one timer between Producer retries, probe refresh and Consumer discovery. */
    asio::awaitable<void> discovery_loop();
    /** @brief Poll unresolved services and topology on connection and at each discovery interval. */
    void poll_discovery();
    /** @brief Replace a stale location or outstanding request with a fresh lookup on the identified primary. */
    void request_location(const ServiceKey &service, ServiceLocation &location);
    /** @brief Derive required probe targets from primary and discovered service locations. */
    void update_probe_targets();
    /** @brief Apply a matching service location and publish its availability. */
    void locate_service(const njson &params);
    /** @brief Allocate a nonzero identifier for registration, discovery and topology requests. */
    std::uint64_t allocate_request_id();
    asio::any_io_executor control_executor_;
    asio::any_io_executor transfer_executor_;
    const AgentConfig &config_;
    AgentRouting &routing_;
    Forwarder &forwarder_;
    NodeConnection &connection_;
    asio::steady_timer discovery_timer_;
    // All pending services share one request. Each conflict has its own absolute deadline.
    std::unordered_map<ServiceKey, Clock::time_point> registrations_;
    std::uint64_t registration_request_ = 0;
    // Only an identified primary with pending services has a finite reply or retry deadline.
    Clock::time_point registration_due_ = Clock::time_point::max();
    std::unordered_map<ServiceKey, ServiceLocation> service_locations_;
    std::uint64_t next_request_id_ = 1;
    AsyncEvent discovery_done_;
    bool running_ = false;
    bool discovery_active_ = false;
};

#endif
