#ifndef PROXY_REGISTRY_MGR_H
#define PROXY_REGISTRY_MGR_H

#include "node_common.h"
#include "dualindex_map.h"
#include "tls_channel.h"
#include <map>
#include <vector>

class NodeJournal;

/**
 * @brief Index control sessions and locally registered services on control_io.
 * @details Session tasks retain their connections until remove(); the registry stores weak
 * references and owns service traffic records. All entry points require control_io.
 */
class RegistryMgr
{
  public:
    using SessionId = std::uint64_t;
    /** @brief Describe registration success or the admission rule that rejected it. */
    enum class Result
    {
        Registered,
        NameConflict,
        SessionLimitReached,
        GlobalLimitReached,
        RegistryStopped,
    };

    /** @brief Return a live service owner, transport, and shared traffic record for lookup. */
    struct Service
    {
        AgentPeer peer;
        RelayProtocol protocol;
        SRVTrafficPtr traffic;
    };

    /** @brief Provide a stable wire code and a human-readable registration diagnostic. */
    struct Diagnostic
    {
        std::string_view code;
        std::string_view reason;
    };

    /**
     * @brief Describe a service registration result.
     * @param result Admission decision for the current request.
     * @return Static wire code and diagnostic text for the decision.
     */
    static Diagnostic describe(Result result);

    /**
     * @brief Set independent limits for sessions, all services, and services per session.
     * @param config Node-owned control and registration limits borrowed for the registry lifetime.
     * @param journal Node-owned journal of service ownership changes. Must outlive this registry.
     */
    RegistryMgr(const ControlNodeConfig &config, NodeJournal &journal);

    /**
     * @brief Return whether admission is blocked by shutdown or the session limit.
     * @return True if the registry is stopped or has reached its session limit.
     */
    bool full() noexcept;
    /**
     * @brief Return the number of registered session IDs.
     * @return Number of registered session IDs, including sessions whose owner has not yet removed them.
     */
    std::size_t session_count() noexcept;
    /**
     * @brief Borrow an admitted control session and allocate its unique nonzero ID.
     * @pre The caller checked !full() on control_io without yielding.
     */
    SessionId add(const ControlSessionPtr &session);
    /**
     * @brief Remove a session and all its services; an unknown ID is harmless.
     * @param id Registered control-session ID.
     */
    void remove(SessionId id) noexcept;
    /**
     * @brief Record a verified control device and its connection time.
     * @param id ID assigned at admission.
     * @param identity Immutable certificate details shared with the session coroutine.
     */
    void authenticate(SessionId id, std::shared_ptr<const PeerIdentity> identity);
    /**
     * @brief Abort denied control channels on control_io.
     * @param revocations Currently active policy.
     */
    void disconnect_revoked(const Revocations &revocations);
    /**
     * @brief Snapshot authenticated non-Dashboard sessions on control_io.
     * @return Device entries with Unix timestamps in seconds, empty if none are online.
     */
    njson agent_report() const;
    /**
     * @brief Lock the borrowed session, returning an empty pointer if absent or expired.
     * @param id Registered control-session ID.
     * @return A strong reference to the live session, or an empty pointer if missing or expired.
     */
    ControlSessionPtr find_session(SessionId id) const;

    /**
     * @brief Register a service idempotently for the same owner and protocol, subject to limits.
     * @param id Registered control-session ID.
     * @param service Service name unique within this Node.
     * @param protocol Agent-facing service transport: TCP, TLS, or UDP.
     * @return Registered for a new or identical registration; otherwise the conflict, capacity, or shutdown
     * result.
     */
    Result register_service(SessionId id, const std::string &service, RelayProtocol protocol);
    /** @brief Check discovery eligibility without copying the peer address or traffic record. */
    bool has_service(const std::string &service, RelayProtocol protocol) const;
    /**
     * @brief Return service metadata only while its owning session remains live.
     * @param service Service name unique within this Node.
     * @return Live owner, transport, and traffic record, or std::nullopt if the service or its owner is
     * unavailable.
     */
    std::optional<Service> find_service(const std::string &service);
    /**
     * @brief Return registered service names in sorted order.
     * @return Registered service names sorted lexicographically.
     */
    std::vector<std::string> service_names();
    /** @brief Sample all services at the same time and return the sum of their updated receive rates in B/s. */
    double sample_traffic(ServiceTraffic::TimePoint now);
    /**
     * @brief Build per-service totals, sampled rates, and active accessor counts.
     * @return JSON array of service identities, byte totals, sampled rates, and active accessor counts.
     */
    njson traffic_report();

    /** @brief Reject further admission, request session disconnects, and clear registry entries. */
    void stop();

  private:
    /** @brief Own transport metadata and traffic counters indexed by service name and session ID. */
    struct ServiceEntry
    {
        RelayProtocol protocol;
        SRVTrafficPtr traffic = std::make_shared<ServiceTraffic>();
    };

    const ControlNodeConfig &config_;
    NodeJournal &journal_;
    /** @brief Borrow the channel and retain signed attributes until session removal. */
    struct SessionEntry
    {
        std::weak_ptr<ControlSession> session;
        std::shared_ptr<const PeerIdentity> identity;
        std::chrono::system_clock::time_point connected_at;
    };
    std::map<SessionId, SessionEntry> sessions_;
    DualIndexMap<std::string, SessionId, ServiceEntry> services_;
    bool stopped_ = false;
};

#endif
