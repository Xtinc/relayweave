#ifndef RELAYWEAVE_PEER_IDENTITY_H
#define RELAYWEAVE_PEER_IDENTITY_H

#include "message.h"
#include <openssl/types.h>
#include <chrono>
#include <map>
#include <set>

enum class PeerRole { Consumer, Producer, Agent, Dashboard };

/**
 * @brief Format a signed device role for logs and status reports.
 * @param role Authenticated certificate role.
 * @return Lowercase wire name with static storage.
 */
const char *peer_role_name(PeerRole role);

/**
 * @brief Parse a device role from a SAN or status report.
 * @param name Lowercase wire name.
 * @return The role, throwing for unknown names.
 */
PeerRole parse_peer_role(std::string_view name);

/** @brief Own the signed attributes of one device independently of the SSL session. */
struct PeerIdentity
{
    PeerRole role;
    std::string id;
    std::string fingerprint;
    std::chrono::system_clock::time_point expires_at;

    /**
     * @brief Check service publication privileges.
     * @return True for a Producer or a full Agent.
     */
    bool can_produce() const { return role == PeerRole::Producer || role == PeerRole::Agent; }
    /** @brief Check role and transport only. The publisher checks the service's device list. */
    bool can_consume(RelayProtocol protocol) const
    {
        return role == PeerRole::Agent || (role == PeerRole::Consumer && is_encrypted(protocol));
    }
};

/**
 * @brief Validate the ASCII device name shared by SANs, configuration and status reports.
 * @param id Candidate device name.
 * @return True for a valid ID of 1 to 64 bytes.
 */
bool valid_device_id(std::string_view id);
bool valid_fingerprint(std::string_view digest);

// One server.identified frame holds the policy, Node metadata and control fields.
inline constexpr std::size_t max_revocations = 960;
inline constexpr std::size_t max_node_metadata = 2048;
static_assert(max_revocations * 66 + max_node_metadata + 128 <= WireMessage::max_payload_length);
/**
 * @brief Parse device attributes without performing chain verification.
 * @param cert Borrowed local or verified peer leaf certificate.
 * @return Device identity or an exception on missing or ambiguous fields.
 */
PeerIdentity certificate_identity(X509 *cert);
/**
 * @brief Read the remote identity after a mutually authenticated handshake.
 * @param ssl Borrowed TLS or DTLS session with peer verification enabled.
 * @return Verified identity or an exception for absent or invalid credentials.
 */
PeerIdentity peer_identity(SSL *ssl);

/** @brief Own the current deny lists on the executor managing the authenticated sessions. */
class Revocations
{
  public:
    /**
     * @brief Load an initial policy before accepting connections.
     * @param path Required policy file in deployed configurations, empty for an in-memory setup.
     * @param cache Allow an absent implicit cache until the first snapshot.
     */
    explicit Revocations(const std::filesystem::path &path, bool cache = false);
    /** Compact enforcement policy for Node and Agent connections. */
    njson snapshot() const;
    /** Master file and Dashboard response, including optional certificate labels. */
    njson management_snapshot() const;
    /** Validate and persist a complete snapshot before replacing the active policy. */
    bool apply(const njson &policy, const std::filesystem::path &path);
    /** Apply a version-checked edit and return the saved management snapshot. */
    njson update(const njson &request, const std::filesystem::path &path, const PeerIdentity &admin);
    /**
     * @brief Evaluate both device-wide and certificate-specific revocation.
     * @param peer Authenticated endpoint.
     * @return True if disabled, revoked or expired.
     */
    bool denied(const PeerIdentity &peer) const;
    /**
     * @brief Identify the active policy for deployment logs.
     * @return Revision loaded by this process.
     */
    std::uint64_t version() const { return version_; }

  private:
    void parse(const njson &policy);
    std::uint64_t version_ = 1;
    std::set<std::string> ids_;
    std::set<std::string> fingerprints_;
    std::map<std::string, std::string> revoked_devices_;
};

#endif
