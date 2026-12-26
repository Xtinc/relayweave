#ifndef RELAYWEAVE_PEER_IDENTITY_H
#define RELAYWEAVE_PEER_IDENTITY_H

#include "message.h"
#include <openssl/types.h>
#include <chrono>
#include <unordered_set>

enum class PeerRole { Consumer, Producer, Agent, Dashboard };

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
    /**
     * @brief Authorize a service on the control or business endpoint.
     * @param service Exact registered service name.
     * @param protocol Requested service transport.
     * @param allowed Local allowlist for restricted Consumers.
     * @return True for a full Agent or an allowed encrypted Consumer request.
     */
    bool can_consume(const std::string &service, RelayProtocol protocol,
                     const std::unordered_set<std::string> &allowed) const;
};

/**
 * @brief Validate the ASCII device name shared by SANs, configuration and status reports.
 * @param id Candidate device name.
 * @return True for a valid ID of 1 to 64 bytes.
 */
bool valid_device_id(std::string_view id);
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
/**
 * @brief Parse the shared Node and Producer access policy.
 * @param root Root configuration object.
 * @return Unique service names, empty when omitted.
 */
std::unordered_set<std::string> consumer_services(const njson &root);

/** @brief Own the current deny lists on the executor managing the authenticated sessions. */
class Revocations
{
  public:
    /**
     * @brief Load an initial policy before accepting connections.
     * @param path Required policy file in deployed configurations, empty for an in-memory setup.
     */
    explicit Revocations(const std::filesystem::path &path);
    /**
     * @brief Replace the policy only after validating the new snapshot and its revision.
     * @param path Policy file to read on the owning executor.
     */
    void reload(const std::filesystem::path &path);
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
    std::uint64_t version_ = 0;
    std::unordered_set<std::string> ids_;
    std::unordered_set<std::string> fingerprints_;
};

#endif
