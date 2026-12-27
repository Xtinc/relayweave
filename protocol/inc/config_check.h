#ifndef RELAYWEAVE_CONFIG_CHECK_H
#define RELAYWEAVE_CONFIG_CHECK_H

#include "peer_identity.h"
#include <asio/ip/address.hpp>
#include <asio/ssl/context.hpp>
#include <map>
#include <set>

/** @brief Borrow the configuration argument, or provide the exit status for a completed command. */
struct ConfigCommand
{
    const char *path = nullptr;
    bool checking = false;
    bool cluster_only = false;
    int status = 0;
};

/**
 * @brief Handle common component options before loading any files.
 * @param argc Process argument count.
 * @param argv Process arguments, borrowed for the lifetime of the result.
 * @param component Component name for version output and Node-specific options.
 * @param version Build version.
 * @return A configuration command, or a null path after help, version or usage output.
 */
ConfigCommand parse_config_command(int argc, char *argv[], std::string_view component, std::string_view version);

namespace config
{
/** @brief Track numeric listener addresses for one transport while parsing a configuration. */
class ListenerSet
{
  public:
    /**
     * @brief Reject invalid addresses or overlapping bindings within the same IP family.
     * @param address Local address as written in the configuration.
     * @param port Validated port number.
     * @param field Configuration field used in diagnostics.
     * @param ipv4_only Whether the listener uses an IPv4-only socket.
     */
    void add(const std::string &address, std::uint16_t port, std::string_view field, bool ipv4_only = false);

  private:
    std::map<std::pair<bool, std::uint16_t>, std::set<asio::ip::address>> bindings_;
};
}

/**
 * @brief Verify local credentials and preflight policy without starting I/O or modifying files.
 * @param context Configured control context, borrowed synchronously.
 * @param issuer_file Local signing CA bundle, distinct from the control peer trust store.
 * @param policy Revocation file or implicit Consumer cache path.
 * @param cache Whether a missing cache is allowed.
 * @param device Null for Nodes, otherwise the local Agent identity.
 * @param checking Report remaining days instead of logging impending expiration.
 * @return Credential summary for preflight, otherwise an empty string.
 */
std::string check_credentials(asio::ssl::context &context, const std::filesystem::path &issuer_file,
                              const std::filesystem::path &policy, bool cache, const PeerIdentity *device, bool checking);

#endif
