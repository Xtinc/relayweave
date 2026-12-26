#ifndef RELAYWEAVE_TEST_TLS_CREDENTIALS_H
#define RELAYWEAVE_TEST_TLS_CREDENTIALS_H

#include "test_data.h"
#include "tls_channel.h"

namespace test_tls
{
inline const auto client_ca = test_data::directory() / "tls_channel_test_client_ca.pem";
inline const auto server_ca = test_data::directory() / "tls_channel_test_ca.pem";

/**
 * @brief Load a test endpoint using the production control credential loader.
 * @param name Fixture file suffix identifying the local certificate and key.
 * @param ca Trust root for the remote endpoint.
 * @return A control context suitable for either endpoint role.
 */
inline asio::ssl::context endpoint(const std::string &name, const std::filesystem::path &ca = server_ca)
{
    const auto base = (test_data::directory() / ("tls_channel_test_" + name)).string();
    asio::ssl::context context(asio::ssl::context::tls);
    configure_control_tls(context, base + ".pem", base + ".key", ca);
    return context;
}

/**
 * @brief Build an encrypted relay endpoint and release its source context.
 * @param name Fixture file suffix for the local credential.
 * @param protocol TLS or DTLS transport.
 * @return Business context retaining its own credential references.
 */
inline asio::ssl::context business(const std::string &name, RelayProtocol protocol)
{
    auto source = endpoint(name);
    return make_business_context(source, client_ca, protocol);
}
} // namespace test_tls

#endif
