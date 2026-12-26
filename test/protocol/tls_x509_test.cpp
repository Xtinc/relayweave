#include "tls_channel.h"
#include "tls_credentials.h"
#include <openssl/x509v3.h>
#include <iostream>
#include <memory>
#include <stdexcept>

namespace
{
using Connection = std::unique_ptr<SSL, decltype(&SSL_free)>;

void require(bool condition, const char *reason)
{
    if (!condition)
    {
        throw std::runtime_error(reason);
    }
}

void reject_invalid_identities()
{
    for (const auto *san : {"", "DNS:example.org", "URI:urn:relayweave:admin:test",
                            "URI:urn:relayweave:consumer:", "URI:urn:relayweave:producer:id/extra",
                            "URI:urn:relayweave:agent:a,URI:urn:relayweave:agent:b"})
    {
        std::unique_ptr<X509, decltype(&X509_free)> cert(X509_new(), X509_free);
        if (*san)
        {
            std::unique_ptr<X509_EXTENSION, decltype(&X509_EXTENSION_free)> extension(
                X509V3_EXT_conf_nid(nullptr, nullptr, NID_subject_alt_name, san), X509_EXTENSION_free);
            require(extension && X509_add_ext(cert.get(), extension.get(), -1), "Cannot prepare invalid SAN");
        }
        try
        {
            certificate_identity(cert.get());
        }
        catch (const std::invalid_argument &)
        {
            continue;
        }
        throw std::runtime_error("Invalid SAN was accepted");
    }
}

/** @brief Exercise the production verifier with independent peers over a bounded memory BIO pair. */
void handshake(RelayProtocol protocol, const std::string &client_name, const std::string &server_name, bool reject)
{
    const bool dtls = protocol == RelayProtocol::Dtls;
    auto client_context = client_name.empty() ? asio::ssl::context(SSL_CTX_new(dtls ? DTLS_method() : TLS_method()))
                                             : test_tls::business(client_name, protocol);
    auto server_context = test_tls::business(server_name, protocol);
    if (!dtls)
    {
        require(SSL_CTX_get_num_tickets(server_context.native_handle()) == 0 &&
                    SSL_CTX_get_max_early_data(server_context.native_handle()) == 0,
                "Business TLS enabled tickets or early data");
    }
    Connection client(SSL_new(client_context.native_handle()), SSL_free);
    Connection server(SSL_new(server_context.native_handle()), SSL_free);
    require(client && server, "Cannot create TLS peers");
    BIO *left = nullptr;
    BIO *right = nullptr;
    if (dtls)
    {
        require(BIO_new_bio_dgram_pair(&left, 65536, &right, 65536) == 1, "Cannot create datagram pair");
        for (auto *peer : {client.get(), server.get()})
        {
            SSL_set_options(peer, SSL_OP_NO_QUERY_MTU);
            require(SSL_set_mtu(peer, 1400) > 0, "Cannot set DTLS test MTU");
        }
    }
    else
    {
        require(BIO_new_bio_pair(&left, 0, &right, 0) == 1, "Cannot create BIO pair");
    }
    SSL_set_bio(client.get(), left, left);
    SSL_set_bio(server.get(), right, right);
    SSL_set_connect_state(client.get());
    SSL_set_accept_state(server.get());
    bool failed = false;
    for (unsigned step = 0; step < 100 && !failed; ++step)
    {
        for (auto *peer : {client.get(), server.get()})
        {
            const auto result = SSL_do_handshake(peer);
            if (result != 1)
            {
                const auto error = SSL_get_error(peer, result);
                if (error != SSL_ERROR_WANT_READ && error != SSL_ERROR_WANT_WRITE)
                {
                    failed = true;
                    break;
                }
            }
        }
        if (SSL_is_init_finished(client.get()) && SSL_is_init_finished(server.get()))
        {
            break;
        }
    }
    require(failed == reject, "X.509 authentication result differs from expected");
    if (!reject)
    {
        require(SSL_is_init_finished(client.get()) && SSL_is_init_finished(server.get()), "X.509 handshake stalled");
        require(SSL_version(client.get()) == (dtls ? DTLS1_2_VERSION : TLS1_3_VERSION), "X.509 negotiated a different TLS version");
        const auto server_id = peer_identity(client.get());
        const auto client_id = peer_identity(server.get());
        require(server_id.id == "test-producer" && server_id.can_produce() &&
                    client_id.id == "test-consumer" && client_id.role == PeerRole::Consumer &&
                    server_id.fingerprint != client_id.fingerprint, "Unexpected certificate identity");
        require(SSL_get_negotiated_group(client.get()) != 0,
                "TLS did not negotiate an ephemeral key exchange group");
    }
}
}

int main()
{
    try
    {
        reject_invalid_identities();
        for (auto protocol : {RelayProtocol::Tls, RelayProtocol::Dtls})
        {
            handshake(protocol, "consumer", "producer", false);
            handshake(protocol, "consumer", "server", true);
            handshake(protocol, "server", "producer", true);
            handshake(protocol, "", "producer", true);
            handshake(protocol, "consumer", "consumer", true);
        }
        asio::ssl::context incomplete(asio::ssl::context::tls);
        for (bool with_certificate : {false, true})
        {
            if (with_certificate)
                incomplete.use_certificate_chain_file((test_data::directory() / "tls_channel_test_client.pem").string());
            try
            {
                make_business_context(incomplete, test_tls::client_ca, RelayProtocol::Tls);
            }
            catch (const std::runtime_error &)
            {
                continue;
            }
            throw std::runtime_error("Business credentials without a private key were accepted");
        }
        std::cout << "[PASS] Mutual TLS 1.3 and DTLS 1.2 X.509, wrong/missing keys, EKU rejection\n";
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
