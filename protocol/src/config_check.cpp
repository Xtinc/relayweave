#include "config_check.h"
#include <algorithm>
#include <iostream>
#include <memory>
#include <optional>
#include <openssl/x509v3.h>
#include <sstream>
#ifndef _WIN32
#include <unistd.h>
#endif

ConfigCommand parse_config_command(int argc, char *argv[], std::string_view component, std::string_view version)
{
    const std::string_view option = argc > 1 ? argv[1] : "";
    if (argc == 2 && option == "--version")
    {
        std::cout << "RelayWeave " << component << " " << version << '\n';
        return {};
    }
    const bool cluster = component == "Node" && option == "--check-cluster-config";
    if (argc == 3 && (option == "--check-config" || cluster))
    {
        return {argv[2], true, cluster};
    }
    if (argc == 2 && !option.starts_with("-"))
    {
        return {argv[1]};
    }
    std::cerr << "Usage: " << (argc ? argv[0] : "relayweave") << " [--check-config"
              << (component == "Node" ? "|--check-cluster-config" : "") << "] FILE\n";
    return {.status = argc == 2 && (option == "-h" || option == "--help") ? 0 : 2};
}

void config::ListenerSet::add(const std::string &address, std::uint16_t port, std::string_view field, bool ipv4_only)
{
    asio::error_code error;
    const auto ip = asio::ip::make_address(address, error);
    if (error || (ipv4_only && !ip.is_v4()))
    {
        throw std::invalid_argument(std::string(field) + (ipv4_only ? " requires numeric IPv4" : " requires numeric IP"));
    }
    auto &addresses = bindings_[{ip.is_v6(), port}];
    if ((!addresses.empty() && (ip.is_unspecified() || addresses.begin()->is_unspecified())) ||
        !addresses.insert(ip).second)
    {
        throw std::invalid_argument(std::string(field) + " overlaps another listener on port " + std::to_string(port));
    }
}

namespace
{
int remaining_days(X509 *cert)
{
    int days = 0;
    if (!ASN1_TIME_diff(&days, nullptr, nullptr, X509_get0_notAfter(cert)))
    {
        throw std::invalid_argument("Invalid certificate expiration");
    }
    return days;
}

int check_bundle(X509_STORE *store, const std::string &name, X509_STORE *peers = nullptr)
{
    auto *objects = X509_STORE_get0_objects(store);
    std::optional<int> earliest;
    for (int i = 0; i < sk_X509_OBJECT_num(objects); ++i)
    {
        auto *object = sk_X509_OBJECT_value(objects, i);
        auto *ca = X509_OBJECT_get0_X509(object);
        if (!ca || X509_check_ca(ca) <= 0)
        {
            continue;
        }
        if (peers && X509_OBJECT_retrieve_match(X509_STORE_get0_objects(peers), object))
        {
            throw std::invalid_argument("Server and Client CAs must be distinct: ca_file and " + name);
        }
        if (X509_cmp_current_time(X509_get0_notBefore(ca)) < 0 && X509_cmp_current_time(X509_get0_notAfter(ca)) > 0)
        {
            const int days = remaining_days(ca);
            earliest = earliest ? std::min(*earliest, days) : days;
        }
    }
    if (!earliest)
    {
        throw std::invalid_argument(name + " contains no currently valid CA certificate");
    }
    return *earliest;
}
}

std::string check_credentials(asio::ssl::context &context, const std::filesystem::path &issuer_file,
                              const std::filesystem::path &policy, bool cache, const PeerIdentity *device, bool checking)
{
    auto *ctx = context.native_handle();
    auto *leaf = SSL_CTX_get0_certificate(ctx);
    const auto issuer = device ? "business_ca_file" : "server_ca_file";
    auto *peers = SSL_CTX_get_cert_store(ctx);
    const int peer_days = check_bundle(peers, "ca_file");
    asio::ssl::context signing(asio::ssl::context::tls);
    signing.load_verify_file(issuer_file.string());
    auto *store = SSL_CTX_get_cert_store(signing.native_handle());
    const int issuer_days = check_bundle(store, issuer, peers);
    if (X509_check_ca(leaf))
    {
        throw std::invalid_argument("A CA certificate cannot be used as a leaf");
    }
    STACK_OF(X509) *chain = nullptr;
    if (!SSL_CTX_get0_chain_certs(ctx, &chain))
    {
        throw std::runtime_error("Cannot read local certificate chain");
    }
    const auto verify = [&](int purpose) {
        std::unique_ptr<X509_STORE_CTX, decltype(&X509_STORE_CTX_free)> check(X509_STORE_CTX_new(), X509_STORE_CTX_free);
        if (!check || !X509_STORE_CTX_init(check.get(), store, leaf, chain) ||
            !X509_STORE_CTX_set_purpose(check.get(), purpose))
        {
            throw std::runtime_error("Cannot initialize local certificate verification");
        }
        if (X509_verify_cert(check.get()) != 1)
        {
            const auto error = X509_STORE_CTX_get_error(check.get());
            std::string message = std::string(issuer) + ": " + X509_verify_cert_error_string(error);
            if (error == X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY || error == X509_V_ERR_SELF_SIGNED_CERT_IN_CHAIN)
            {
                message += device ? ". Check for swapped CAs: Agent expects Client CA in business_ca_file and Server CA in ca_file"
                                  : ". Check for swapped CAs: Node expects Server CA in server_ca_file and Client CA in ca_file";
            }
            throw std::invalid_argument(message);
        }
    };
    verify(X509_PURPOSE_SSL_CLIENT);
    if (!device || device->can_produce())
    {
        verify(X509_PURPOSE_SSL_SERVER);
    }
    if (!device)
    {
        std::unique_ptr<GENERAL_NAMES, decltype(&GENERAL_NAMES_free)> names(
            static_cast<GENERAL_NAMES *>(X509_get_ext_d2i(leaf, NID_subject_alt_name, nullptr, nullptr)),
            GENERAL_NAMES_free);
        bool address = false;
        for (int i = 0; names && i < sk_GENERAL_NAME_num(names.get()); ++i)
        {
            const int type = sk_GENERAL_NAME_value(names.get(), i)->type;
            address = address || type == GEN_IPADD || type == GEN_DNS;
        }
        if (!address)
        {
            throw std::invalid_argument("Node certificate requires an IP or DNS SAN for its TLS endpoint");
        }
    }
    const int days = remaining_days(leaf);
    if (checking)
    {
        const Revocations revocations(policy, cache);
#ifndef _WIN32
        if (access(policy.parent_path().c_str(), W_OK | X_OK) != 0)
        {
            std::cerr << "Warning: current user may not be able to update " << policy << '\n';
        }
#endif
        std::ostringstream summary;
        summary << "leaf_days=" << days << " ca_file_days=" << peer_days << " " << issuer << "_days=" << issuer_days
                << " revocations=" << (cache ? "cache" : "file") << " version=" << revocations.version();
        return summary.str();
    }
    if (std::min({days, peer_days, issuer_days}) <= 30)
    {
        PROXY_INFO_PRINT("Certificate expiry warning leaf_days=%d ca_file_days=%d %s_days=%d",
                         days, peer_days, issuer, issuer_days);
    }
    return {};
}
