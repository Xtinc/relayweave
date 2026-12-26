#include "peer_identity.h"
#include <openssl/ssl.h>
#include <openssl/x509v3.h>
#include <algorithm>
#include <memory>

namespace
{
bool alphanumeric(char c)
{
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
}

PeerRole parse_role(std::string_view role)
{
    if (role == "consumer")
        return PeerRole::Consumer;
    if (role == "producer")
        return PeerRole::Producer;
    if (role == "agent")
        return PeerRole::Agent;
    if (role == "dashboard")
        return PeerRole::Dashboard;
    throw std::invalid_argument("Unknown certificate role");
}

std::string fingerprint(X509 *certificate)
{
    unsigned char bytes[EVP_MAX_MD_SIZE];
    unsigned int size = 0;
    if (!X509_digest(certificate, EVP_sha256(), bytes, &size))
        throw std::runtime_error("Cannot fingerprint certificate");
    return encode_hex({bytes, size});
}

std::chrono::system_clock::time_point expires_at(X509 *certificate)
{
    using namespace std::chrono;
    std::tm end{};
    if (!ASN1_TIME_to_tm(X509_get0_notAfter(certificate), &end))
        throw std::invalid_argument("Invalid certificate expiration");
    auto expiry = sys_days(year(end.tm_year + 1900) / (end.tm_mon + 1) / end.tm_mday) +
                  hours(end.tm_hour) + minutes(end.tm_min) + seconds(end.tm_sec);
    if (expiry > floor<seconds>(system_clock::time_point::max()))
        throw std::invalid_argument("Certificate expiration out of range");
    return expiry;
}
}

bool valid_device_id(std::string_view id)
{
    return !id.empty() && id.size() <= 64 && alphanumeric(id.front()) &&
           std::ranges::all_of(id.substr(1), [](char c) { return alphanumeric(c) || c == '-' || c == '_' || c == '.'; });
}

PeerIdentity peer_identity(SSL *ssl)
{
    auto *cert = SSL_get0_peer_certificate(ssl);
    if (!cert || SSL_get_verify_result(ssl) != X509_V_OK)
        throw std::runtime_error("Missing or unverified peer certificate");
    return certificate_identity(cert);
}

PeerIdentity certificate_identity(X509 *cert)
{
    std::unique_ptr<GENERAL_NAMES, decltype(&GENERAL_NAMES_free)> names(
        static_cast<GENERAL_NAMES *>(X509_get_ext_d2i(cert, NID_subject_alt_name, nullptr, nullptr)), GENERAL_NAMES_free);
    auto *name = names && sk_GENERAL_NAME_num(names.get()) == 1 ? sk_GENERAL_NAME_value(names.get(), 0) : nullptr;
    if (!name || name->type != GEN_URI)
        throw std::invalid_argument("Expected a single device SAN URI");
    const auto *value = name->d.uniformResourceIdentifier;
    std::string_view uri(reinterpret_cast<const char *>(ASN1_STRING_get0_data(value)), ASN1_STRING_length(value));
    constexpr std::string_view prefix = "urn:relayweave:";
    if (!uri.starts_with(prefix))
        throw std::invalid_argument("Invalid device SAN URI");
    uri.remove_prefix(prefix.size());
    const auto colon = uri.find(':');
    if (colon == uri.npos || !valid_device_id(uri.substr(colon + 1)))
        throw std::invalid_argument("Invalid device ID");
    return {parse_role(uri.substr(0, colon)), std::string(uri.substr(colon + 1)), fingerprint(cert), expires_at(cert)};
}

std::unordered_set<std::string> consumer_services(const njson &root)
{
    std::unordered_set<std::string> result;
    if (auto it = root.find("consumer_services"); it != root.end())
    {
        for (const auto &entry : it->get_ref<const njson::array_t &>())
        {
            const auto &name = entry.get_ref<const std::string &>();
            if (config::check_illegal_service_name(name) || !result.insert(name).second)
                throw std::invalid_argument("Invalid or duplicate consumer service");
        }
    }
    return result;
}

bool PeerIdentity::can_consume(const std::string &service, RelayProtocol protocol,
                               const std::unordered_set<std::string> &allowed) const
{
    return role == PeerRole::Agent ||
           (role == PeerRole::Consumer && is_encrypted(protocol) && allowed.contains(service));
}

Revocations::Revocations(const std::filesystem::path &path)
{
    if (path.empty())
        return;
    const auto root = config::load_json(path);
    config::reject_unknown_fields(root, {"version", "disabled_ids", "revoked_fingerprints"}, "revocations");
    version_ = config::require_unsigned(root, "version", true);
    for (const auto &entry : root.at("disabled_ids").get_ref<const njson::array_t &>())
    {
        const auto &id = entry.get_ref<const std::string &>();
        if (!valid_device_id(id))
            throw std::invalid_argument("Invalid disabled device ID");
        ids_.insert(id);
    }
    for (const auto &entry : root.at("revoked_fingerprints").get_ref<const njson::array_t &>())
    {
        const auto &digest = entry.get_ref<const std::string &>();
        if (digest.size() != 64 || digest.find_first_not_of("0123456789abcdef") != digest.npos)
            throw std::invalid_argument("Expected lowercase SHA-256 fingerprint");
        fingerprints_.insert(digest);
    }
}

void Revocations::reload(const std::filesystem::path &path)
{
    Revocations next(path);
    if (next.version_ < version_ ||
        (next.version_ == version_ && (next.ids_ != ids_ || next.fingerprints_ != fingerprints_)))
        throw std::invalid_argument("Revocation changes require a newer version");
    *this = std::move(next);
}

bool Revocations::denied(const PeerIdentity &peer) const
{
    return peer.expires_at <= std::chrono::system_clock::now() || ids_.contains(peer.id) ||
           fingerprints_.contains(peer.fingerprint);
}
