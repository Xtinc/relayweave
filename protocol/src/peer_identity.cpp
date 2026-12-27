#include "peer_identity.h"
#include "random_id.h"
#include <algorithm>
#include <fstream>
#include <limits>
#include <memory>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

namespace
{
void check_capacity(std::size_t size)
{
    if (size > max_revocations)
        throw std::invalid_argument("Revocation list exceeds " + std::to_string(max_revocations) + " entries");
}

void check_entry(const std::string &value, bool device_id)
{
    if (device_id)
    {
        if (!valid_device_id(value))
            throw std::invalid_argument("Invalid disabled device ID");
    }
    else if (!valid_fingerprint(value))
        throw std::invalid_argument("Expected lowercase SHA-256 fingerprint");
}

void save_policy(const njson &policy, const std::filesystem::path &path)
{
    if (path.empty())
        return;
    auto temp = path;
    temp += "." + std::to_string(generate_random_id()) + ".tmp";
    try
    {
        std::ofstream file;
        file.exceptions(std::ios::failbit | std::ios::badbit);
        file.open(temp);
        file << policy.dump(2) << '\n';
        file.close();
        std::filesystem::rename(temp, path);
    }
    catch (...)
    {
        std::error_code ignored;
        std::filesystem::remove(temp, ignored);
        throw std::ios_base::failure("Could not persist revocation list");
    }
}

bool alphanumeric(char c)
{
    return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
}

constexpr const char *role_names[] = {"consumer", "producer", "agent", "dashboard"};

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

const char *peer_role_name(PeerRole role)
{
    return role_names[static_cast<std::size_t>(role)];
}

PeerRole parse_peer_role(std::string_view name)
{
    const auto role = std::ranges::find(role_names, name);
    if (role == std::end(role_names))
    {
        throw std::invalid_argument("Unknown certificate role");
    }
    return static_cast<PeerRole>(role - role_names);
}

bool valid_device_id(std::string_view id)
{
    return !id.empty() && id.size() <= 64 && alphanumeric(id.front()) &&
           std::ranges::all_of(id.substr(1), [](char c) { return alphanumeric(c) || c == '-' || c == '_' || c == '.'; });
}

bool valid_fingerprint(std::string_view digest)
{
    return digest.size() == 64 && digest.find_first_not_of("0123456789abcdef") == digest.npos;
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
    return {parse_peer_role(uri.substr(0, colon)), std::string(uri.substr(colon + 1)), fingerprint(cert), expires_at(cert)};
}

Revocations::Revocations(const std::filesystem::path &path, bool cache)
{
    if (path.empty())
        return;
    if (cache && !std::filesystem::exists(path))
    {
        version_ = 0; // A new Consumer cache must accept the first snapshot, including version 1.
        return;
    }

    auto root = config::load_json(path);
    // Labels are Master-local metadata. Replicated snapshots retain the original schema.
    if (auto devices = root.find("revoked_devices"); devices != root.end())
    {
        devices->get_to(revoked_devices_);
        root.erase(devices);
    }
    parse(root);
    for (const auto &[digest, id] : revoked_devices_)
        if (!fingerprints_.contains(digest) || !valid_device_id(id))
            throw std::invalid_argument("Invalid device mapping for revoked certificate");
}

void Revocations::parse(const njson &root)
{
    config::reject_unknown_fields(root, {"version", "disabled_ids", "revoked_fingerprints"}, "revocations");
    version_ = config::require_unsigned(root, "version", true);
    const auto &ids = root.at("disabled_ids").get_ref<const njson::array_t &>();
    const auto &fingerprints = root.at("revoked_fingerprints").get_ref<const njson::array_t &>();
    check_capacity(ids.size() + fingerprints.size());
    const auto load = [&](const njson::array_t &entries, bool device_id) {
        auto &items = device_id ? ids_ : fingerprints_;
        for (const auto &entry : entries)
        {
            const auto &value = entry.get_ref<const std::string &>();
            check_entry(value, device_id);
            if (!items.insert(value).second)
                throw std::invalid_argument(device_id ? "Duplicate disabled device ID" : "Duplicate revoked fingerprint");
        }
    };
    load(ids, true);
    load(fingerprints, false);
}

njson Revocations::snapshot() const
{
    return njson{{"version", version_}, {"disabled_ids", ids_}, {"revoked_fingerprints", fingerprints_}};
}

njson Revocations::management_snapshot() const
{
    auto policy = snapshot();
    if (!revoked_devices_.empty())
        policy["revoked_devices"] = revoked_devices_;
    return policy;
}

bool Revocations::apply(const njson &policy, const std::filesystem::path &path)
{
    Revocations next(std::filesystem::path{});
    next.parse(policy);
    if (next.version_ <= version_)
    {
        if (next.version_ == version_ && next.ids_ == ids_ && next.fingerprints_ == fingerprints_)
            return false;
        throw std::invalid_argument("Revocation changes require a newer version");
    }

    save_policy(policy, path);
    *this = std::move(next);
    PROXY_INFO_PRINT("Revocations applied version=%llu", static_cast<unsigned long long>(version_));
    return true;
}

njson Revocations::update(const njson &request, const std::filesystem::path &path, const PeerIdentity &admin)
{
    config::reject_unknown_fields(request, {"request_id", "version", "action", "value", "device_id"}, "revocation.update");
    if (config::require_unsigned(request, "version", true) != version_)
        throw std::invalid_argument("Stale version. Refresh and retry.");
    const auto action = config::required_string(request, "action", "revocation.update");
    const auto value = config::required_string(request, "value", "revocation.update");
    const bool device_id = action == "disable" || action == "enable";
    if (!device_id && action != "revoke" && action != "unrevoke")
        throw std::invalid_argument("Unknown revocation action");
    const bool adding = action == "disable" || action == "revoke";
    if (adding && value == (device_id ? admin.id : admin.fingerprint))
        throw std::invalid_argument("Cannot revoke the active Dashboard credential");

    check_entry(value, device_id);
    if (version_ == std::numeric_limits<std::uint64_t>::max())
        throw std::invalid_argument("Revocation version exhausted");

    auto next = *this;
    auto &items = device_id ? next.ids_ : next.fingerprints_;
    if (adding)
    {
        if (!items.insert(value).second)
            throw std::invalid_argument("Already listed");
        check_capacity(next.ids_.size() + next.fingerprints_.size());
    }
    else if (!items.erase(value))
        throw std::invalid_argument("Not listed");

    if (const auto device = request.find("device_id"); device != request.end())
    {
        const auto &id = device->get_ref<const std::string &>();
        if (action != "revoke" || !valid_device_id(id))
            throw std::invalid_argument("Expected a valid device ID for certificate revocation");
        next.revoked_devices_.emplace(value, id);
    }
    else if (action == "unrevoke")
        next.revoked_devices_.erase(value);

    ++next.version_;
    auto policy = next.management_snapshot();
    save_policy(policy, path);
    *this = std::move(next);
    PROXY_INFO_PRINT("Revocation admin=%s action=%s value=%s version=%llu", admin.id.c_str(), action.c_str(),
                     value.c_str(), static_cast<unsigned long long>(version_));
    return policy;
}

bool Revocations::denied(const PeerIdentity &peer) const
{
    return peer.expires_at <= std::chrono::system_clock::now() || ids_.contains(peer.id) ||
           fingerprints_.contains(peer.fingerprint);
}
