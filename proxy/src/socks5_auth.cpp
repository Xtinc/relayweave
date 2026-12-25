#include "socks5_auth.h"
#include "message.h"
#include <algorithm>
#include <fstream>
#include <openssl/crypto.h>
#include <openssl/sha.h>
#include <unordered_set>

Socks5Auth::Socks5Auth(std::filesystem::path file) : file_(std::move(file))
{
    using namespace config;
    // Parser diagnostics and unrecognized field names can contain credential material.
    std::ifstream input(file_);
    if (!input)
    {
        throw std::runtime_error("Cannot open SOCKS5 account file");
    }
    const auto root = njson::parse(input, nullptr, false);
    if (root.is_discarded())
    {
        throw std::runtime_error("Invalid JSON in SOCKS5 account file");
    }
    const auto users = root.find("users");
    if (root.size() != 1 || users == root.end() || !users->is_array())
    {
        throw std::runtime_error("SOCKS5 account file must contain only a users array");
    }

    std::unordered_set<std::string> names;
    for (const auto &account : *users)
    {
        const auto name = required_string(account, "username", "socks5 user");
        if (name.size() > 255 || std::ranges::any_of(name, [](unsigned char ch) { return ch < 0x21 || ch > 0x7e; }))
        {
            throw std::runtime_error("SOCKS5 username must contain 1-255 visible ASCII characters without spaces");
        }
        if (!names.insert(name).second)
        {
            throw std::runtime_error("Duplicate SOCKS5 username");
        }
        const auto hex = required_string(account, "password_sha256", "socks5 user");
        const auto enabled = account.find("enabled");
        if (account.size() != (enabled == account.end() ? 2 : 3))
        {
            throw std::runtime_error("Unknown SOCKS5 user field");
        }
        Digest digest;
        std::size_t size;
        if (hex.size() != 2 * digest.size() ||
            OPENSSL_hexstr2buf_ex(digest.data(), digest.size(), &size, hex.c_str(), '\0') != 1 || size != digest.size())
        {
            throw std::runtime_error("socks5 user.password_sha256 must contain 64 hexadecimal digits");
        }
        if (enabled != account.end() && !enabled->is_boolean())
        {
            throw std::runtime_error("socks5 user.enabled must be a boolean");
        }
        if (enabled == account.end() || enabled->get<bool>())
        {
            accounts_.emplace(name, digest);
        }
    }
}

bool Socks5Auth::verify(const std::string &username, std::string_view password) const
{
    // Device passwords are high-entropy random tokens, never human-chosen passwords.
    Digest digest;
    const auto found = accounts_.find(username);
    return SHA256(reinterpret_cast<const unsigned char *>(password.data()), password.size(), digest.data()) &&
           found != accounts_.end() && CRYPTO_memcmp(digest.data(), found->second.data(), digest.size()) == 0;
}

bool Socks5Auth::unchanged(const std::string &username, const Socks5Auth &replacement) const
{
    const auto found = replacement.accounts_.find(username);
    const auto current = accounts_.find(username);
    return found != replacement.accounts_.end() && current != accounts_.end() && found->second == current->second;
}
