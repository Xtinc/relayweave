#ifndef RELAYWEAVE_SOCKS5_AUTH_H
#define RELAYWEAVE_SOCKS5_AUTH_H

#include <array>
#include <filesystem>
#include <string>
#include <string_view>
#include <unordered_map>

/** @brief An omitted file selects anonymous SOCKS5. An empty account list denies all access. */
class Socks5Auth
{
  public:
    Socks5Auth() = default;
    explicit Socks5Auth(std::filesystem::path file);
    const std::filesystem::path &file() const noexcept { return file_; }
    bool verify(const std::string &username, std::string_view password) const;
    /** @brief Keep a live session only if the enabled device has the same credential. */
    bool unchanged(const std::string &username, const Socks5Auth &replacement) const;

  private:
    using Digest = std::array<unsigned char, 32>;
    std::filesystem::path file_;
    std::unordered_map<std::string, Digest> accounts_;
};

#endif
