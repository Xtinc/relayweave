#ifndef RELAYWEAVE_RANDOM_ID_H
#define RELAYWEAVE_RANDOM_ID_H

#include <cstdint>

/**
 * @brief Generate a nonzero cryptographic ID; throw if OpenSSL random generation fails.
 * @return Cryptographically generated nonzero 64-bit value; uniqueness is checked by the caller where
 * required.
 * @throws std::runtime_error If OpenSSL cannot produce random bytes.
 */
std::uint64_t generate_random_id();

#endif
