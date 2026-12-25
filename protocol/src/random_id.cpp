#include "random_id.h"
#include <openssl/rand.h>
#include <stdexcept>

std::uint64_t generate_random_id()
{
    std::uint64_t value;
    do
    {
        if (RAND_bytes(reinterpret_cast<unsigned char *>(&value), static_cast<int>(sizeof(value))) != 1)
        {
            throw std::runtime_error("OpenSSL failed to generate relay ID");
        }
    } while (value == 0);
    return value;
}
