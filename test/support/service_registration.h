#ifndef RELAYWEAVE_TEST_SERVICE_REGISTRATION_H
#define RELAYWEAVE_TEST_SERVICE_REGISTRATION_H

#include "tls_channel.h"

namespace test_service
{
inline njson item(std::string_view name, std::string_view protocol)
{
    return njson{{"service", name}, {"protocol", protocol}};
}

inline CtrlMessage batch(std::uint64_t request, njson services)
{
    return CtrlMessage{CtrlCommand::ServiceRegister, njson{{"request_id", request}, {"services", std::move(services)}}};
}

inline asio::awaitable<void> register_one(TLSChannel &channel, std::uint64_t request, std::string_view name,
                                          std::string_view protocol)
{
    channel.send(batch(request, njson::array({item(name, protocol)})));
    const auto reply = co_await channel.async_receive(std::chrono::seconds(2));
    if (reply.type() != CtrlCommand::ServiceResult ||
        config::message_params(reply) != njson{{"request_id", request}, {"errors", njson::array()}})
        throw std::runtime_error("Failed to register " + std::string(name));
}
} // namespace test_service

#endif
