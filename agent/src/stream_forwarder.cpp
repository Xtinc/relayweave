#include "stream_forwarder.h"
#include "stream_session.h"

using tcp = asio::ip::tcp;

StreamForwarder::StreamForward::StreamForward(asio::any_io_executor executor, const AgentForwardConfig &config)
    : acceptor(std::move(executor)), config(config)
{
}

StreamForwarder::StreamForwarder(RelayAgent &agent, asio::any_io_executor executor, asio::ssl::context &identity,
                                 const AgentConfig &config, std::shared_ptr<const Revocations> policy)
    : Forwarder(agent, std::move(executor), config, stream_capacity, std::move(policy))
{
    configure(identity, false, tls_context_, stream_forwards_);
}

std::shared_ptr<AgentSession> StreamForwarder::make_producer(AgentSession::Start start)
{
    return std::make_shared<StreamSession>(*this, std::move(start));
}

void StreamForwarder::start()
{
    running_ = true;
    for (auto &forward : stream_forwards_)
    {
        const tcp::endpoint endpoint(asio::ip::make_address(forward.config.listen_address), forward.config.listen_port);
        forward.acceptor.open(endpoint.protocol());
        forward.acceptor.set_option(asio::socket_base::reuse_address(true));
        forward.acceptor.bind(endpoint);
        forward.acceptor.listen();
    }

    for (auto &forward : stream_forwards_)
    {
        const auto &config = forward.config;
        PROXY_INFO_PRINT("Forward listening %s %s:%u -> service=%s",
                         relay_protocol_name(config.protocol).data(), config.listen_address.c_str(),
                         static_cast<unsigned int>(config.listen_port), config.service.c_str());
        spawn_task(accept_stream(forward), "Local stream accept loop");
    }
}

void StreamForwarder::close_listeners()
{
    for (auto &forward : stream_forwards_)
    {
        asio::error_code ignored;
        forward.acceptor.close(ignored);
    }
}

asio::awaitable<void> StreamForwarder::accept_stream(StreamForward &forward)
{
    const ServiceKey service{forward.config.service, forward.config.protocol};
    for (;;)
    {
        auto [error, socket] = co_await forward.acceptor.async_accept(use_nothrow_awaitable);
        if (!running_)
        {
            co_return;
        }
        if (error)
        {
            PROXY_ERROR_PRINT("Forward accept failed %s service=%s listen=%s:%u reason=%s",
                              relay_protocol_name(forward.config.protocol).data(), forward.config.service.c_str(),
                              forward.config.listen_address.c_str(),
                              static_cast<unsigned int>(forward.config.listen_port), error.message().c_str());
            continue;
        }

        try
        {
            auto start = prepare_consumer(service, forward.config.peer_id);
            if (!start)
            {
                continue;
            }
            auto relay = std::make_shared<StreamSession>(*this, std::move(*start), std::move(socket));
            start_relay(std::move(relay), forward.config.path);
        }
        catch (const std::exception &error)
        {
            PROXY_ERROR_PRINT("TCP consumer failed service=%s reason=%s", service.service.c_str(), error.what());
        }
    }
}
