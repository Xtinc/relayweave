#include "node_connection.h"
#include "agent_config.h"
#include "agent_control.h"
#include "xfr_channel.h"
#include <algorithm>

NodeConnection::NodeConnection(asio::any_io_executor executor, asio::ssl::context &ssl_context,
                               const AgentConfig &config)
    : executor_(std::move(executor)), ssl_context_(ssl_context), config_(config),
      id_(config.host + ":" + std::to_string(config.port)), resolver_(executor_), socket_(executor_), retry_(executor_)
{
}

void NodeConnection::start(AgentControl &control)
{
    asio::co_spawn(executor_, run(control), asio::detached);
}

asio::awaitable<void> NodeConnection::run(AgentControl &control)
{
    try
    {
        auto reconnect_delay = config_.reconnect_initial_delay;
        while (running_)
        {
            std::string failure;
            const char *stage = "resolve control endpoint";
            try
            {
                PROXY_DEBUG_PRINT("Control connecting -> %s:%u", config_.host.c_str(),
                                  static_cast<unsigned int>(config_.port));
                auto endpoints = co_await resolver_.async_resolve(
                    config_.host, std::to_string(config_.port),
                    asio::cancel_after(config_.connect_timeout, asio::use_awaitable));
                if (!running_)
                {
                    throw asio::system_error(asio::error::operation_aborted);
                }
                stage = "connect control endpoint";
                const auto endpoint = co_await connect_relay(
                    socket_, endpoints, config_.connect_timeout);
                if (!running_)
                {
                    throw asio::system_error(asio::error::operation_aborted);
                }

                PROXY_DEBUG_PRINT("Control TCP connected -> %s", socket_peer(endpoint).c_str());
                stage = "start control TLS channel";
                channel_ = std::make_shared<TLSChannel>(std::move(socket_), ssl_context_, TLSChannelRole::C,
                                                        config_.channel);
                co_await channel_->start(config_.host, config_.server_name);
                stage = "identify server node";
                channel_->send(CtrlMessage{CtrlCommand::ServerIdentify, njson::object()});
                {
                    auto identified = co_await channel_->async_receive(config_.channel.handshake_timeout);
                    if (!running_)
                    {
                        throw asio::system_error(asio::error::operation_aborted);
                    }
                    if (identified.type() != CtrlCommand::ServerIdentified)
                    {
                        throw std::invalid_argument("Expected server.identified");
                    }

                    const auto &reply = config::message_params(identified);
                    const auto identified_node = config::required_string(reply, "node_id", "server.identified");
                    address_ = NodeAddress::from_params(reply, "server.identified").address_for(config_.network_label);
                    stage = "sync revocations";
                    if (generation_ == UINT64_MAX)
                    {
                        throw std::overflow_error("control generation exhausted");
                    }
                    ++generation_;
                    co_await control.apply_revocations(reply.at("revocations"));
                    if (!running_)
                    {
                        throw asio::system_error(asio::error::operation_aborted);
                    }
                    node_id_ = identified_node;
                }
                connected_ = true;
                reconnect_delay = config_.reconnect_initial_delay;
                control.connection_ready();
                PROXY_INFO_PRINT("Control [+] node=%s peer=%s", node_id_.c_str(), id_.c_str());

                stage = "receive control message";
                for (;;)
                {
                    auto message = co_await channel_->async_receive();
                    if (!running_)
                    {
                        break;
                    }
                    const auto command = message.type();
                    if (command == CtrlCommand::RevocationSnapshot)
                    {
                        co_await control.apply_revocations(config::message_params(message).at("policy"));
                    }
                    else
                    {
                        control.handle_control_message(command, std::move(message));
                    }
                }
            }
            catch (const asio::system_error &exception)
            {
                if (exception.code() != asio::experimental::error::channel_cancelled &&
                    exception.code() != asio::experimental::error::channel_closed)
                {
                    failure = std::string(stage) + " failed: " + exception.what();
                }
            }
            catch (...)
            {
                failure = std::string(stage) + " failed: " + exception_description(std::current_exception());
            }

            if (connected_)
            {
                PROXY_INFO_PRINT("Control [x] node=%s peer=%s reason=%s", node_id_.c_str(), id_.c_str(),
                                 !running_         ? "connection stopping"
                                 : failure.empty() ? "channel closed"
                                                   : "error");
                connected_ = false;
                if (running_)
                {
                    control.connection_closed();
                }
            }

            if (channel_)
            {
                channel_->disconnect();
                channel_.reset();
            }

            if (!running_)
            {
                break;
            }

            if (!failure.empty())
            {
                PROXY_ERROR_PRINT("Control failed node=%s peer=%s reason=%s retry=%lldms", node_id_.c_str(),
                                  id_.c_str(), failure.c_str(),
                                  static_cast<long long>(
                                      std::chrono::duration_cast<std::chrono::milliseconds>(reconnect_delay).count()));
            }
            else
            {
                PROXY_DEBUG_PRINT("Control retry node=%s peer=%s delay=%lldms", node_id_.c_str(), id_.c_str(),
                                  static_cast<long long>(
                                      std::chrono::duration_cast<std::chrono::milliseconds>(reconnect_delay).count()));
            }

            retry_.expires_after(reconnect_delay);
            const auto [error] = co_await retry_.async_wait(use_nothrow_awaitable);
            if (error)
            {
                break;
            }

            reconnect_delay = std::min(reconnect_delay * 2, config_.reconnect_max_delay);
        }
    }
    catch (...)
    {
        if (running_)
        {
            control.connection_closed();
        }
        PROXY_ERROR_PRINT("Control stopped reason=%s", exception_description(std::current_exception()).c_str());
    }
    connected_ = false;
    running_ = false;
    channel_.reset();
}

void NodeConnection::stop()
{
    running_ = false;
    resolver_.cancel();
    asio::error_code ignored;
    socket_.close(ignored);
    retry_.cancel();
    if (channel_)
    {
        channel_->disconnect();
    }
}

void NodeConnection::send(CtrlMessage message) const
{
    channel_->send(std::move(message));
}

bool NodeConnection::ready() const noexcept
{
    return running_ && connected_;
}

const std::string &NodeConnection::node_id() const noexcept
{
    return node_id_;
}

ServerRoute NodeConnection::route(std::string node) const
{
    return ServerRoute{channel_, std::move(node), generation_};
}
