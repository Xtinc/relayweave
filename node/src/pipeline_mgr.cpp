#include "pipeline_mgr.h"
#include "flow_protocol.h"
#include "xfr_channel.h"
#include <array>
#include <exception>
#include <openssl/rand.h>

/** @brief Own one attached Agent stream and its bound multi-node Flow endpoint. */
struct StreamPipeline::RemotePair : RemoteRelayPair
{
    using RemoteRelayPair::RemoteRelayPair;
    /** @copydoc RelayPair::close */
    void close() override
    {
        if (flow)
        {
            flow->close("relay endpoint closed");
        }
        if (stream)
        {
            asio::error_code ignored;
            stream->lowest_layer().close(ignored);
        }
        RemoteRelayPair::close();
    }

    std::shared_ptr<lnk::FlowStream> flow;
    std::optional<tcp::socket> stream;

  private:
    /** @brief Bind and retain a FlowStream on the owning transfer executor. */
    asio::awaitable<void> bind_flow(FlowProtocol &channel, std::uint64_t epoch, std::uint64_t flow_id,
                                    asio::any_io_executor transfer) override
    {
        if (flow)
        {
            throw std::runtime_error("relay endpoint cannot bind flow");
        }
        flow = co_await asio::co_spawn(
            channel.executor(),
            [&channel, epoch, flow_id, reverse = role == RelayAttach::Producer,
             transfer]() -> asio::awaitable<std::shared_ptr<lnk::FlowStream>> {
                co_return channel.bind_stream_flow(epoch, flow_id, reverse, transfer);
            },
            asio::use_awaitable);
    }
};

/** @brief Own both Agent streams, attachment credentials, and single-node service accounting. */
struct StreamPipeline::LocalPair : LocalRelayPair
{
    using LocalRelayPair::LocalRelayPair;
    /** @copydoc LocalRelayPair::close */
    void close() override
    {
        asio::error_code ignored;
        if (producer_stream)
        {
            producer_stream->lowest_layer().close(ignored);
        }
        if (consumer_stream)
        {
            consumer_stream->lowest_layer().close(ignored);
        }
        LocalRelayPair::close();
    }

    std::optional<tcp::socket> producer_stream;
    std::optional<tcp::socket> consumer_stream;
};

/** @brief Own an unbound socket through greeting, authorization, timeout, and shutdown. */
struct StreamPipeline::PendingConnection
{
    PendingConnection(tcp::socket socket, std::chrono::steady_clock::time_point deadline)
        : socket(std::move(socket)), deadline(deadline), announced(this->socket.get_executor())
    {
    }
    tcp::socket socket;
    std::chrono::steady_clock::time_point deadline;
    AsyncEvent announced;
};

StreamPipeline::StreamPipeline(asio::any_io_executor executor, std::shared_ptr<RelayIdAllocator> id_allocator,
                               std::string listen_address, std::uint16_t data_port, std::size_t max_setup_connections,
                               std::size_t capacity, std::chrono::steady_clock::duration setup_timeout,
                               TrafficLimitConfig config)
    : executor_(std::move(executor)), id_allocator_(std::move(id_allocator)),
      listen_address_(std::move(listen_address)), data_port_(data_port), max_setup_connections_(max_setup_connections),
      capacity_(capacity), setup_timeout_(setup_timeout), config_(std::move(config)), acceptor_(executor_)
{
}

void StreamPipeline::start()
{
    if (started_ || stopped_)
        throw std::logic_error("TCP pipeline can only be started once");

    const tcp::endpoint endpoint(asio::ip::make_address_v4(listen_address_), data_port_);
    acceptor_.open(endpoint.protocol());
    ScopeGuard close_acceptor([this]() noexcept {
        asio::error_code ignored;
        acceptor_.close(ignored);
    });
    acceptor_.set_option(asio::socket_base::reuse_address(true));
    acceptor_.bind(endpoint);
    acceptor_.listen();
    started_ = true;

    asio::co_spawn(executor_, accept_loop(), [self = shared_from_this()](std::exception_ptr error) {
        if (error)
        {
            PROXY_ERROR_PRINT("Data listener failed reason=%s", exception_description(error).c_str());
            self->stop();
        }
    });
    close_acceptor.dismiss();
}

asio::awaitable<void> StreamPipeline::accept_loop()
{
    for (;;)
    {
        tcp::endpoint source;
        auto [error, socket] = co_await acceptor_.async_accept(source, use_nothrow_awaitable);
        if (stopped_ || error == asio::error::operation_aborted)
        {
            co_return;
        }
        if (error)
        {
            PROXY_ERROR_PRINT("Transfer accept failed TCP reason=%s category=%s", error.message().c_str(),
                              error.category().name());
            continue;
        }
        if (blacklist_.blocked(source.address().to_v4()))
        {
            continue;
        }

        const auto pending = unbound_.size();
        if (pending >= max_setup_connections_)
        {
            PROXY_ERROR_PRINT("Transfer rejected TCP setting_up=%zu limit=%zu", pending, max_setup_connections_);
            continue;
        }

        ConnectionId id;
        do
        {
            if (RAND_bytes(id.data(), id.size()) != 1)
            {
                throw std::runtime_error("connection ID generation failed");
            }
        } while (unbound_.contains(id));
        auto connection =
            std::make_shared<PendingConnection>(std::move(socket), std::chrono::steady_clock::now() + setup_timeout_);
        unbound_.emplace(id, connection);
        setup_tasks_.fetch_add(1);
        asio::co_spawn(
            executor_,
            [self = shared_from_this(), id, connection, address = source.address().to_v4()] {
                return self->run_transfer_session(id, connection, address);
            },
            asio::detached);
    }
}

asio::awaitable<void> StreamPipeline::run_transfer_session(ConnectionId id, std::shared_ptr<PendingConnection> pending,
                                                           asio::ip::address_v4 source)
{
    ScopeGuard cleanup([&]() noexcept {
        unbound_.erase(id);
        asio::error_code ignored;
        pending->socket.close(ignored);
        pending->announced.notify_all();
        setup_tasks_.fetch_sub(1);
        setup_tasks_.notify_all();
    });
    try
    {
        co_await asio::async_write(pending->socket, asio::buffer(id),
                                   asio::cancel_at(pending->deadline, asio::use_awaitable));
        pending->announced.notify_all();
        co_await pending->socket.async_wait(tcp::socket::wait_read,
                                            asio::cancel_at(pending->deadline, use_nothrow_awaitable));
    }
    catch (const std::exception &error)
    {
        if (!stopped_)
        {
            PROXY_DEBUG_PRINT("Data greeting failed reason=%s", error.what());
        }
    }
    if (!stopped_ && unbound_.contains(id))
    {
        blacklist_.record_failure(source, "data connection not authorized");
    }
}

asio::awaitable<void> StreamPipeline::bind(RelayAttach request)
{
    const auto id = *request.connection_id;
    const auto unbound_it = unbound_.find(id);
    std::shared_ptr<PendingConnection> pending;
    if (unbound_it != unbound_.end())
    {
        pending = unbound_it->second;
        if (!co_await pending->announced.wait())
        {
            throw asio::system_error(asio::error::operation_aborted);
        }
    }
    std::optional<tcp::socket> *slot;
    // Lookup follows the greeting wait; no suspension occurs while borrowing this pair.
    RelayPair *pair;
    bool attached = true;
    if (const auto it = remote_pairs_.find(request.uuid); it != remote_pairs_.end())
    {
        auto &endpoint = *it->second;
        if (request.role != endpoint.role || request.ticket != endpoint.ticket)
        {
            throw std::invalid_argument("invalid endpoint ticket or role");
        }
        slot = &endpoint.stream;
        pair = &endpoint;
    }
    else if (const auto it = local_pairs_.find(request.uuid); it != local_pairs_.end())
    {
        auto &local = *it->second;
        const bool producer = request.role == RelayAttach::Producer;
        if (request.ticket != (producer ? local.producer_ticket : local.consumer_ticket))
        {
            throw std::invalid_argument("invalid pair ticket");
        }
        slot = producer ? &local.producer_stream : &local.consumer_stream;
        pair = &local;
        attached = (producer ? local.consumer_stream : local.producer_stream).has_value();
    }
    else
    {
        throw std::invalid_argument("relay attachment expired");
    }
    if (!pending || !pending->socket.is_open() || std::chrono::steady_clock::now() >= pending->deadline)
    {
        throw std::invalid_argument("connection ID unknown or expired");
    }
    pending->socket.cancel();
    slot->emplace(std::move(pending->socket));
    unbound_.erase(id);
    if (attached)
    {
        pair->attached.notify_all();
    }
}

AttachPair StreamPipeline::install_local_pair()
{
    if (stopped_ || local_pairs_.size() + remote_pairs_.size() >= capacity_)
    {
        throw std::runtime_error(stopped_ ? "server stopping" : "relay capacity reached");
    }
    const auto uuid = id_allocator_->allocate();
    ScopeGuard rollback([this, uuid] { id_allocator_->release(uuid); });
    auto pair = std::make_shared<LocalPair>(executor_);
    local_pairs_.emplace(uuid, pair);
    rollback.dismiss();
    return {{uuid, pair->producer_ticket, data_port_}, {uuid, pair->consumer_ticket, data_port_}};
}

asio::awaitable<void> StreamPipeline::attach_streams(Authorizations &authorizations, int count)
{
    for (int i = 0; i < count; ++i)
    {
        auto request = co_await authorizations.async_receive(asio::use_awaitable);
        co_await bind(std::move(request));
    }
}

asio::awaitable<void> StreamPipeline::prepare_local_pair(std::uint64_t uuid, Authorizations &authorizations,
                                                         SRVTrafficPtr traffic, std::string accessor)
{
    auto pair = local_pairs_.at(uuid);
    co_await attach_streams(authorizations, 2);
    co_await pair->prepare(config_, std::move(traffic), std::move(accessor));
}

void StreamPipeline::activate_local_pair(std::uint64_t uuid)
{
    local_pairs_.at(uuid)->activate();
}

asio::awaitable<void> StreamPipeline::run_local_pair(std::uint64_t uuid)
{
    auto pair = local_pairs_.at(uuid);
    co_await relay_tcp(*pair->producer_stream, *pair->consumer_stream, &pair->rx_limiter, &pair->tx_limiter,
                       &pair->traffic->rx, &pair->traffic->tx);
}

void StreamPipeline::close_local_pair(std::uint64_t uuid)
{
    const auto it = local_pairs_.find(uuid);
    if (it == local_pairs_.end())
        return;
    auto pair = std::move(it->second);
    local_pairs_.erase(it);
    pair->close();
    id_allocator_->release(uuid);
}

AttachInfo StreamPipeline::install_remote_pair(int role)
{
    if (role != RelayAttach::Consumer && role != RelayAttach::Producer)
    {
        throw std::invalid_argument("invalid relay endpoint role");
    }
    if (stopped_ || local_pairs_.size() + remote_pairs_.size() >= capacity_)
    {
        throw std::runtime_error("relay endpoint capacity reached or pipeline stopped");
    }
    const auto uuid = id_allocator_->allocate();
    ScopeGuard rollback([this, uuid] { id_allocator_->release(uuid); });
    auto endpoint = std::make_shared<RemotePair>(executor_, role);
    remote_pairs_.emplace(uuid, endpoint);
    rollback.dismiss();
    return {uuid, endpoint->ticket, data_port_};
}

asio::awaitable<void> StreamPipeline::prepare_remote_pair(std::uint64_t uuid, Authorizations &authorizations,
                                                          FlowProtocol &channel, std::uint64_t epoch,
                                                          std::uint64_t flow_id, SRVTrafficPtr traffic,
                                                          std::string accessor)
{
    const auto it = remote_pairs_.find(uuid);
    if (it == remote_pairs_.end())
    {
        throw std::runtime_error("relay endpoint closed before attach");
    }
    auto endpoint = it->second;
    co_await attach_streams(authorizations, 1);
    co_await endpoint->prepare(channel, epoch, flow_id, executor_, config_, std::move(traffic), std::move(accessor));
}

asio::awaitable<void> StreamPipeline::read_remote_pair(RemotePair &endpoint, StreamActivity &activity)
{
    auto &limiter = endpoint.role == RelayAttach::Producer ? endpoint.rx_limiter : endpoint.tx_limiter;
    BytesBuf read_buffer(32 * 1024);
    for (;;)
    {
        const auto [error, received] =
            co_await endpoint.stream->async_read_some(asio::buffer(read_buffer), use_nothrow_awaitable);
        if (error && error != asio::error::eof)
        {
            throw asio::system_error(error);
        }
        if (received == 0)
        {
            co_await endpoint.flow->finish_send();
            co_return;
        }
        lnk::PooledBuffer data(endpoint.flow->pool, std::span(read_buffer).first(received));
        if (const auto deadline = limiter.reserve(received))
        {
            co_await limiter.wait_until(*deadline);
        }
        co_await endpoint.flow->send(std::move(data));
        activity.record_progress();
        endpoint.count(true, received);
    }
}

asio::awaitable<void> StreamPipeline::write_remote_pair(RemotePair &endpoint, StreamActivity &activity)
{
    auto &limiter = endpoint.role == RelayAttach::Producer ? endpoint.tx_limiter : endpoint.rx_limiter;
    for (;;)
    {
        auto data = co_await endpoint.flow->receive();
        if (!data)
        {
            StreamActivity::shutdown_send(*endpoint.stream);
            co_return;
        }
        if (const auto deadline = limiter.reserve(data->size()))
        {
            co_await limiter.wait_until(*deadline);
        }
        co_await asio::async_write(*endpoint.stream, asio::buffer(data->data(), data->size()),
                                   activity.write_completion(), asio::use_awaitable);
        activity.record_progress();
        endpoint.count(false, data->size());
        data.reset();
        endpoint.flow->complete_receive();
    }
}

void StreamPipeline::activate_remote_pair(std::uint64_t uuid)
{
    auto &endpoint = *remote_pairs_.at(uuid);
    endpoint.activate(endpoint.stream.has_value() && endpoint.flow);
}

asio::awaitable<void> StreamPipeline::run_remote_pair(std::uint64_t uuid)
{
    auto endpoint = remote_pairs_.at(uuid);
    const auto accessor = endpoint->track_accessor();
    const auto cancellation = co_await asio::this_coro::cancellation_state;
    try
    {
        StreamActivity activity;
        co_await await_transfers(read_remote_pair(*endpoint, activity), write_remote_pair(*endpoint, activity), &activity);
    }
    catch (...)
    {
        if (!endpoint->closed && cancellation.cancelled() == asio::cancellation_type::none)
        {
            try
            {
                endpoint->flow->reset(exception_description(std::current_exception()));
            }
            catch (const std::exception &)
            {
                // RESET submission is best effort; preserve the original transfer failure.
            }
        }
        throw;
    }
}

void StreamPipeline::close_remote_pair(std::uint64_t uuid)
{
    const auto it = remote_pairs_.find(uuid);
    if (it == remote_pairs_.end())
    {
        return;
    }
    auto endpoint = std::move(it->second);
    remote_pairs_.erase(it);
    endpoint->close();
    id_allocator_->release(uuid);
}

void StreamPipeline::stop()
{
    stopped_ = true;
    asio::error_code ignored;
    acceptor_.close(ignored);
    for (auto &[id, pending] : unbound_)
    {
        pending->socket.close(ignored);
    }
    while (!remote_pairs_.empty())
    {
        close_remote_pair(remote_pairs_.begin()->first);
    }
    while (!local_pairs_.empty())
    {
        close_local_pair(local_pairs_.begin()->first);
    }
}

void StreamPipeline::wait_for_setup_tasks() noexcept
{
    auto pending = setup_tasks_.load();
    while (pending != 0)
    {
        setup_tasks_.wait(pending);
        pending = setup_tasks_.load();
    }
}
