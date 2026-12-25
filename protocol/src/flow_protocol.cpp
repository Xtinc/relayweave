#include "flow_protocol.h"
#include "udp_channel.h"
#include <asio/experimental/parallel_group.hpp>
#include <chrono>
#include <cstddef>
#include <exception>
#include <limits>

namespace
{
constexpr std::size_t flow_window_bytes = 320 * 1024;
constexpr std::size_t frame_overhead = LnkFrame::buffer_overhead;
constexpr auto retired_flow_ttl = std::chrono::seconds(10);

std::string endpoint_close_reason(std::string reason)
{
    return reason.empty() ? "flow closed" : std::move(reason);
}
} // namespace

// Endpoint I/O runs on the transfer executor.
FlowStream::FlowStream(asio::any_io_executor transfer, FlowProtocol &protocol, std::uint64_t flow_id, bool direction,
                       std::shared_ptr<std::pmr::synchronized_pool_resource> payload_pool)
    : pool(std::move(payload_pool)), id_(flow_id), reverse_(direction), send_queue_(transfer, 0),
      receive_queue_(transfer, 1), receive_completed_(transfer, 1), send_space_(protocol.executor(), 1), protocol_(protocol)
{
}

asio::awaitable<void> FlowStream::send(PooledBuffer payload)
{
    const auto self = shared_from_this();
    if (closed_)
    {
        throw std::runtime_error(reason_);
    }
    if (send_finished_)
    {
        throw std::runtime_error("stream sending has finished");
    }
    if (payload.size() > maximum_chunk_size)
    {
        throw std::invalid_argument("invalid stream chunk size");
    }
    const auto [error] = co_await send_queue_.async_send(
        asio::error_code{}, std::optional<PooledBuffer>(std::move(payload)), use_nothrow_awaitable);
    if (closed_)
    {
        throw std::runtime_error(reason_);
    }
    if (error)
    {
        throw asio::system_error(error == asio::experimental::error::channel_cancelled ? asio::error::operation_aborted
                                                                                       : error);
    }
}

asio::awaitable<void> FlowStream::finish_send()
{
    const auto self = shared_from_this();
    if (closed_)
    {
        throw std::runtime_error(reason_);
    }
    if (send_finished_)
    {
        throw std::runtime_error("stream sending has finished");
    }
    const auto [error] = co_await send_queue_.async_send(asio::error_code{}, std::nullopt, use_nothrow_awaitable);
    if (closed_)
    {
        throw std::runtime_error(reason_);
    }
    if (error)
    {
        throw asio::system_error(error == asio::experimental::error::channel_cancelled ? asio::error::operation_aborted
                                                                                       : error);
    }
    send_finished_ = true;
}

asio::awaitable<std::optional<PooledBuffer>> FlowStream::receive()
{
    const auto self = shared_from_this();
    if (closed_)
    {
        throw std::runtime_error(reason_);
    }
    auto [error, data] = co_await receive_queue_.async_receive(use_nothrow_awaitable);
    if (closed_)
    {
        throw std::runtime_error(reason_);
    }
    if (error)
    {
        throw asio::system_error(error == asio::experimental::error::channel_cancelled ? asio::error::operation_aborted
                                                                                       : error);
    }
    co_return std::move(data);
}

void FlowStream::complete_receive()
{
    if (!closed_ && !receive_completed_.try_send(asio::error_code{}))
    {
        throw std::runtime_error("duplicate stream completion");
    }
}

void FlowStream::reset(std::string reset_reason)
{
    if (closed_)
    {
        return;
    }
    reset_reason.resize(std::min(reset_reason.size(), LnkFrameHeader::maximum_reason));
    asio::post(protocol_.executor(), [port = shared_from_this(), reason = std::move(reset_reason)]() mutable {
        port->protocol_.stream_.reset_port(port, std::move(reason));
    });
}

void FlowStream::close(std::string close_reason)
{
    if (closed_)
    {
        return;
    }
    // Queue the close before cancelling endpoint I/O. The protocol checks port identity.
    asio::post(protocol_.executor(), [port = shared_from_this(), reason = close_reason]() mutable {
        port->protocol_.stream_.close_port(port, std::move(reason));
    });
    close_local(std::move(close_reason));
}

void FlowStream::close_local(std::string close_reason)
{
    if (closed_)
    {
        return;
    }
    closed_ = true;
    reason_ = endpoint_close_reason(std::move(close_reason));
    send_queue_.reset();
    send_queue_.close();
    receive_queue_.reset();
    receive_queue_.close();
    receive_completed_.reset();
    receive_completed_.close();
}

FlowDatagram::FlowDatagram(asio::any_io_executor transfer, FlowProtocol &protocol,
                           std::uint64_t flow_id, bool direction, std::shared_ptr<Queue> queue,
                           std::shared_ptr<std::pmr::synchronized_pool_resource> pool)
    : id_(flow_id), reverse_(direction), send_queue_(transfer, UdpLimits::routed_burst),
      receive_queue_(std::move(queue)), protocol_(protocol), pool_(std::move(pool))
{
}

bool FlowDatagram::try_send(std::span<const std::uint8_t> payload)
{
    if (closed_)
    {
        return false;
    }
    if (payload.size() > LnkFrameHeader::maximum_payload)
    {
        throw std::invalid_argument("invalid datagram size");
    }
    try
    {
        return send_queue_.try_send(asio::error_code{}, PooledBuffer(pool_, payload));
    }
    catch (const std::bad_alloc &)
    {
        // Allocation failure drops this packet without interrupting the shared UDP listener.
    }
    return false;
}

asio::awaitable<PooledBuffer> FlowDatagram::receive()
{
    const auto self = shared_from_this();
    if (closed_)
    {
        throw std::runtime_error(reason_);
    }
    auto [error, frame] = co_await receive_queue_->async_receive(use_nothrow_awaitable);
    if (closed_)
    {
        throw std::runtime_error(reason_);
    }
    if (error)
    {
        throw asio::system_error(error == asio::experimental::error::channel_cancelled ? asio::error::operation_aborted
                                                                                       : error);
    }
    co_return std::move(frame);
}

void FlowDatagram::close(std::string close_reason)
{
    if (closed_)
    {
        return;
    }
    // Queue the close before cancelling endpoint I/O. The protocol checks port identity.
    asio::post(protocol_.executor(), [port = shared_from_this(), reason = close_reason]() mutable {
        port->protocol_.datagram_.close_port(port, std::move(reason));
    });
    close_local(std::move(close_reason));
}

void FlowDatagram::close_local(std::string close_reason)
{
    if (closed_)
    {
        return;
    }
    closed_ = true;
    reason_ = endpoint_close_reason(std::move(close_reason));
    send_queue_.reset();
    send_queue_.close();
    receive_queue_->reset();
    receive_queue_->close();
}

// Protocol service lifecycle and all Flow state run on the data executor.
FlowProtocol::FlowProtocol(asio::any_io_executor executor, asio::any_io_executor event_executor, std::string node_id,
                           std::string tcp_address, std::uint16_t tcp_port, std::string udp_address,
                           std::uint16_t udp_port, NodeJournal &journal)
    : executor_(executor),
      payload_pool_(std::make_shared<std::pmr::synchronized_pool_resource>(
          std::pmr::pool_options{.largest_required_pool_block = 65536}, std::pmr::new_delete_resource())),
      links_(*this, executor, std::move(node_id), std::move(tcp_address), tcp_port, std::move(udp_address), udp_port,
             journal),
      stream_(*this), datagram_(*this), events_(event_executor, 4096), monitor_timer_(executor), tasks_done_(executor)
{
    monitor_timer_.expires_at(Clock::time_point::max());
}
void FlowProtocol::emit(Event message)
{
    if (stopping_ || event_overflow_.load())
    {
        return;
    }
    if (!events_.try_send(asio::error_code{}, std::move(message)))
    {
        event_overflow_.store(true);
        events_.cancel();
        events_.close();
    }
}

asio::awaitable<FlowProtocol::Event> FlowProtocol::receive_event()
{
    auto [error, message] = co_await events_.async_receive(use_nothrow_awaitable);
    if (event_overflow_.load())
    {
        throw std::runtime_error("Node control event queue capacity exceeded");
    }
    if (error)
    {
        throw asio::system_error(error);
    }
    co_return message;
}

void FlowProtocol::activate()
{
    asio::post(executor_, [this] {
        if (stopping_ || activated_)
        {
            return;
        }
        activated_ = true;
        spawn(run());
    });
}

asio::awaitable<void> FlowProtocol::run()
{
    // Data executor: any shared loop exit cancels its siblings and joins all four.
    auto [order, accept_error, read_error, write_error, monitor_error] =
        co_await asio::experimental::make_parallel_group(
            asio::co_spawn(executor_, links_.accept_loop(), asio::deferred),
            asio::co_spawn(executor_, links_.udp_read(), asio::deferred),
            asio::co_spawn(executor_, links_.udp_write(), asio::deferred),
            asio::co_spawn(executor_, monitor(), asio::deferred))
            .async_wait(asio::experimental::wait_for_one(), asio::use_awaitable);

    if (stopping_)
    {
        co_return;
    }
    const std::array<std::exception_ptr, 4> errors{accept_error, read_error, write_error, monitor_error};
    if (errors[order[0]])
    {
        std::rethrow_exception(errors[order[0]]);
    }
    throw std::runtime_error("Node data loop exited unexpectedly");
}

void FlowProtocol::spawn(asio::awaitable<void> task)
{
    ++tasks_;
    asio::co_spawn(executor_, std::move(task), [this](std::exception_ptr error) {
        if (error)
        {
            if (stopping_)
            {
                stop_ok_ = false;
                PROXY_ERROR_PRINT("Node data task close failed reason=%s", exception_description(error).c_str());
            }
            else
            {
                const auto reason = "Node data task failed: " + exception_description(error);
                PROXY_ERROR_PRINT("%s", reason.c_str());
                request_stop(reason);
            }
        }
        if (--tasks_ == 0 && stopping_)
        {
            tasks_done_.notify_all();
        }
    });
}

void FlowProtocol::schedule_monitor(Clock::time_point deadline)
{
    // cluster_data_io: only an earlier deadline needs to interrupt the current wait.
    if (!stopping_ && deadline < monitor_timer_.expiry())
    {
        monitor_timer_.expires_at(deadline);
    }
}

FlowProtocol::Clock::time_point FlowProtocol::poll(Clock::time_point now)
{
    auto next_deadline = links_.poll(now);
    const bool refresh_credit = now >= credit_deadline_;
    if (refresh_credit)
    {
        credit_deadline_ = Clock::time_point::max();
    }
    // A failed Link may have closed Flows and added retirement deadlines above.
    for (auto it = flows_.begin(); it != flows_.end();)
    {
        auto flow = (it++)->second;
        if (flow->phase == FlowState::Phase::Prepared)
        {
            if (now >= flow->prepare_deadline)
            {
                fail_flow(flow, "prepare", "flow preparation expired");
                continue;
            }
            next_deadline = std::min(next_deadline, flow->prepare_deadline);
        }
        else if (refresh_credit && flow->phase == FlowState::Phase::Active && flow->transport == RelayProtocol::Tcp)
        {
            stream_.publish_credit(flow);
        }
    }
    for (auto it = retired_.begin(); it != retired_.end();)
    {
        if (it->second <= now)
        {
            it = retired_.erase(it);
        }
        else
        {
            next_deadline = std::min(next_deadline, it->second);
            ++it;
        }
    }
    return std::min(next_deadline, credit_deadline_);
}

asio::awaitable<void> FlowProtocol::monitor()
{
    if (stopping_)
    {
        co_return;
    }
    monitor_timer_.expires_at(poll(Clock::now()));
    for (;;)
    {
        auto [error] = co_await monitor_timer_.async_wait(use_nothrow_awaitable);
        if (stopping_)
        {
            co_return;
        }
        // schedule_monitor already installed the earlier deadline. Re-wait without scanning.
        if (error == asio::error::operation_aborted &&
            (co_await asio::this_coro::cancellation_state).cancelled() == asio::cancellation_type::none)
        {
            continue;
        }
        if (error)
        {
            throw asio::system_error(error, "Node link monitor timer failed");
        }
        monitor_timer_.expires_at(poll(Clock::now()));
    }
}

void FlowProtocol::request_stop(std::string reason)
{
    if (stopping_)
    {
        return;
    }
    stopping_ = true;
    while (!flows_.empty())
    {
        close_flow(flows_.begin()->first, reason);
    }
    retired_.clear();
    credit_deadline_ = Clock::time_point::max();
    events_.cancel();
    events_.close();
    links_.close_all();
    monitor_timer_.cancel();
    if (tasks_ == 0)
    {
        tasks_done_.notify_all();
    }
}

asio::awaitable<bool> FlowProtocol::stop()
{
    // cluster_data_io: draining must finish even if the caller cancels its stop request.
    co_await asio::this_coro::reset_cancellation_state(asio::disable_cancellation());
    request_stop("node stopping");
    co_await tasks_done_.wait();
    co_return stop_ok_;
}

FlowState::Stream::Stream(asio::any_io_executor executor, bool endpoint)
    : receive_queue(executor, endpoint ? flow_window_bytes / frame_overhead + 1 : 0)
{
    // At most W/h empty DATA frames and one FIN, including arrivals before endpoint binding.
}

FlowState::Datagram::Datagram(asio::any_io_executor executor, bool endpoint)
    : receive_queue(endpoint ? std::make_shared<FlowDatagram::Queue>(executor, UdpLimits::routed_burst) : nullptr)
{
}

FlowState::FlowState(asio::any_io_executor executor, FlowSpec spec)
    : id(spec.id), epoch(spec.epoch), transport(spec.transport), previous(spec.previous), next(spec.next),
      prepare_deadline(std::chrono::steady_clock::now() + spec.prepare_timeout),
      datagram(executor, transport == RelayProtocol::Udp && (!previous || !next))
{
    if (transport == RelayProtocol::Tcp)
    {
        // Middle hops only forward; they do not need an endpoint receive buffer.
        stream.emplace(executor, !previous || !next);
    }
}

void FlowProtocol::notify_flow(const std::shared_ptr<FlowState> &flow, CtrlCommand command, std::string stage,
                               std::string reason)
{
    emit({command, flow->epoch, flow->id, std::move(stage), std::move(reason)});
}

void FlowProtocol::prepare_flow(FlowSpec spec)
{
    if (stopping_)
    {
        return;
    }

    // NodeLinkMgr validates control parameters, path membership and conflicting prepares before posting here.
    const auto id = spec.id;
    if (auto it = flows_.find(id); it != flows_.end())
    {
        notify_flow(it->second, CtrlCommand::FlowPrepared, "prepare");
        return;
    }

    const auto reject = [&](std::string reason) {
        emit({CtrlCommand::FlowError, spec.epoch, id, "prepare", std::move(reason)});
    };
    if (flows_.size() + retired_.size() >= max_flow_count || retired_.contains(id))
    {
        reject("flow capacity or retired identity");
        return;
    }

    const auto check = [&](std::uint64_t link_id, const std::string &peer) {
        const auto it = links_.connections_.find(link_id);
        return it != links_.connections_.end() && it->second->phase == NodeLink::Phase::Ready &&
               it->second->spec.epoch == spec.epoch && it->second->spec.peer == peer &&
               it->second->spec.transport == spec.transport;
    };
    // Neighbour state can change while the validated descriptor crosses from control to data.
    if ((spec.previous && !check(spec.previous, spec.previous_peer)) ||
        (spec.next && !check(spec.next, spec.next_peer)))
    {
        reject("flow adjacent link is not Ready or identity differs");
        return;
    }

    auto s = std::make_shared<FlowState>(executor_, std::move(spec));
    flows_.emplace(id, s);
    schedule_monitor(s->prepare_deadline);
    notify_flow(s, CtrlCommand::FlowPrepared, "prepare");
}

void FlowProtocol::commit_flow(std::uint64_t id)
{
    auto it = flows_.find(id);
    if (it == flows_.end())
    {
        return;
    }

    const auto s = it->second;
    if (s->phase == FlowState::Phase::Prepared && Clock::now() >= s->prepare_deadline)
    {
        fail_flow(s, "commit", "flow preparation expired");
        return;
    }

    if (s->phase == FlowState::Phase::Prepared)
    {
        s->phase = FlowState::Phase::Active;
        if (s->transport == RelayProtocol::Tcp)
        {
            stream_.publish_credit(s);
            if (s->phase == FlowState::Phase::Closed)
            {
                return;
            }
        }
    }
    notify_flow(s, CtrlCommand::FlowCommitted, "commit");
}

void FlowProtocol::close_flow(std::uint64_t id, std::string reason)
{
    auto it = flows_.find(id);
    if (it == flows_.end())
    {
        return;
    }

    finish_flow(it->second, CtrlCommand::FlowClosed, "close", std::move(reason));
}

void FlowProtocol::fail_flow(std::shared_ptr<FlowState> s, std::string stage, std::string reason)
{
    if (s->phase != FlowState::Phase::Closed)
    {
        finish_flow(std::move(s), CtrlCommand::FlowError, std::move(stage), std::move(reason));
    }
}

void FlowProtocol::finish_flow(std::shared_ptr<FlowState> s, CtrlCommand command, std::string stage, std::string reason)
{
    const auto id = s->id;
    s->phase = FlowState::Phase::Closed;
    if (s->transport == RelayProtocol::Tcp)
    {
        stream_.close(*s, reason);
    }
    else
    {
        datagram_.close(*s, reason);
    }
    for (const auto link_id : {s->previous, s->next})
    {
        links_.discard(link_id, s);
    }
    flows_.erase(id);

    const auto retirement_deadline = Clock::now() + retired_flow_ttl;
    retired_[id] = retirement_deadline;
    schedule_monitor(retirement_deadline);
    notify_flow(s, command, std::move(stage), std::move(reason));
}

std::shared_ptr<FlowState> FlowProtocol::require_endpoint_flow(std::uint64_t epoch, std::uint64_t id, bool reverse,
                                                               RelayProtocol transport)
{
    const auto it = flows_.find(id);
    if (it == flows_.end() || it->second->epoch != epoch || it->second->phase != FlowState::Phase::Active)
    {
        throw std::runtime_error("flow is not active");
    }
    const auto &flow = it->second;
    if (flow->transport != transport || (reverse ? flow->next : flow->previous))
    {
        throw std::invalid_argument("invalid or duplicate flow endpoint binding");
    }
    return flow;
}

void FlowProtocol::receive(const NodeLink &link, LnkFrame f)
{
    if (f.header.kind == LnkFrType::Credit)
    {
        stream_.receive_credit(link, f.header);
        return;
    }
    auto it = flows_.find(f.header.id);
    if (it == flows_.end())
    {
        return;
    }

    const auto s = it->second;
    // The read entry validates Link epoch; prepare requires the Flow and its adjacent Links to share it.
    if (s->phase != FlowState::Phase::Active || (f.header.reverse ? s->next : s->previous) != link.spec.id)
    {
        return;
    }
    if (s->transport == RelayProtocol::Tcp)
    {
        stream_.receive(s, std::move(f));
    }
    else
    {
        datagram_.receive(s, std::move(f));
    }
}

void FlowProtocol::written(LnkFrame frame)
{
    const auto memory_bytes = frame.charge();
    const auto credit_bytes = frame.header.kind == LnkFrType::Data ? memory_bytes : 0;
    frame.payload = {};
    if (frame.owner && frame.owner->transport == RelayProtocol::Tcp)
    {
        stream_.release_buffer(frame.owner, frame.header.reverse, memory_bytes, credit_bytes);
    }
}

void FlowProtocol::link_flows_closed(std::uint64_t id)
{
    for (auto it = flows_.begin(); it != flows_.end();)
    {
        auto flow = (it++)->second;
        if (flow->previous == id || flow->next == id)
        {
            fail_flow(flow, "link", "node link closed");
        }
    }
}

void FlowProtocol::invalidate_flows(std::string reason)
{
    while (!flows_.empty())
    {
        fail_flow(flows_.begin()->second, "control", reason);
    }
}

std::shared_ptr<FlowStream> FlowProtocol::bind_stream_flow(std::uint64_t epoch, std::uint64_t id, bool reverse,
                                                           asio::any_io_executor transfer)
{
    auto flow = require_endpoint_flow(epoch, id, reverse, RelayProtocol::Tcp);
    return stream_.bind(flow, reverse, transfer);
}

std::shared_ptr<FlowDatagram> FlowProtocol::bind_datagram_flow(std::uint64_t epoch, std::uint64_t id, bool reverse,
                                                               asio::any_io_executor transfer)
{
    auto flow = require_endpoint_flow(epoch, id, reverse, RelayProtocol::Udp);
    return datagram_.bind(flow, reverse, transfer);
}

// TCP protocol: credit, ordered DATA/FIN/RESET, and one joined endpoint task.
std::shared_ptr<FlowStream> FlowProtocol::Stream::bind(const std::shared_ptr<FlowState> &flow, bool reverse,
                                                       asio::any_io_executor transfer)
{
    auto &stream = *flow->stream;
    if (stream.port)
    {
        throw std::invalid_argument("invalid or duplicate flow endpoint binding");
    }
    auto port = std::shared_ptr<FlowStream>(new FlowStream(
        transfer, protocol_, flow->id, reverse, protocol_.payload_pool_));
    stream.port = port;
    port->send_finished_ = stream.directions[std::size_t(reverse)].finished;
    protocol_.spawn(run(flow));
    return port;
}

void FlowProtocol::Stream::close(FlowState &flow, const std::string &reason)
{
    auto &stream = *flow.stream;
    for (auto &direction : stream.directions)
    {
        direction.pending_frames.clear();
        direction.buffered_bytes = 0;
    }
    stream.receive_queue.reset();
    stream.receive_queue.close();
    if (stream.port)
    {
        stream.port->send_space_.close();
        asio::post(stream.port->executor(), [port = stream.port, reason] { port->close_local(reason); });
    }
}

bool FlowProtocol::Stream::route(const std::shared_ptr<FlowState> &s, LnkFrame &f)
{
    const auto reverse = f.header.reverse;
    const auto kind = f.header.kind;
    const auto output = reverse ? s->previous : s->next;
    if (kind == LnkFrType::Reset)
    {
        // RESET bypasses DATA credit and closes the Flow in the caller.
        return !output || protocol_.links_.enqueue(*protocol_.links_.connections_.at(output), std::move(f));
    }
    const auto used = f.charge();
    auto &direction = s->stream->directions[std::size_t(reverse)];
    if (output)
    {
        direction.pending_frames.push_back(std::move(f));
        direction.buffered_bytes += used;
        flush(s, reverse);
    }
    else
    {
        if (!s->stream->receive_queue.try_send(asio::error_code{}, std::move(f)))
        {
            return false;
        }
        direction.buffered_bytes += used;
    }
    if (kind == LnkFrType::Fin)
    {
        s->stream->directions[std::size_t(reverse)].finished = true;
    }
    return true;
}

bool FlowProtocol::Stream::try_send(const std::shared_ptr<FlowState> &flow, bool reverse,
                                    std::optional<PooledBuffer> &data)
{
    assert(flow->phase == FlowState::Phase::Active && flow->transport == RelayProtocol::Tcp);
    auto &direction = flow->stream->directions[std::size_t(reverse)];
    if (data && LnkFrame::charge_for_payload(data->size()) >
                    flow_window_bytes - std::min(direction.buffered_bytes, flow_window_bytes))
    {
        return false;
    }
    LnkFrame packet{{data ? LnkFrType::Data : LnkFrType::Fin, reverse, static_cast<std::uint32_t>(data ? data->size() : 0),
                     flow->epoch, flow->id},
                    data ? std::move(*data) : PooledBuffer{}};
    if (!route(flow, packet))
    {
        throw std::runtime_error("flow send queue capacity violated");
    }
    return true;
}

void FlowProtocol::Stream::reset(const std::shared_ptr<FlowState> &flow, bool reverse, std::string reason)
{
    // RESET has no credit wait and must also work after FIN or with a full DATA window.
    assert(flow->phase == FlowState::Phase::Active && flow->transport == RelayProtocol::Tcp);
    try
    {
        const auto bytes = std::span(reinterpret_cast<const std::uint8_t *>(reason.data()), reason.size());
        LnkFrame packet{{LnkFrType::Reset, reverse, static_cast<std::uint32_t>(bytes.size()), flow->epoch, flow->id},
                        PooledBuffer(protocol_.payload_pool_, bytes)};
        if (!route(flow, packet))
        {
            protocol_.fail_flow(flow, "send", "node link control capacity violated");
            return;
        }
    }
    catch (const std::bad_alloc &)
    {
        // Allocation failure must still close this Flow; the control path propagates closure.
    }
    protocol_.fail_flow(flow, "reset", reason.empty() ? "flow reset" : std::move(reason));
}

void FlowProtocol::Stream::receive(const std::shared_ptr<FlowState> &flow, LnkFrame frame)
{
    auto &direction = flow->stream->directions[std::size_t(frame.header.reverse)];
    const bool reset = frame.header.kind == LnkFrType::Reset;
    if (direction.finished && !reset)
    {
        return;
    }
    if (frame.header.kind == LnkFrType::Data)
    {
        const auto used = frame.charge();
        if (used > direction.receive_limit - direction.received_bytes)
        {
            protocol_.fail_flow(flow, "receive", "flow receive credit exceeded");
            return;
        }
        direction.received_bytes += used;
        protocol_.forwarded_bytes_.fetch_add(frame.payload.size(), std::memory_order_relaxed);
    }

    std::string reason;
    if (reset && frame.payload.size())
    {
        reason.assign(reinterpret_cast<const char *>(frame.payload.data()), frame.payload.size());
    }
    if (!route(flow, frame))
    {
        protocol_.fail_flow(flow, "forward", "flow receive queue capacity violated");
    }
    else if (reset)
    {
        protocol_.fail_flow(flow, "reset", reason.empty() ? "flow reset" : std::move(reason));
    }
}

void FlowProtocol::Stream::flush(const std::shared_ptr<FlowState> &flow, bool reverse)
{
    if (flow->phase != FlowState::Phase::Active)
    {
        return;
    }
    const auto output = reverse ? flow->previous : flow->next;
    if (!output)
    {
        return;
    }
    auto &direction = flow->stream->directions[std::size_t(reverse)];
    const auto &link = protocol_.links_.connections_.at(output);
    while (!direction.pending_frames.empty())
    {
        auto &frame = direction.pending_frames.front();
        const auto used = frame.header.kind == LnkFrType::Data ? frame.charge() : 0;
        if (used > direction.send_limit - direction.sent_bytes)
        {
            return;
        }
        // Admission has already accounted for this buffer. NodeLink adds no second credit wait.
        frame.owner = flow;
        if (!protocol_.links_.enqueue(*link, std::move(frame)))
        {
            protocol_.fail_flow(flow, "send", "node link send capacity violated");
            return;
        }
        direction.sent_bytes += used;
        direction.pending_frames.pop_front();
    }
}

void FlowProtocol::Stream::receive_credit(const NodeLink &link, const LnkFrameHeader &header)
{
    const auto it = protocol_.flows_.find(header.id);
    if (it == protocol_.flows_.end() || link.spec.transport != RelayProtocol::Tcp)
    {
        return;
    }
    const auto &flow = it->second;
    if ((header.reverse ? flow->previous : flow->next) != link.spec.id)
    {
        return;
    }
    auto &direction = flow->stream->directions[std::size_t(header.reverse)];
    if (!direction.send_limit && header.sequence != flow_window_bytes)
    {
        protocol_.fail_flow(flow, "credit", "invalid initial flow credit window");
        return;
    }
    if (header.sequence <= direction.send_limit)
    {
        return;
    }
    // Older limits were ignored above; sent_bytes never exceeds send_limit.
    if (header.sequence - direction.sent_bytes > flow_window_bytes)
    {
        protocol_.fail_flow(flow, "credit", "flow credit exceeds peer window");
        return;
    }
    direction.send_limit = header.sequence;
    flush(flow, header.reverse);
}

void FlowProtocol::Stream::publish_credit(const std::shared_ptr<FlowState> &flow)
{
    for (bool reverse : {false, true})
    {
        publish_credit(flow, reverse);
        if (flow->phase == FlowState::Phase::Closed)
        {
            return;
        }
    }
}

void FlowProtocol::Stream::publish_credit(const std::shared_ptr<FlowState> &flow, bool reverse)
{
    const auto input = reverse ? flow->next : flow->previous;
    // commit, the credit timer and release_buffer only publish for active TCP Flows.
    assert(flow->phase == FlowState::Phase::Active && flow->transport == RelayProtocol::Tcp);
    if (!input)
    {
        return;
    }
    auto &direction = flow->stream->directions[std::size_t(reverse)];
    // release_buffer checks overflow before advancing released; the initial limit is just window.
    const auto limit = direction.released_bytes + flow_window_bytes;
    if (limit == direction.receive_limit)
    {
        return;
    }
    const auto &link = protocol_.links_.connections_.at(input);
    // Link removal and adjacent Flow closure run synchronously on the data executor.
    direction.receive_limit = limit;
    if (!protocol_.links_.enqueue(*link, LnkFrame{{LnkFrType::Credit, reverse, 0, flow->epoch, flow->id, limit}}))
    {
        protocol_.fail_flow(flow, "credit", "node link control capacity violated");
    }
}

void FlowProtocol::Stream::release_buffer(const std::shared_ptr<FlowState> &flow, bool reverse,
                                          std::size_t memory_bytes, std::size_t credit_bytes)
{
    if (flow->phase == FlowState::Phase::Closed)
    {
        return;
    }
    auto &direction = flow->stream->directions[std::size_t(reverse)];
    assert(direction.buffered_bytes >= memory_bytes);
    direction.buffered_bytes -= memory_bytes;
    if (credit_bytes && (reverse ? flow->next : flow->previous))
    {
        if (credit_bytes > std::numeric_limits<std::uint64_t>::max() - flow_window_bytes - direction.released_bytes)
        {
            protocol_.fail_flow(flow, "credit", "flow released counter overflow");
            return;
        }
        direction.released_bytes += credit_bytes;
        if (direction.released_bytes + flow_window_bytes - direction.receive_limit >= flow_window_bytes / 4 ||
            direction.received_bytes == direction.receive_limit)
        {
            publish_credit(flow, reverse);
        }
        else if (protocol_.credit_deadline_ == Clock::time_point::max())
        {
            protocol_.credit_deadline_ = Clock::now() + std::chrono::milliseconds(20);
            protocol_.schedule_monitor(protocol_.credit_deadline_);
        }
    }
    const auto &port = flow->stream->port;
    if (port && port->reverse_ == reverse)
    {
        port->send_space_.try_send(asio::error_code{});
    }
}

void FlowProtocol::Stream::close_port(const std::shared_ptr<FlowStream> &port, std::string reason)
{
    const auto it = protocol_.flows_.find(port->id_);
    if (it != protocol_.flows_.end() && it->second->transport == RelayProtocol::Tcp && it->second->stream->port == port)
    {
        protocol_.close_flow(port->id_, endpoint_close_reason(std::move(reason)));
    }
}

void FlowProtocol::Stream::reset_port(const std::shared_ptr<FlowStream> &port, std::string reason)
{
    const auto it = protocol_.flows_.find(port->id_);
    if (it != protocol_.flows_.end() && it->second->transport == RelayProtocol::Tcp && it->second->stream->port == port)
    {
        reset(it->second, port->reverse_, std::move(reason));
    }
}

asio::awaitable<void> FlowProtocol::Stream::run(std::shared_ptr<FlowState> flow)
{
    if (flow->phase == FlowState::Phase::Closed)
    {
        co_return;
    }
    auto &port = *flow->stream->port;
    // FIN completes only its direction. Errors cancel the peer and join it before Flow cleanup.
    auto [order, send_error, receive_error] =
        co_await asio::experimental::make_parallel_group(
            asio::co_spawn(protocol_.executor_, send_loop(flow, port), asio::deferred),
            asio::co_spawn(protocol_.executor_, receive_loop(flow, port), asio::deferred))
            .async_wait(asio::experimental::wait_for_one_error(), asio::use_awaitable);
    if (flow->phase == FlowState::Phase::Closed)
    {
        co_return;
    }
    const std::array<std::exception_ptr, 2> errors{send_error, receive_error};
    for (const auto index : order)
    {
        if (errors[index])
        {
            protocol_.fail_flow(flow, index == 0 ? "send" : "receive", exception_description(errors[index]));
            co_return;
        }
    }
}

asio::awaitable<void> FlowProtocol::Stream::send_loop(const std::shared_ptr<FlowState> &flow, FlowStream &port)
{
    // The local direction may have finished before binding; its state belongs to this executor.
    if (flow->stream->directions[std::size_t(port.reverse_)].finished)
    {
        co_return;
    }
    while (flow->phase == FlowState::Phase::Active)
    {
        auto data = co_await port.send_queue_.async_receive(asio::use_awaitable);
        if (flow->phase == FlowState::Phase::Closed)
        {
            co_return;
        }
        while (!try_send(flow, port.reverse_, data))
        {
            co_await port.send_space_.async_receive(asio::use_awaitable);
            if (flow->phase == FlowState::Phase::Closed)
            {
                co_return;
            }
        }
        if (!data)
        {
            port.send_queue_.close();
            co_return;
        }
    }
}

asio::awaitable<void> FlowProtocol::Stream::receive_loop(const std::shared_ptr<FlowState> &flow, FlowStream &port)
{
    while (flow->phase == FlowState::Phase::Active)
    {
        auto frame = co_await flow->stream->receive_queue.async_receive(asio::use_awaitable);
        if (flow->phase == FlowState::Phase::Closed)
        {
            co_return;
        }
        const auto memory_bytes = frame.charge();
        const auto credit_bytes = frame.header.kind == LnkFrType::Data ? memory_bytes : 0;
        const auto reverse = frame.header.reverse;
        const auto kind = frame.header.kind;
        std::optional<PooledBuffer> data;
        if (kind == LnkFrType::Data)
        {
            data.emplace(std::move(frame.payload));
        }
        if (!port.receive_queue_.try_send(asio::error_code{}, std::move(data)))
        {
            throw std::runtime_error("stream delivery capacity violated");
        }
        if (kind == LnkFrType::Data)
        {
            co_await port.receive_completed_.async_receive(asio::use_awaitable);
            if (flow->phase == FlowState::Phase::Closed)
            {
                co_return;
            }
        }
        release_buffer(flow, reverse, memory_bytes, credit_bytes);
        if (kind == LnkFrType::Fin)
        {
            port.receive_queue_.close();
            co_return;
        }
    }
}

// UDP protocol: bounded packet admission and drops, without stream credit or acknowledgements.

std::shared_ptr<FlowDatagram> FlowProtocol::Datagram::bind(const std::shared_ptr<FlowState> &flow, bool reverse,
                                                           asio::any_io_executor transfer)
{
    auto &datagram = flow->datagram;
    if (datagram.port)
    {
        throw std::invalid_argument("invalid or duplicate flow endpoint binding");
    }
    auto port = std::shared_ptr<FlowDatagram>(new FlowDatagram(
        transfer, protocol_, flow->id, reverse, datagram.receive_queue, protocol_.payload_pool_));
    datagram.port = port;
    protocol_.spawn(run(flow));
    return port;
}

void FlowProtocol::Datagram::close(FlowState &flow, const std::string &reason)
{
    if (flow.previous && flow.next)
    {
        return;
    }
    auto &datagram = flow.datagram;
    if (datagram.port)
    {
        asio::post(datagram.port->executor(), [port = datagram.port, reason] { port->close_local(reason); });
    }
    datagram.receive_queue->reset();
    datagram.receive_queue->close();
}

bool FlowProtocol::Datagram::route(const std::shared_ptr<FlowState> &s, LnkFrame &f)
{
    const auto output = f.header.reverse ? s->previous : s->next;
    if (output)
    {
        f.owner = s;
        return protocol_.links_.enqueue(*protocol_.links_.connections_.at(output), std::move(f));
    }
    return s->datagram.receive_queue->try_send(asio::error_code{}, std::move(f.payload));
}

bool FlowProtocol::Datagram::try_send(const std::shared_ptr<FlowState> &flow, bool reverse, PooledBuffer &data)
{
    assert(flow->phase == FlowState::Phase::Active && flow->transport == RelayProtocol::Udp);
    LnkFrame packet{{LnkFrType::Data, reverse, static_cast<std::uint32_t>(data.size()), flow->epoch, flow->id},
                    std::move(data)};
    return route(flow, packet);
}

void FlowProtocol::Datagram::receive(const std::shared_ptr<FlowState> &flow, LnkFrame frame)
{
    if (frame.header.kind != LnkFrType::Data)
    {
        return;
    }
    protocol_.forwarded_bytes_.fetch_add(frame.payload.size(), std::memory_order_relaxed);
    route(flow, frame); // Full output drops this packet without closing the Flow.
}

void FlowProtocol::Datagram::close_port(const std::shared_ptr<FlowDatagram> &port, std::string reason)
{
    const auto it = protocol_.flows_.find(port->id_);
    if (it != protocol_.flows_.end() && it->second->datagram.port == port)
    {
        protocol_.close_flow(port->id_, endpoint_close_reason(std::move(reason)));
    }
}

asio::awaitable<void> FlowProtocol::Datagram::run(std::shared_ptr<FlowState> flow)
{
    auto &port = *flow->datagram.port;
    try
    {
        while (flow->phase == FlowState::Phase::Active)
        {
            auto data = co_await port.send_queue_.async_receive(asio::use_awaitable);
            if (flow->phase == FlowState::Phase::Closed)
            {
                co_return;
            }
            try_send(flow, port.reverse_, data); // Full output drops this packet; never waits for space.
        }
    }
    catch (const std::exception &e)
    {
        protocol_.fail_flow(flow, "send", e.what());
    }
}
