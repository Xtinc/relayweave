#include "topology.h"
#include "link_quality.h"
#include "node_control.h"

#include <algorithm>
#include <cstdio>
#include <limits>
#include <set>

namespace
{
std::uint32_t queue_delay(const njson &params, std::string_view name, std::string_view location)
{
    const auto value = config::require_unsigned(params, name);
    if (value > std::numeric_limits<std::uint32_t>::max())
    {
        throw std::invalid_argument(std::string(location) + "." + std::string(name) + " is out of range");
    }
    return static_cast<std::uint32_t>(value);
}

double finite_number(const njson &field, std::string_view name, double maximum, std::string_view location)
{
    if (!field.is_number())
    {
        throw std::invalid_argument(std::string(location) + "." + std::string(name) + " must be a number");
    }
    const auto value = field.get<double>();
    if (!(value >= 0.0 && value <= maximum))
    {
        throw std::invalid_argument(std::string(location) + "." + std::string(name) + " is out of range");
    }
    return value;
}

ProbeSet::Metric parse_link(const njson &entry, std::string_view location)
{
    using Milliseconds = std::chrono::milliseconds;
    ProbeSet::Metric link;
    link.node_id = config::required_string(entry, "destination", location);
    link.transmitted = config::require_unsigned(entry, "transmitted");
    auto &assessment = link.assessment;
    assessment.total_received = config::require_unsigned(entry, "received");
    assessment.total_completed = config::require_unsigned(entry, "completed");
    assessment.metrics.loss_rate = finite_number(entry.at("loss_rate"), "loss_rate", 1.0, location);

    const auto rtt = entry.find("rtt_ms");
    const auto jitter = entry.find("jitter_ms");
    if (rtt == entry.end() || jitter == entry.end() || rtt->is_null() != jitter->is_null())
        throw std::invalid_argument(std::string(location) + " requires rtt_ms and jitter_ms together");
    if (!rtt->is_null())
    {
        constexpr auto maximum = std::numeric_limits<double>::max();
        assessment.metrics.rtt = LinkQuality::RttMetrics{finite_number(*rtt, "rtt_ms", maximum, location),
                                                         finite_number(*jitter, "jitter_ms", maximum, location)};
    }
    if (!entry.at("age_ms").is_null())
    {
        // Reserve max() for an unknown last success, even when a remote age saturates.
        constexpr auto maximum = static_cast<std::uint64_t>(Milliseconds::max().count() - 1);
        assessment.last_success_age = Milliseconds(std::min(config::require_unsigned(entry, "age_ms"), maximum));
    }
    if (entry.contains("mtu") && !entry.at("mtu").is_null())
    {
        const auto mtu = config::require_unsigned(entry, "mtu");
        if (mtu < pmtu::minimum || mtu > pmtu::maximum)
        {
            throw std::invalid_argument("invalid link MTU");
        }
        link.mtu = static_cast<std::uint16_t>(mtu);
    }
    assessment.quality = parse_quality(entry.at("quality"));
    return link;
}

std::uint64_t milliseconds(std::chrono::steady_clock::duration duration) noexcept
{
    if (duration <= std::chrono::steady_clock::duration::zero())
    {
        return 0;
    }
    const auto value = std::chrono::duration_cast<std::chrono::milliseconds>(duration).count();
    return static_cast<std::uint64_t>(value);
}

njson link_json(const ProbeSet::Metric &link, std::uint64_t elapsed_ms = 0)
{
    const auto &assessment = link.assessment;
    const auto &rtt = assessment.metrics.rtt;
    njson age = nullptr;
    if (assessment.last_success_age != std::chrono::milliseconds::max())
        age = static_cast<std::uint64_t>(assessment.last_success_age.count()) + elapsed_ms;
    return {{"destination", link.node_id},
            {"rtt_ms", rtt ? njson(rtt->mean_ms) : njson(nullptr)},
            {"jitter_ms", rtt ? njson(rtt->jitter_ms) : njson(nullptr)},
            {"loss_rate", assessment.metrics.loss_rate},
            {"transmitted", link.transmitted},
            {"received", assessment.total_received},
            {"completed", assessment.total_completed},
            {"age_ms", std::move(age)},
            {"mtu", link.mtu ? njson(link.mtu) : njson(nullptr)},
            {"quality", quality_json(assessment.quality)}};
}
} // namespace

void Topology::validate_snapshot(const njson &params, std::string_view location)
{
    config::require_unsigned(params, "request_id", true);
    config::require_unsigned(params, "epoch", true);
    config::require_unsigned(params, "snapshot_version", true);
    config::require_unsigned(params, "created_age_ms");
    const auto nodes = params.find("nodes");
    const auto links = params.find("links");
    if (nodes == params.end() || !nodes->is_array() || links == params.end() || !links->is_array())
    {
        throw std::invalid_argument(std::string(location) + ".nodes and links must be arrays");
    }
    for (const auto &node : *nodes)
    {
        config::required_string(node, "node_id", location);
        NodeAddress::from_params(node, location);
        if (const auto &available = node.at("available"); !available.is_null())
            finite_number(available, "available", 1.0, location);
        const auto report_age = node.find("report_age_ms");
        if (report_age == node.end() || (!report_age->is_null() && !report_age->is_number_unsigned()))
        {
            throw std::invalid_argument(std::string(location) + ".nodes.report_age_ms is invalid");
        }
        for (const auto field :
             {"control_queue_delay_us", "transfer_tcp_queue_delay_us", "transfer_udp_queue_delay_us"})
        {
            const auto value = node.find(field);
            if (value == node.end() || (!value->is_null() && !value->is_number_unsigned()))
            {
                throw std::invalid_argument(std::string(location) + ".nodes queue delay is invalid");
            }
        }
    }
    for (const auto &link : *links)
    {
        config::required_string(link, "source", location);
        static_cast<void>(parse_link(link, location));
    }
}

Topology::Topology(asio::io_context &io_context, std::string node_id, bool master, ClusterMgr &cluster_mgr,
                   const NodeMetrics &metrics, NodeJournal *journal)
    : io_context_(io_context), node_id_(std::move(node_id)), master_(master), cluster_mgr_(cluster_mgr),
      metrics_(metrics), journal_(journal), wake_timer_(io_context), finished_(io_context.get_executor()), probes_(io_context)
{
    if (node_id_.empty())
    {
        throw std::invalid_argument("Topology requires a node ID");
    }
}

void Topology::start()
{
    if (state_ != State::Created)
    {
        throw std::logic_error("Topology can only be started once");
    }
    state_ = State::Running;
    try
    {
        asio::co_spawn(io_context_, run(), [this](std::exception_ptr error) {
            drain_error_ = error;
            if (error)
            {
                PROXY_ERROR_PRINT("Topology close failed reason=%s", exception_description(error).c_str());
            }
            finished_.notify_all();
        });
    }
    catch (...)
    {
        state_ = State::Stopped;
        finished_.notify_all();
        throw;
    }
}

asio::awaitable<void> Topology::close()
{
    co_await asio::this_coro::reset_cancellation_state(asio::disable_cancellation());
    if (state_ == State::Created)
    {
        state_ = State::Stopped;
        finished_.notify_all();
    }
    else if (state_ == State::Running)
    {
        state_ = State::Stopping;
        probes_.stop();
        wake();
    }
    co_await finished_.wait();
    if (drain_error_)
    {
        std::rethrow_exception(drain_error_);
    }
}

bool Topology::is_master() const noexcept
{
    return master_;
}

std::string_view Topology::master_id() const noexcept
{
    return master_id_;
}

bool Topology::update_members(const njson &params)
{
    const auto source = config::required_string(params, "source", "topology.members");
    const auto master = config::required_string(params, "master", "topology.members");
    if (source != master)
    {
        throw std::invalid_argument("topology.members source does not match master");
    }
    if ((master_ && master != node_id_) || (!master_id_.empty() && master != master_id_))
    {
        throw std::invalid_argument("topology.members changed the cluster master");
    }
    const auto epoch = config::require_unsigned(params, "epoch", true);
    const auto version = config::require_unsigned(params, "version", true);
    if (epoch == epoch_ && version <= members_version_)
    {
        return false;
    }

    const auto raw_members = params.find("members");
    if (raw_members == params.end() || !raw_members->is_array() || raw_members->empty())
    {
        throw std::invalid_argument("topology.members.members must be a non-empty array");
    }
    std::map<std::string, NodeAddress> members;
    for (const auto &entry : *raw_members)
    {
        const auto id = config::required_string(entry, "node_id", "topology.members");
        auto address = NodeAddress::from_params(entry, "topology.members");
        if (!members.emplace(id, std::move(address)).second)
        {
            throw std::invalid_argument("topology.members contains a duplicate node_id");
        }
    }
    if (!members.contains(node_id_) || !members.contains(master))
    {
        throw std::invalid_argument("topology.members does not contain this node and master");
    }

    if (journal_)
    {
        for (const auto &[id, address] : members_)
            if (!members.contains(id))
            {
                link_levels_.erase(id);
                journal_->record(NodeJournal::Level::Warn, "cluster.member_left", {id});
            }
        for (const auto &[id, address] : members)
            if (id != node_id_ && !members_.contains(id))
                journal_->record(NodeJournal::Level::Info, "cluster.member_joined", {id});
    }
    epoch_ = epoch;
    members_version_ = version;
    master_id_ = master;
    members_ = std::move(members);
    reports_.clear();
    report_sequence_ = 0;
    ProbeSet::Targets targets;
    const auto &local = members_.at(node_id_);
    for (const auto &[id, member] : members_)
        if (id != node_id_)
            targets.emplace(id, member.address_for(local));
    probes_.set_targets(std::move(targets));
    snapshot_.reset();
    wake();
    return true;
}

void Topology::update_report(const njson &params)
{
    if (!master_)
    {
        return;
    }
    const auto source = config::required_string(params, "source", "topology.report");
    if (!members_.contains(source) || config::require_unsigned(params, "epoch", true) != epoch_ ||
        config::require_unsigned(params, "members_version", true) != members_version_)
    {
        return;
    }
    const auto sequence = config::require_unsigned(params, "sequence", true);
    const auto previous = reports_.lower_bound(source);
    const bool known = previous != reports_.end() && previous->first == source;
    if (known && sequence <= previous->second.sequence)
    {
        return;
    }

    Report report;
    report.sequence = sequence;
    report.received_at = Clock::now();
    report.control_queue_delay_us = queue_delay(params, "control_queue_delay_us", "topology.report");
    report.transfer_tcp_queue_delay_us = queue_delay(params, "transfer_tcp_queue_delay_us", "topology.report");
    report.transfer_udp_queue_delay_us = queue_delay(params, "transfer_udp_queue_delay_us", "topology.report");
    report.available = finite_number(params.at("available"), "available", 1.0, "topology.report");

    const auto raw_links = params.find("links");
    if (raw_links == params.end() || !raw_links->is_array())
    {
        throw std::invalid_argument("topology.report.links must be an array");
    }
    std::set<std::string> destinations;
    report.links.reserve(raw_links->size());
    for (const auto &entry : *raw_links)
    {
        auto link = parse_link(entry, "topology.report");
        if (link.node_id == source || !members_.contains(link.node_id) || !destinations.insert(link.node_id).second)
        {
            throw std::invalid_argument("topology.report contains an invalid destination");
        }
        report.links.push_back(std::move(link));
    }
    if (known)
        previous->second = std::move(report);
    else
        reports_.emplace_hint(previous, source, std::move(report));
    snapshot_.reset();
}

asio::awaitable<void> Topology::run()
{
    auto next_report = Clock::now();
    try
    {
        while (state_ == State::Running)
        {
            if (!co_await probes_.refresh())
            {
                continue;
            }
            if (state_ != State::Running)
            {
                break;
            }

            const auto now = Clock::now();
            if (now >= next_report)
            {
                publish_report();
                next_report = now + report_interval;
            }
            wake_timer_.expires_at(next_report);
            auto [error] = co_await wake_timer_.async_wait(use_nothrow_awaitable);
            if (error && error != asio::error::operation_aborted)
            {
                throw asio::system_error(error, "Topology timer failed");
            }
        }
    }
    catch (...)
    {
        if (journal_)
            journal_->record(NodeJournal::Level::Error, "topology.failed", {"Topology reporting stopped"});
        PROXY_ERROR_PRINT("Topology failed reason=%s", exception_description(std::current_exception()).c_str());
    }

    co_await probes_.close();
    state_ = State::Stopped;
}

// A sustained condition emits one event, followed by an update on escalation,
// downgrade or recovery. Skip unmeasured queues and links without completed probes.
void Topology::record_health(double available, const std::array<std::uint32_t, 3> &queues,
                             const std::vector<ProbeSet::Metric> &samples)
{
    using Level = NodeJournal::Level;
    const auto bandwidth = available < .1 ? Level::Error : available < .3 ? Level::Warn : Level::Info;
    if (bandwidth != bandwidth_level_)
    {
        bandwidth_level_ = bandwidth;
        journal_->record(bandwidth, bandwidth == Level::Info ? "bandwidth.recovered" : "bandwidth.low",
                         {"Remaining capacity ", std::to_string(static_cast<int>(available * 100)), "%"});
    }
    constexpr std::array names{"Control", "TCP", "UDP"};
    for (std::size_t i = 0; i < queues.size(); ++i)
    {
        if (queues[i] == std::numeric_limits<std::uint32_t>::max())
            continue;
        const auto level = queues[i] >= 100000 ? Level::Error : queues[i] >= 10000 ? Level::Warn : Level::Info;
        if (level != queue_levels_[i])
        {
            queue_levels_[i] = level;
            journal_->record(level, level == Level::Info ? "queue.recovered" : "queue.delay",
                             {names[i], " queue ", std::to_string(queues[i]), " µs"});
        }
    }
    for (const auto &sample : samples)
    {
        const auto &a = sample.assessment;
        const auto &rtt = a.metrics.rtt;
        if (!a.total_completed)
            continue;
        const bool lost = !rtt || a.last_success_age >= std::chrono::seconds(45);
        const auto level = lost || !a.quality.usable || a.metrics.loss_rate >= .1 ? Level::Error
            : a.metrics.loss_rate >= .01 || rtt->mean_ms >= 200 || rtt->jitter_ms >= 50 ? Level::Warn : Level::Info;
        auto &previous = link_levels_[sample.node_id];
        if (previous != level)
        {
            previous = level;
            if (level == Level::Info)
                journal_->record(level, "link.recovered", {sample.node_id});
            else if (lost)
                journal_->record(level, "link.degraded", {"No recent reply · ", sample.node_id});
            else
            {
                char measurement[96];
                std::snprintf(measurement, sizeof(measurement), "%sRTT %.1f ms, jitter %.1f ms, loss %.1f%%",
                              a.quality.usable ? "" : "Unusable · ", rtt->mean_ms, rtt->jitter_ms, a.metrics.loss_rate * 100);
                journal_->record(level, "link.degraded", {measurement, " · ", sample.node_id});
            }
        }
    }
}

void Topology::publish_report()
{
    if (!epoch_)
        return;

    const auto delays = metrics_.queue_delays();
    auto samples = probes_.metrics();
    if (journal_)
        record_health(metrics_.available(), {delays.control_queue_delay_us, delays.transfer_tcp_queue_delay_us,
                                             delays.transfer_udp_queue_delay_us}, samples);
    ++report_sequence_;
    if (master_)
    {
        reports_.insert_or_assign(node_id_, Report{report_sequence_, Clock::now(), delays.control_queue_delay_us,
                                                   delays.transfer_tcp_queue_delay_us, delays.transfer_udp_queue_delay_us,
                                                   metrics_.available(), std::move(samples)});
        snapshot_.reset();
        return;
    }

    njson links = njson::array();
    for (const auto &metric : samples)
        links.push_back(link_json(metric));
    cluster_mgr_.send(master_id_, CtrlMessage{CtrlCommand::TopologyReport,
                                              njson{{"epoch", epoch_},
                                                    {"members_version", members_version_},
                                                    {"sequence", report_sequence_},
                                                    {"control_queue_delay_us", delays.control_queue_delay_us},
                                                    {"transfer_tcp_queue_delay_us", delays.transfer_tcp_queue_delay_us},
                                                    {"transfer_udp_queue_delay_us", delays.transfer_udp_queue_delay_us},
                                                    {"available", metrics_.available()},
                                                    {"links", std::move(links)}}});
}

void Topology::rebuild_snapshot()
{
    const auto now = Clock::now();
    Snapshot next;
    next.created_at = now;

    for (const auto &[id, address] : members_)
    {
        auto node = address.to_params();
        node["node_id"] = id;
        const auto report = reports_.find(id);
        if (report == reports_.end() || now - report->second.received_at >= report_expiry)
        {
            node["report_age_ms"] = nullptr;
            node["control_queue_delay_us"] = nullptr;
            node["transfer_tcp_queue_delay_us"] = nullptr;
            node["transfer_udp_queue_delay_us"] = nullptr;
            node["available"] = nullptr;
        }
        else
        {
            const auto elapsed_ms = milliseconds(now - report->second.received_at);
            node["report_age_ms"] = elapsed_ms;
            node["control_queue_delay_us"] = report->second.control_queue_delay_us;
            node["transfer_tcp_queue_delay_us"] = report->second.transfer_tcp_queue_delay_us;
            node["transfer_udp_queue_delay_us"] = report->second.transfer_udp_queue_delay_us;
            node["available"] = report->second.available;
            for (const auto &link : report->second.links)
            {
                auto entry = link_json(link, elapsed_ms);
                entry["source"] = id;
                next.links.push_back(std::move(entry));
            }
        }
        next.nodes.push_back(std::move(node));
    }
    snapshot_ = std::move(next);
    ++snapshot_version_;
}

std::optional<CtrlMessage> Topology::snapshot_message(std::uint64_t request_id)
{
    if (!master_ || !epoch_)
        return std::nullopt;
    if (!snapshot_)
        rebuild_snapshot();
    return CtrlMessage{CtrlCommand::TopologySnapshot,
                       njson{{"request_id", request_id},
                             {"epoch", epoch_},
                             {"snapshot_version", snapshot_version_},
                             {"created_age_ms", milliseconds(Clock::now() - snapshot_->created_at)},
                             {"nodes", snapshot_->nodes},
                             {"links", snapshot_->links}}};
}

void Topology::wake() noexcept
{
    try
    {
        wake_timer_.cancel();
    }
    catch (...)
    {
    }
}
