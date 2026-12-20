#include "registry_mgr.h"
#include "node_journal.h"
#include <cassert>

RegistryMgr::Diagnostic RegistryMgr::describe(Result result)
{
    using enum Result;
    switch (result)
    {
    case Result::NameConflict:
        return {"name_conflict", "service name is already registered"};
    case Result::SessionLimitReached:
        return {"session_limit", "session service capacity reached"};
    case Result::GlobalLimitReached:
        return {"global_limit", "service capacity reached"};
    case Result::RegistryStopped:
        return {"registry_stopped", "server stopping"};
    case Result::Registered:
        return {"registered", "service registered"};
    default:
        break;
    }
    return {"unknown", "unknown"};
}

RegistryMgr::RegistryMgr(std::size_t max_sessions, std::size_t max_services, std::size_t max_services_per_session,
                         NodeJournal &journal)
    : max_sessions_(max_sessions), max_services_(max_services), max_services_per_session_(max_services_per_session),
      journal_(journal)
{
}

bool RegistryMgr::full() noexcept
{
    return stopped_ || sessions_.size() >= max_sessions_;
}

std::size_t RegistryMgr::session_count() noexcept
{
    return sessions_.size();
}

RegistryMgr::SessionId RegistryMgr::add(const ControlSessionPtr &session)
{
    assert(session && !full());
    SessionId id;
    do
    {
        id = generate_random_id();
    } while (!sessions_.try_emplace(id, session).second);
    return id;
}

void RegistryMgr::remove(SessionId id) noexcept
{
    services_.erase_secondary(id, [this](const auto &name, const ServiceEntry &entry) noexcept {
        journal_.record(NodeJournal::Level::Info, "service.removed", {name, "/", relay_protocol_name(entry.protocol)});
    });
    sessions_.erase(id);
}

ControlSessionPtr RegistryMgr::find_session(SessionId id) const
{
    const auto entry = sessions_.find(id);
    return entry == sessions_.end() ? ControlSessionPtr{} : entry->second.lock();
}

RegistryMgr::Result RegistryMgr::register_service(SessionId id, const std::string &service, RelayProtocol protocol)
{
    if (!sessions_.contains(id))
        return Result::RegistryStopped;

    // A full registry still accepts an identical registration and reports conflicts by name.
    const auto before = services_.size();
    const bool full = before >= max_services_;
    const auto *entry = services_.try_emplace(service, id, full ? 0 : max_services_per_session_, protocol);
    if (!entry)
    {
        // Only global capacity can recover while the same session remains registered.
        if (full && services_.group_size(id) < max_services_per_session_)
            return Result::GlobalLimitReached;
        return Result::SessionLimitReached;
    }
    if (services_.size() != before)
        journal_.record(NodeJournal::Level::Info, "service.registered", {service, "/", relay_protocol_name(protocol)});
    return entry->secondary == id && entry->value.protocol == protocol ? Result::Registered : Result::NameConflict;
}

bool RegistryMgr::has_service(const std::string &service, RelayProtocol protocol) const
{
    const auto *entry = services_.find(service);
    return entry && entry->value.protocol == protocol && find_session(entry->secondary);
}

std::optional<RegistryMgr::Service> RegistryMgr::find_service(const std::string &service)
{
    const auto *entry = services_.find(service);
    if (!entry)
        return std::nullopt;
    auto session = find_session(entry->secondary);
    if (!session)
        return std::nullopt;
    return Service{{"", entry->secondary, std::string(session->peer())}, entry->value.protocol, entry->value.traffic};
}

double RegistryMgr::sample_traffic(ServiceTraffic::TimePoint now)
{
    double total = 0;
    services_.for_each([&](const auto &, const ServiceEntry &service) {
        service.traffic->sample(now);
        total += static_cast<double>(service.traffic->rx_bytes_per_second());
    });
    return total;
}

njson RegistryMgr::traffic_report()
{
    njson report = njson::array();
    services_.for_each([&](const std::string &name, const ServiceEntry &service) {
        report.push_back(njson{{"service", name},
                               {"protocol", relay_protocol_name(service.protocol)},
                               {"rx_bytes", service.traffic->rx.total()},
                               {"tx_bytes", service.traffic->tx.total()},
                               {"rx_bytes_per_second", service.traffic->rx_bytes_per_second()},
                               {"tx_bytes_per_second", service.traffic->tx_bytes_per_second()},
                               {"accessors", service.traffic->accessors()}});
    });
    return report;
}

std::vector<std::string> RegistryMgr::service_names()
{
    std::vector<std::string> names;
    names.reserve(services_.size());
    services_.for_each([&](const std::string &name, const auto &) { names.push_back(name); });
    return names;
}

void RegistryMgr::stop()
{
    stopped_ = true;

    for (const auto &[_, session_entry] : sessions_)
    {
        if (auto session = session_entry.lock())
        {
            session->disconnect();
        }
    }
    services_.clear();
    sessions_.clear();
}
