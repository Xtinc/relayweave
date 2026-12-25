#include "node_journal.h"
#include "random_id.h"
#include <algorithm>

NodeJournal::NodeJournal(asio::any_io_executor control)
    : control_(std::move(control)), instance_(generate_random_id())
{
}

void NodeJournal::record(Level level, std::string_view code, std::initializer_list<std::string_view> detail) noexcept
{
    using namespace std::chrono;
    auto &entry = ring_[(next_ - 1) % capacity];
    entry.time_ms = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
    entry.uptime_ms = duration_cast<milliseconds>(steady_clock::now() - started_).count();
    entry.level = level;
    const auto length = std::min(code.size(), max_code);
    code.copy(entry.code, length);
    entry.code[length] = 0;

    // Parts are static text or validated protocol strings. Clip on UTF-8
    // boundaries and keep each event on one line.
    std::size_t used = 0;
    for (const auto part : detail)
    {
        auto take = std::min(part.size(), max_detail - used);
        while (take && take < part.size() && (part[take] & 0xc0) == 0x80)
            --take;
        for (std::size_t i = 0; i < take; ++i)
            entry.detail[used++] = static_cast<unsigned char>(part[i]) < 32 ? ' ' : part[i];
        if (take < part.size())
            break;
    }
    entry.detail[used] = 0;
    ++next_;
}

void NodeJournal::record_blacklist(std::string_view listener, asio::ip::address_v4 source,
                                   PeerBlacklist::Result result)
{
    switch (result)
    {
    case PeerBlacklist::Result::None:
        return;
    case PeerBlacklist::Result::Banned:
        record(Level::Warn, "blacklist.ban",
               {"listener=", listener, " ip=", source.to_string(), " failures=",
                std::to_string(PeerBlacklist::failure_limit), " rounds=", std::to_string(PeerBlacklist::initial_rounds)});
        return;
    case PeerBlacklist::Result::Full:
        record(Level::Error, "blacklist.full",
               {"listener=", listener, " limit=", std::to_string(PeerBlacklist::capacity)});
        return;
    }
}

void NodeJournal::post_blacklist(std::string_view listener, asio::ip::address_v4 source,
                                 PeerBlacklist::Result result)
{
    if (result == PeerBlacklist::Result::None)
        return;

    // The listener can be gone by the time control_io runs this write.
    asio::post(control_, [this, name = std::string(listener), source, result] {
        record_blacklist(name, source, result);
    });
}

void NodeJournal::validate_query(const njson &cursors)
{
    if (!cursors.is_object())
        throw std::invalid_argument("journal_after must be an object");
    for (const auto &[node, cursor] : cursors.items())
    {
        if (node.empty())
            throw std::invalid_argument("Missing journal node ID");
        config::reject_unknown_fields(cursor, {"instance", "seq"}, "journal cursor");
        config::require_unsigned(cursor, "instance", true);
        config::require_unsigned(cursor, "seq");
    }
}

njson NodeJournal::report(const njson &cursors, const std::string &node_id) const
{
    const auto dropped = next_ > capacity ? next_ - 1 - capacity : 0;
    auto first = dropped + 1;
    const auto cursor = cursors.find(node_id);
    if (cursor != cursors.end() && config::require_unsigned(*cursor, "instance", true) == instance_)
    {
        const auto since = config::require_unsigned(*cursor, "seq");
        first = since >= next_ ? next_ : std::max(first, since + 1);
    }
    auto entries = njson::array();
    for (auto seq = first; seq < next_; ++seq)
    {
        const auto &entry = ring_[(seq - 1) % capacity];
        const char *level = entry.level == Level::Info ? "info" : entry.level == Level::Warn ? "warn" : "error";
        entries.push_back({{"seq", seq}, {"time_ms", entry.time_ms}, {"uptime_ms", entry.uptime_ms},
                           {"level", level}, {"code", entry.code}, {"detail", entry.detail}});
    }
    return {{"instance", instance_}, {"next_seq", next_}, {"dropped", dropped}, {"entries", std::move(entries)}};
}

void NodeJournal::validate_report(const njson &report)
{
    using namespace config;
    reject_unknown_fields(report, {"instance", "next_seq", "dropped", "entries"}, "journal");
    require_unsigned(report, "instance", true);
    const auto next = require_unsigned(report, "next_seq", true);
    const auto dropped = require_unsigned(report, "dropped");
    const auto &entries = report.at("entries");
    if (!entries.is_array() || entries.size() > std::min<std::uint64_t>(next - 1, capacity) ||
        dropped != (next > capacity ? next - 1 - capacity : 0))
        throw std::invalid_argument("Invalid journal window");
    auto seq = next - entries.size();
    for (const auto &entry : entries)
    {
        reject_unknown_fields(entry, {"seq", "time_ms", "uptime_ms", "level", "code", "detail"}, "journal entry");
        require_unsigned(entry, "time_ms");
        require_unsigned(entry, "uptime_ms");
        const auto level = required_string(entry, "level", "journal entry");
        if (require_unsigned(entry, "seq", true) != seq++ ||
            (level != "info" && level != "warn" && level != "error") ||
            required_string(entry, "code", "journal entry").size() > max_code ||
            required_string(entry, "detail", "journal entry").size() > max_detail)
            throw std::invalid_argument("Invalid journal entry");
    }
}
