#ifndef RELAYWEAVE_NODE_JOURNAL_H
#define RELAYWEAVE_NODE_JOURNAL_H

#include "message.h"
#include <initializer_list>

/**
 * Recent operational events for one Node. Like RegistryMgr this is owned by
 * control_io. Bootstrap may record before the workers start. Never called
 * from transfer executors. Recording needs no I/O or heap allocation.
 */
class NodeJournal
{
  public:
    enum class Level { Info, Warn, Error };
    static constexpr std::size_t capacity = 256;
    static constexpr std::size_t max_detail = 192;

    NodeJournal();
    void record(Level level, std::string_view code, std::initializer_list<std::string_view> detail) noexcept;

    // journal_after is an opt-in map keyed by Node ID. A different instance
    // requests the complete retained window, even when the old cursor is larger.
    static void validate_query(const njson &cursors);
    njson report(const njson &cursors, const std::string &node_id) const;
    static void validate_report(const njson &report);

  private:
    using Clock = std::chrono::steady_clock;
    static constexpr std::size_t max_code = 48;
    struct Entry
    {
        std::uint64_t time_ms, uptime_ms;
        Level level;
        char code[max_code + 1];
        char detail[max_detail + 1];
    };
    const Clock::time_point started_ = Clock::now();
    const std::uint64_t instance_;
    std::uint64_t next_ = 1;
    std::array<Entry, capacity> ring_{};
};

#endif
