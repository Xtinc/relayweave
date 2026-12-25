#ifndef RELAYWEAVE_NODE_JOURNAL_H
#define RELAYWEAVE_NODE_JOURNAL_H

#include "tls_channel.h"
#include <array>
#include <chrono>
#include <initializer_list>

/**
 * RelayNode owns one journal. Its owner keeps the node alive until the data
 * workers exit and control_io drains. Standalone journals follow the same order.
 * Only post_blacklist may run on data executors. All other operations require
 * control_io or exclusive access while workers are inactive.
 */
class NodeJournal
{
  public:
    enum class Level { Info, Warn, Error };
    static constexpr std::size_t capacity = 256;
    static constexpr std::size_t max_detail = 192;

    explicit NodeJournal(asio::any_io_executor control);
    NodeJournal(const NodeJournal &) = delete;
    NodeJournal &operator=(const NodeJournal &) = delete;
    NodeJournal(NodeJournal &&) = delete;
    NodeJournal &operator=(NodeJournal &&) = delete;

    void record(Level level, std::string_view code, std::initializer_list<std::string_view> detail) noexcept;
    void record_blacklist(std::string_view listener, asio::ip::address_v4 source, PeerBlacklist::Result result);
    void post_blacklist(std::string_view listener, asio::ip::address_v4 source, PeerBlacklist::Result result);

    // journal_after is an opt-in map keyed by Node ID. A different instance
    // requests the complete retained window, even when the old cursor is larger.
    static void validate_query(const njson &cursors);
    njson report(const njson &cursors, const std::string &node_id) const;
    static void validate_report(const njson &report);

  private:
    static constexpr std::size_t max_code = 48;
    struct Entry
    {
        std::uint64_t time_ms, uptime_ms;
        Level level;
        char code[max_code + 1];
        char detail[max_detail + 1];
    };
    asio::any_io_executor control_;
    const std::uint64_t instance_;
    const std::chrono::steady_clock::time_point started_ = std::chrono::steady_clock::now();
    std::uint64_t next_ = 1;
    std::array<Entry, capacity> ring_{};
};

#endif
