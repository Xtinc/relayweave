#include "node_journal.h"
#include "random_id.h"
#include <iostream>
#include <limits>
#include <type_traits>

static_assert(!std::is_copy_constructible_v<NodeJournal>);
static_assert(!std::is_copy_assignable_v<NodeJournal>);
static_assert(!std::is_move_constructible_v<NodeJournal>);
static_assert(!std::is_move_assignable_v<NodeJournal>);

static void require(bool ok, const char *message)
{
    if (!ok)
        throw std::runtime_error(message);
}

int main()
{
    try
    {
        require(generate_random_id() != 0, "Protocol ID generator returned zero");
        asio::io_context control;
        NodeJournal journal(control.get_executor());
        const auto empty = journal.report(njson::object(), "a");
        NodeJournal::validate_report(empty);
        require(empty.at("entries").empty() && empty.at("next_seq") == 1, "Initial state");
        for (std::size_t i = 0; i < NodeJournal::capacity + 2; ++i)
            journal.record(NodeJournal::Level::Info, "node.test", {"ok"});
        journal.record(NodeJournal::Level::Error, "relay.failed", {std::string(191, 'x'), "中"});
        const auto all = journal.report(njson::object(), "a");
        NodeJournal::validate_report(all);
        require(all.at("dropped") == 3 && all.at("entries").size() == 256 &&
                all.at("entries").front().at("seq") == 4, "Overwritten window");
        njson cursors{{"a", {{"instance", all.at("instance")}, {"seq", 258U}}}};
        NodeJournal::validate_query(cursors);
        const auto delta = journal.report(cursors, "a");
        NodeJournal::validate_report(delta);
        const auto &last = delta.at("entries").back();
        require(delta.at("entries").size() == 1 && last.at("seq") == 259 && last.at("level") == "error" &&
                last.at("detail") == std::string(191, 'x'), "Cursor or UTF-8 clipping");
        cursors["a"]["seq"] = std::numeric_limits<std::uint64_t>::max();
        require(journal.report(cursors, "a").at("entries").empty(), "Cursor overflow");
        NodeJournal restarted(control.get_executor());
        restarted.record(NodeJournal::Level::Info, "node.started", {"Restarted"});
        require(restarted.report(cursors, "a").at("entries").size() == 1, "Restart lost events");
        // The journal remains alive after the listener's name goes out of scope.
        {
            std::string listener = "nodelink-tcp";
            const auto source = asio::ip::make_address_v4("192.0.2.1");
            restarted.post_blacklist(listener, source, PeerBlacklist::Result::None);
            restarted.post_blacklist(listener, source, PeerBlacklist::Result::Full);
            listener.clear();
        }
        const auto before = restarted.report(njson::object(), "a");
        require(before.at("next_seq") == 2, "Posted event was recorded inline");
        require(control.run() == 1, "Expected only the capacity event to schedule a write");
        cursors["a"] = {{"instance", before.at("instance")}, {"seq", 1U}};
        const auto next = restarted.report(cursors, "a");
        NodeJournal::validate_report(next);
        const auto &posted = next.at("entries").at(0);
        require(next.at("next_seq") == 3 && posted.at("code") == "blacklist.full" &&
                    posted.at("detail") == "listener=nodelink-tcp limit=16384",
                "Posted event did not share the control journal or retain its listener name");

        auto bad = all;
        bad["entries"][0]["seq"] = 7U;
        try
        {
            NodeJournal::validate_report(bad);
            throw std::runtime_error("Accepted a gap");
        }
        catch (const std::invalid_argument &) {}
    }
    catch (const std::exception &e)
    {
        std::cerr << e.what() << '\n';
        return 1;
    }
}
