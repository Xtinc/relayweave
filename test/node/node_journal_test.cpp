#include "node_journal.h"
#include <iostream>
#include <limits>

static void require(bool ok, const char *message)
{
    if (!ok)
        throw std::runtime_error(message);
}

int main()
{
    try
    {
        NodeJournal journal;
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
        NodeJournal restarted;
        restarted.record(NodeJournal::Level::Info, "node.started", {"Restarted"});
        require(restarted.report(cursors, "a").at("entries").size() == 1, "Restart lost events");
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
