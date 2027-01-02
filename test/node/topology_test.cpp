#include "node_address_fixture.h"
#include "node_fixture.h"
#include "topology.h"
#include "node_journal.h"
#include "node_control.h"
#include "member_access.h"

#include <iostream>

TEST_MEMBER(Topology, probes_)
TEST_MEMBER(Topology, publish_report)
TEST_MEMBER(Topology, record_health)
TEST_MEMBER(ProbeSet, targets_)

namespace
{
void require(bool value, const char *reason)
{
    if (!value)
    {
        throw std::runtime_error(reason);
    }
}

njson link(std::string destination, double rtt, double jitter, double loss)
{
    return njson{{"destination", std::move(destination)},
                 {"rtt_ms", rtt},
                 {"jitter_ms", jitter},
                 {"loss_rate", loss},
                 {"transmitted", std::uint64_t{20}},
                 {"received", std::uint64_t{19}},
                 {"completed", std::uint64_t{20}},
                 {"age_ms", std::uint64_t{100}},
                 {"mtu", 1300u},
                 {"quality", quality_json(LinkQuality::Summary{rtt, 0.8, true})}};
}

njson report(std::string source, std::uint64_t sequence, njson links, std::uint32_t delay)
{
    return njson{{"source", std::move(source)},
                 {"epoch", std::uint64_t{101}},
                 {"members_version", std::uint64_t{7}},
                 {"sequence", sequence},
                 {"control_queue_delay_us", delay},
                 {"transfer_tcp_queue_delay_us", delay + 1},
                 {"transfer_udp_queue_delay_us", delay + 2},
                 {"available", 1.0},
                 {"links", std::move(links)}};
}
} // namespace

int main()
{
    const char *stage = "initialise";
    try
    {
        asio::io_context control_io(1);
        asio::io_context tcp_io(1);
        asio::io_context udp_io(1);
        TestClusterDataIO cluster_data;
        auto settings = make_test_node_config();
        settings.cluster.node_id = "master";
        settings.control.address = settings.tcp.address = settings.datagram.address =
            "127.0.0.1";
        asio::ssl::context context(asio::ssl::context::tls);
        context.use_certificate_chain_file(settings.certificate_chain.string());
        context.use_private_key_file(settings.private_key.string(), asio::ssl::context::pem);
        context.load_verify_file(settings.server_ca_file.string());

        stage = "construct RelayNode";
        RelayNode owner(control_io, tcp_io, udp_io, cluster_data.io, context, settings);
        stage = "construct topology";
        auto &cluster = test_node::cluster(owner);
        auto &metrics = test_node::metrics(owner);
        NodeJournal journal(control_io.get_executor());
        Topology topology(control_io, settings.cluster, cluster, metrics, journal);

        stage = "journal severity transitions";
        ProbeSet::Metric probe{"slave", 20, {}};
        probe.assessment.total_completed = 20;
        probe.assessment.last_success_age = std::chrono::milliseconds(5);
        probe.assessment.metrics.rtt = LinkQuality::RttMetrics{35, 1};
        probe.assessment.quality.usable = true;
        const auto sample = [&](double available, std::uint32_t delay, double loss) {
            probe.assessment.metrics.loss_rate = loss;
            test_access::Topology_record_health(topology, available,
                std::array<std::uint32_t, 3>{delay, 0, UINT32_MAX}, std::vector{probe});
        };
        sample(.25, 0, .01);
        sample(.25, 0, .01);
        sample(.05, 0, .10);
        sample(.75, 0, 0);
        const auto events = journal.report(njson::object(), "master").at("entries");
        require(events.size() == 6 && events[0]["level"] == "warn" && events[1]["code"] == "link.degraded" &&
                events[3]["level"] == "error" && events[4]["code"] == "bandwidth.recovered" &&
                events[5]["code"] == "link.recovered", "Health event repetition or recovery error");

        stage = "journal delay threshold";
        const auto delay_sample = [&](std::uint32_t queue_us, double rtt_ms) {
            probe.assessment.metrics.rtt->mean_ms = rtt_ms;
            sample(.75, queue_us, 0);
        };
        delay_sample(299999, 299.9);
        delay_sample(300000, 300.0);
        require(journal.report(njson::object(), "master").at("entries").size() == events.size(),
                "Delay at or below 300 ms triggered a journal event");
        delay_sample(300001, 300.1);
        delay_sample(300001, 300.1);
        delay_sample(300000, 300.0);
        const auto entries = journal.report(njson::object(), "master").at("entries");
        const auto first = events.size();
        require(entries.size() == first + 4 && entries[first]["code"] == "queue.delay" &&
                entries[first]["level"] == "error" && entries[first + 1]["code"] == "link.degraded" &&
                entries[first + 1]["level"] == "warn" && entries[first + 2]["code"] == "queue.recovered" &&
                entries[first + 3]["code"] == "link.recovered", "Delay threshold crossing or recovery error");

        require(!topology.snapshot_message(54), "Snapshot existed before membership");
        stage = "update members";
        topology.update_members(njson{{"source", "master"},
                                      {"master", "master"},
                                      {"epoch", std::uint64_t{101}},
                                      {"version", std::uint64_t{7}},
                                      {"members", njson::array({test_node_member("master", "192.0.2.1"),
                                                                 test_node_member("slave", "192.0.2.2")})}});
        bool rejected_master_change = false;
        try
        {
            topology.update_members(njson{{"source", "slave"},
                                          {"master", "slave"},
                                          {"epoch", std::uint64_t{102}},
                                          {"version", std::uint64_t{1}},
                                          {"members", njson::array({test_node_member("master", "192.0.2.1"),
                                                                     test_node_member("slave", "192.0.2.2")})}});
        }
        catch (const std::invalid_argument &)
        {
            rejected_master_change = true;
        }
        require(rejected_master_change, "Topology accepted a membership list from a non-master Node");
        stage = "update reports";
        auto master_report = report("master", 1, njson::array({link("slave", 12.0, 1.0, 0.05)}), 11);
        master_report["available"] = 0.25;
        topology.update_report(master_report);
        topology.update_report(report("slave", 1, njson::array({link("master", 15.0, 2.0, 0.10)}), 21));

        stage = "snapshot";
        auto snapshot = topology.snapshot_message(55);
        require(snapshot.has_value(), "Topology snapshot was missing");
        const auto &params = config::message_params(*snapshot);
        Topology::validate_snapshot(params, "topology.snapshot");
        require(params.at("links").at(0).at("mtu") == 1300, "Topology dropped the link PMTU");
        require(params.at("request_id") == 55 && params.at("epoch") == 101,
                "Topology snapshot identity is incorrect");
        require(params.at("nodes").size() == 2 && params.at("links").size() == 2,
                "Topology snapshot did not contain all nodes and directed links");
        require(params.at("nodes").at(0).at("control_queue_delay_us") == 11 &&
                    params.at("nodes").at(1).at("control_queue_delay_us") == 21,
                "Topology snapshot did not preserve Node queue delay");
        require(params.at("nodes").at(0).at("available") == 0.25 &&
                    params.at("nodes").at(1).at("available") == 1.0, "Topology lost bandwidth availability");

        const auto version = params.at("snapshot_version").get<std::uint64_t>();
        require(version == 1, "Reports before the first query should produce a single snapshot");
        topology.update_report(report("slave", 1, njson::array({link("master", 99.0, 9.0, 0.4)}), 99));
        snapshot = topology.snapshot_message(56);
        require(snapshot->params->at("request_id") == 56 && snapshot->params->at("snapshot_version") == version,
                "Duplicate report sequence changed the immutable snapshot");

        stage = "paired RTT diagnostics";
        for (const auto *field : {"rtt_ms", "jitter_ms"})
        {
            auto partial = link("master", 1.0, 0.0, 0.0);
            partial[field] = nullptr;
            bool rejected = false;
            try { topology.update_report(report("slave", 2, njson::array({partial}), 21)); }
            catch (const std::invalid_argument &) { rejected = true; }
            require(rejected, "Report accepted only one RTT statistic");
        }
        auto unknown = link("master", 0.0, 0.0, 1.0);
        unknown["rtt_ms"] = unknown["jitter_ms"] = unknown["age_ms"] = nullptr;
        unknown["received"] = 0U;
        unknown["quality"] = quality_json({});
        topology.update_report(report("slave", 2, njson::array({unknown}), 21));
        snapshot = topology.snapshot_message(57);
        Topology::validate_snapshot(*snapshot->params, "topology.snapshot");
        require(snapshot->params->at("snapshot_version") == version + 1, "New report did not refresh the snapshot");
        auto &links = snapshot->params->at("links");
        require(links[0].at("rtt_ms") == 12.0 && links[0].at("jitter_ms") == 1.0 &&
                    links[1].at("rtt_ms").is_null() && links[1].at("jitter_ms").is_null() &&
                    links[1].at("age_ms").is_null() && links[1].at("loss_rate") == 1.0,
                "Snapshot lost RTT measurements or invented an absent measurement");
        links[1]["jitter_ms"] = 0.0;
        bool rejected_partial = false;
        try { Topology::validate_snapshot(*snapshot->params, "topology.snapshot"); }
        catch (const std::invalid_argument &) { rejected_partial = true; }
        require(rejected_partial, "Snapshot accepted jitter without RTT");

        stage = "local Master report";
        test_access::Topology_publish_report(topology);
        const auto local = topology.snapshot_message(58);
        const auto &local_params = config::message_params(*local);
        Topology::validate_snapshot(local_params, "topology.snapshot");
        const auto &master = local_params.at("nodes").at(0);
        require(local_params.at("snapshot_version") == version + 2 && master.at("available") == metrics.available() &&
                    master.at("control_queue_delay_us") == metrics.queue_delays().control_queue_delay_us &&
                    local_params.at("links").size() == 1 && local_params.at("links")[0].at("source") == "slave",
                "Local publication did not replace only the Master's report");

        stage = "label addresses and probes";
        const auto a = test_node_address({{"default", "192.0.2.1"}, {"vpc-a", "10.20.0.1"}});
        const auto b = test_node_address({{"default", "192.0.2.2"}, {"vpc-a", "10.20.0.2"}});
        const auto c = test_node_address({{"default", "192.0.2.3"}, {"vpc-b", "10.30.0.3"}});
        const auto d = test_node_address("192.0.2.4");
        require(a.address_for(b) == "10.20.0.1" && b.address_for(a) == "10.20.0.2",
                "Same-label members did not select their own label IP");
        require(a.address_for(c) == a.address_for("default") && c.address_for(a) == c.address_for("default") &&
                    a.address_for(d) == a.address_for("default") && d.address_for(a) == d.address_for("default") &&
                    d.address_for(test_node_address("192.0.2.5")) == d.address_for("default"),
                "Cross-label or default members did not select public addresses");
        require(NodeAddress::from_params(a.to_params(), "test") == a, "Member metadata did not round-trip");
        Topology labeled(control_io, settings.cluster, cluster, metrics, journal);
        njson labeled_members = njson::array();
        for (const auto &[id, member] : std::vector<std::pair<std::string, NodeAddress>>{
                 {"master", a}, {"slave", b}, {"other", c}, {"public", d}})
        {
            auto params = member.to_params();
            params["node_id"] = id;
            labeled_members.push_back(std::move(params));
        }
        njson membership{{"source", "master"}, {"master", "master"}, {"epoch", 201U},
                         {"version", 1U}, {"members", labeled_members}};
        require(labeled.update_members(membership), "New membership was ignored");
        require(!labeled.update_members(membership), "Duplicate membership triggered session revalidation");
        const auto &targets = test_access::ProbeSet_targets_(test_access::Topology_probes_(labeled));
        require(targets.at("slave") == "10.20.0.2" && targets.at("other") == "192.0.2.3" &&
                    targets.at("public") == "192.0.2.4" && !targets.contains("master"),
                "Probes did not follow per-peer address selection");
        const auto public_snapshot = labeled.snapshot_message(57);
        for (const auto &node : public_snapshot->params->at("nodes"))
        {
            const auto &member = labeled.members().at(node.at("node_id").get<std::string>());
            require(NodeAddress::from_params(node, "snapshot") == member,
                    "Agent snapshot lost labeled addresses");
        }
        membership["version"] = 2U;
        membership["members"][1]["network_ports"][1]["label"] = "vpc-b";
        require(labeled.update_members(membership), "Updated membership was ignored");
        const auto changed = labeled.snapshot_message(58);
        require(changed->params->at("snapshot_version") == 2, "Membership did not invalidate cached topology");
        membership["version"] = 1U;
        require(!labeled.update_members(membership), "Stale membership triggered session revalidation");
        require(targets.at("slave") == "192.0.2.2", "Label changes did not replace probe targets");
        membership["version"] = 3U;
        membership["members"][1].erase("network_ports");
        bool rejected_legacy = false;
        try { labeled.update_members(membership); }
        catch (const std::exception &) { rejected_legacy = true; }
        require(rejected_legacy && labeled.members().at("slave").address_for("vpc-b") == "10.20.0.2",
                "Legacy membership was accepted or partially applied");

        stage = "stop during topology refresh";
        Topology stopping(control_io, settings.cluster, cluster, metrics, journal);
        stopping.update_members(njson{{"source", "master"}, {"master", "master"}, {"epoch", 301U},
                                      {"version", 1U},
                                      {"members", njson::array({test_node_member("master", "127.0.0.1"),
                                                                test_node_member("slave", "localhost")})}});
        stopping.start();
        // Run after the first refresh starts, before its DNS continuation can publish a report.
        asio::post(control_io, [&] {
            stopping.stop();
            stopping.stop();
        });
        control_io.run();
        const auto stopped = stopping.snapshot_message(59);
        require(stopped && stopped->params->at("nodes").at(0).at("report_age_ms").is_null(),
                "Topology published a report after stop");

        std::cout << "[PASS] topology aggregation, label selection, probes and public snapshots\n";
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << stage << ": " << exception.what() << '\n';
        return 1;
    }
}
