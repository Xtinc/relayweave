#include "node_address_fixture.h"
#include "test_data.h"
#include "relay_agent.h"
#include "routing_fixture.h"
#include <fstream>
#include "link_quality.h"

#include <cmath>
#include <iostream>
#include <limits>
#include <stdexcept>

TEST_MEMBER(ProbeSet, targets_)
TEST_MEMBER(AgentRouting, path_cache_)
TEST_MEMBER(AgentRouting, path_available)
TEST_MEMBER(AgentRouting, snapshot_)

namespace
{
using Json = nlohmann::json;
auto at(int seconds)
{
    return AgentRouting::Clock::time_point(std::chrono::seconds(seconds));
}
void require(bool value, const char *reason)
{
    if (!value)
    {
        throw std::runtime_error(reason);
    }
}
Json edge(std::string from, std::string to, double cost, unsigned age = 0)
{
    LinkQuality::Summary quality;
    quality.cost = cost;
    quality.confidence = 1.0;
    quality.usable = true;
    return {{"source", std::move(from)}, {"destination", std::move(to)}, {"age_ms", age},
            {"quality", quality_json(quality)}};
}
Json snapshot(unsigned request, Json nodes, Json links, unsigned version = 1)
{
    return {{"request_id", request}, {"epoch", 11u}, {"snapshot_version", version}, {"created_age_ms", 100u},
            {"nodes", nodes}, {"links", links}};
}
Json node(std::string id, std::string address)
{
    return {{"node_id", std::move(id)}, {"network_ports", test_node_address(std::move(address)).to_params().at("network_ports")}, {"report_age_ms", 0u}};
}
std::optional<RouteGraph::Path> calculate_path(asio::io_context &io, AgentRouting &routing, std::string_view destination,
                                     std::span<const RouteGraph::Entry> access, AgentRouting::Clock::time_point now)
{
    test_routing::set_measurements(routing, io, access);
    return test_access::AgentRouting_best_path(routing, std::string(destination), now);
}

template <typename Fn> void rejects(Fn function, const char *reason)
{
    bool rejected = false;
    try
    {
        function();
    }
    catch (const std::exception &)
    {
        rejected = true;
    }
    require(rejected, reason);
}

void test_network_selection(asio::io_context &io)
{
    const AgentConfig config{.network_label = "vpc-a"};
    AgentRouting routing(io, config);
    const auto now = AgentRouting::Clock::now();
    auto a = node("A", "192.0.2.1");
    a.update(test_node_address({{"default", "192.0.2.1"}, {"vpc-a", "192.168.1.1"}}).to_params());
    auto b = node("B", "192.0.2.2");
    b.update(test_node_address({{"default", "192.0.2.2"}, {"vpc-a", "192.168.1.2"}}).to_params());
    auto topology = snapshot(1, Json::array({a, b}), Json::array({edge("A", "B", 2.0)}));
    topology["created_age_ms"] = 0u;
    routing.set_required_targets({{"A", "192.0.2.99"}});
    routing.begin_request(1, now);
    auto actions = routing.accept_snapshot(topology, now, "A");
    require(actions && actions->refresh_probes && actions->revalidate_sessions,
            "First snapshot missed probe or session work");
    const auto &targets = test_access::ProbeSet_targets_(test_access::AgentRouting_probes_(routing));
    require(targets.at("A") == "192.168.1.1" && targets.at("B") == "192.168.1.2",
            "Stale discovery or primary host overrode selected topology addresses");
    const std::vector<RouteGraph::Entry> initial{{"A", 1.0}};
    test_routing::set_measurements(routing, io, initial);
    const ServiceKey service{"network-test", RelayProtocol::Tcp};
    require(routing.select_path(service, "B", {}) == std::vector<std::string>({"A", "B"}), "Initial path not cached");
    topology["request_id"] = 2u;
    topology["snapshot_version"] = 2u;
    topology["nodes"][1]["network_ports"][1]["address"] = "192.168.1.3";
    routing.begin_request(2, now);
    actions = routing.accept_snapshot(topology, now, "A");
    require(actions && actions->refresh_probes && !actions->revalidate_sessions &&
                targets.at("B") == "192.168.1.3",
            "Selected address update did not replace the probe target");
    const std::vector<RouteGraph::Entry> changed{{"A", 1.0}, {"B", 0.1}};
    test_routing::set_measurements(routing, io, changed);
    require(routing.select_path(service, "B", {}) == std::vector<std::string>({"B"}),
            "Selected address change retained the old cached path");
    topology["request_id"] = 3u;
    topology["snapshot_version"] = 3u;
    topology["nodes"][1]["network_ports"][1]["label"] = "other";
    routing.begin_request(3, now);
    require(routing.accept_snapshot(topology, now, "A") && targets.at("B") == "192.0.2.2",
            "Missing Agent label did not fall back to default");

    const auto update = [&](unsigned version, std::string_view primary = "A") {
        const auto request = topology["request_id"].get<unsigned>() + 1;
        topology["request_id"] = request;
        topology["snapshot_version"] = version;
        routing.begin_request(request, now);
        actions = routing.accept_snapshot(topology, now, primary);
        require(actions.has_value(), "Snapshot update rejected");
    };
    topology["links"][0]["age_ms"] = 500u;
    update(4);
    require(!actions->refresh_probes && !actions->revalidate_sessions, "Metric update scheduled probe or session work");
    topology["epoch"] = 12u;
    update(4);
    require(!actions->refresh_probes && actions->revalidate_sessions, "Epoch change missed session revalidation");
    topology["nodes"].push_back(node("C", "192.0.2.3"));
    update(5);
    require(actions->refresh_probes && !actions->revalidate_sessions, "Node addition needlessly invalidated sessions");
    topology["nodes"].erase(2);
    update(6);
    require(actions->refresh_probes && actions->revalidate_sessions, "Node removal missed session revalidation");
    routing.set_required_targets({{"late-service", "192.0.2.9"}});
    update(6);
    require(actions->refresh_probes && actions->revalidate_sessions && !targets.contains("late-service"),
            "Missing late discovery survived target reconciliation");
    update(6);
    require(!actions->refresh_probes && !actions->revalidate_sessions,
            "Pruned location triggered repeated reconciliation");
    routing.set_required_targets({{"primary", "192.0.2.5"}, {"B", "192.0.2.2"}});
    topology["nodes"].erase(1);
    topology["links"] = Json::array();
    update(7, "primary");
    require(actions->refresh_probes && actions->revalidate_sessions &&
                targets.contains("primary") && !targets.contains("B"), "Removal lost primary or retained stale service");

    // The connected primary remains a target whether or not it appears in the snapshot.
    topology["nodes"].push_back(node("primary", "192.0.2.5"));
    update(8, "primary");
    require(!actions->refresh_probes && !actions->revalidate_sessions, "Known primary triggered redundant work");
    auto &cache = test_access::AgentRouting_path_cache_(routing);
    cache.put("A", {"A"}, now);
    require(!routing.set_required_targets({{"primary", "192.0.2.5"}, {"A", "192.0.2.99"}}),
            "A discovery address masked by the snapshot triggered a probe refresh");
    require(cache.get("A", now), "A masked discovery address cleared the path cache");
    require(!routing.set_required_targets({{"primary", "192.0.2.5"}}) && cache.get("A", now),
            "Removing a masked discovery address invalidated the route");
    topology["nodes"].erase(1);
    update(9, "primary");
    require(!actions->refresh_probes && actions->revalidate_sessions && targets.contains("primary"),
            "Unchanged probe targets suppressed session revalidation");
    require(!cache.get("A", now), "Node removal retained cached routes");
    cache.put("A", {"A"}, now);
    require(routing.set_required_targets({{"primary", "192.0.2.6"}}) && !cache.get("A", now),
            "A change to the effective probe address retained cached routes");
}

void test_bandwidth(asio::io_context &io)
{
    const AgentConfig defaults;
    AgentRouting routing(io, defaults);
    auto topology = snapshot(1,
        Json::array({node("A", "192.0.2.1"), node("B", "192.0.2.2"),
                     node("C", "192.0.2.3"), node("D", "192.0.2.4")}),
        Json::array({edge("A", "B", 1.0), edge("B", "D", 1.0),
                     edge("A", "C", 5.0), edge("C", "D", 5.0)}));
    topology["created_age_ms"] = 0u;
    for (auto &item : topology["nodes"]) item["available"] = 1.0;
    unsigned version = 0;
    const auto apply = [&] {
        topology["request_id"] = ++version;
        topology["snapshot_version"] = version;
        routing.begin_request(version, at(0));
        require(routing.accept_snapshot(topology, at(0), {}).has_value(), "Bandwidth snapshot rejected");
    };
    const std::vector<RouteGraph::Entry> access{{"A", 3.0}, {"D", 50.0}};
    apply();
    require(calculate_path(io, routing, "D", access, at(0))->cost == 9.0, "Idle bandwidth changed route cost");
    topology["nodes"][1]["available"] = 0.5;
    apply();
    require(calculate_path(io, routing, "D", access, at(0))->nodes == std::vector<std::string>({"A", "C", "D"}),
            "Destination bandwidth did not affect search within the same ingress");
    topology["nodes"][0]["available"] = 0.1;
    apply();
    require(calculate_path(io, routing, "D", access, at(0))->nodes == std::vector<std::string>({"D"}),
            "Congested ingress did not lose to direct access");

    topology["links"] = Json::array({edge("A", "B", 1.0), edge("B", "D", 1.0)});
    topology["nodes"][0]["available"] = 0.5;
    topology["nodes"][1]["available"] = 0.25;
    topology["nodes"][3]["available"] = 0.2;
    apply();
    const auto best = calculate_path(io, routing, "D", access, at(0));
    require(best && std::abs(best->cost - 89.0) < 1e-9, "Bandwidth was omitted or counted twice");

    topology["nodes"][3]["report_age_ms"] = 15000u;
    apply();
    const auto stale = calculate_path(io, routing, "D", access, at(0));
    require(stale && stale->nodes == best->nodes && std::abs(stale->cost - 49.0) < 1e-9,
            "A stale destination changed the winning route or retained its penalty");
    topology["nodes"][3]["report_age_ms"] = 0u;
    apply();

    const auto direct_cost = [&](int seconds = 0) {
        return calculate_path(io, routing, "D", std::span(access).subspan(1), at(seconds))->cost;
    };
    require(std::abs(direct_cost() - 90.0) < 1e-9, "Direct endpoint bandwidth was counted incorrectly");
    for (const auto &[available, penalty] : std::vector<std::pair<double, double>>{
             {1.0, 0.0}, {0.5, 10.0}, {0.2, 40.0}, {0.05, 190.0}, {0.0, 190.0}})
    {
        topology["nodes"][3]["available"] = available;
        apply();
        require(std::abs(direct_cost() - 50.0 - penalty) < 1e-9, "Bandwidth formula or saturation cap incorrect");
    }
    topology["nodes"][3]["report_age_ms"] = 14000u;
    apply();
    require(direct_cost() == 240.0 && direct_cost(1) == 50.0 && direct_cost(15) == 50.0,
            "Expired report or snapshot still charged bandwidth");
    topology["nodes"][3]["report_age_ms"] = nullptr;
    apply();
    require(direct_cost() == 50.0, "Unknown report age charged bandwidth");
    topology["nodes"][3]["report_age_ms"] = 0u;
    topology["nodes"][3]["available"] = nullptr;
    apply();
    require(direct_cost() == 50.0, "Unknown availability charged bandwidth");
    topology["nodes"][3].erase("available");
    apply();
    require(direct_cost() == 50.0, "Missing availability charged bandwidth");
    topology["nodes"][3]["available"] = 0.5;
    apply();
    for (const auto &value : std::vector<Json>{-0.1, 1.1, "0.5", true, std::numeric_limits<double>::infinity()})
    {
        topology["nodes"][3]["available"] = value;
        topology["request_id"] = ++version;
        topology["snapshot_version"] = version;
        routing.begin_request(version, at(0));
        rejects([&] { routing.accept_snapshot(topology, at(0), {}); }, "Invalid availability accepted");
        require(direct_cost() == 60.0, "Invalid reply replaced last valid availability");
    }
    routing.invalidate_snapshot();
    require(direct_cost() == 50.0, "Disconnected snapshot retained bandwidth penalty");
}

void test_destination_cache(asio::io_context &io)
{
    using namespace std::chrono_literals;
    const AgentConfig config;
    AgentRouting routing(io, config);
    auto &cache = test_access::AgentRouting_path_cache_(routing);
    const ServiceKey first{"first", RelayProtocol::Tcp};
    const ServiceKey second{"second", RelayProtocol::Tls};
    const auto nodes = Json::array({node("D", "192.0.2.1")});
    const auto now = AgentRouting::Clock::now();
    routing.begin_request(1, now);
    require(routing.accept_snapshot(snapshot(1, nodes, Json::array()), now, {}).has_value(), "Missing topology");
    require(routing.select_path(first, "D", {}).empty(), "Unmeasured destination produced a path");

    // A new measurement makes a fresh computation distinguishable from a cached miss.
    const std::vector<RouteGraph::Entry> direct{{"D", 1.0}};
    test_routing::set_measurements(routing, io, direct);
    require(routing.select_path(second, "D", {}).empty(), "Services did not share the cached miss");

    // Give the entry a known age and check both sides of the TTL without sleeping.
    const auto written = now - 10s;
    cache.put("D", {}, written);
    routing.begin_request(2, now);
    require(routing.accept_snapshot(snapshot(2, nodes, Json::array(), 2), now, {}).has_value(), "Refresh failed");
    require(routing.select_path(first, "D", {}).empty(), "Refresh evicted the cached miss");
    require(cache.get("D", written + 15s - 1ms) && !cache.get("D", written + 15s),
            "Refresh or cache hit changed the destination TTL");
    require(routing.select_path(second, "D", {}) == std::vector<std::string>{"D"},
            "Expired miss hid a measured route");
    routing.invalidate_snapshot();
    require(!cache.get("D"), "Disconnect retained a cached path");
}

void test_configured_paths(asio::io_context &io)
{
    const AgentConfig defaults;
    AgentRouting routing(io, defaults);
    const auto now = AgentRouting::Clock::now();
    auto topology = snapshot(1, Json::array({node("A", "192.0.2.1"), node("X", "192.0.2.2"),
                                           node("Y", "192.0.2.3"), node("D", "192.0.2.4")}),
                             Json::array({edge("A", "D", 1.0), edge("A", "X", 5.0), edge("X", "D", 5.0),
                                          edge("A", "Y", 6.0), edge("Y", "D", 6.0)}));
    topology["created_age_ms"] = 0u;
    unsigned sequence = 0;
    const auto update = [&] {
        topology["request_id"] = ++sequence;
        topology["snapshot_version"] = sequence;
        routing.begin_request(sequence, AgentRouting::Clock::now());
        require(routing.accept_snapshot(topology, AgentRouting::Clock::now(), {}).has_value(), "Configured-route snapshot rejected");
    };
    update();
    const std::vector<RouteGraph::Entry> entries{{"A", 1.0}, {"D", 50.0}};
    test_routing::set_measurements(routing, io, entries);
    const ServiceKey service{"shared", RelayProtocol::Tcp};
    const std::vector<std::string> automatic{"A", "D"};
    const std::vector<std::string> via_x{"A", "X", "D"};
    const std::vector<std::string> via_y{"A", "Y", "D"};
    require(routing.select_path(service, "D", {}) == automatic, "Automatic baseline route changed");
    require(routing.select_path(service, "D", via_x) == via_x, "Cached cheaper route overrode configured path");
    require(routing.select_path(service, "D", via_y) == via_y, "Listeners to the same service shared manual paths");
    require(routing.select_path(service, "D", {"D"}) == std::vector<std::string>({"D"}),
            "Single-Node configured path was not preferred");
    require(routing.select_path(service, "D", {}) == automatic, "Configured path polluted the automatic cache");
    for (const auto &invalid : std::vector<std::vector<std::string>>{
             {"A", "missing", "D"}, {"A", "X"}, {"X", "A", "D"},
             {"A", "X", "Y", "D"}, {"A", "X", "Y", "missing", "D"}})
    {
        require(routing.select_path(service, "D", invalid) == automatic,
                "Unavailable or invalid configured path did not fall back automatically");
    }
    require(!test_access::AgentRouting_path_available(routing, via_x, "D", now + std::chrono::seconds(16), true),
            "Expired topology accepted a configured path");
    topology["nodes"][1]["report_age_ms"] = 15000u;
    update();
    require(routing.select_path(service, "D", via_x) == automatic, "Stale Node report accepted configured path");
    topology["nodes"][1]["report_age_ms"] = 0u;
    topology["links"][1]["quality"]["usable"] = false;
    update();
    require(routing.select_path(service, "D", via_x) == automatic, "Unusable link accepted configured path");
    topology["links"][1]["quality"]["usable"] = true;
    topology["links"][1]["age_ms"] = 45000u;
    update();
    require(routing.select_path(service, "D", via_x) == automatic, "Expired link accepted configured path");
    topology["links"][1]["age_ms"] = 0u;
    update();
    require(routing.select_path(service, "D", via_x) == via_x, "Recovered configured path remained behind cache");
    require(routing.select_path(service, "Y", via_x) == std::vector<std::string>({"A", "Y"}),
            "Service relocation did not reject the old configured destination");

    const AgentConfig two_nodes{.routing_max_nodes = 2};
    AgentRouting limited(io, two_nodes);
    limited.begin_request(sequence, AgentRouting::Clock::now());
    require(limited.accept_snapshot(topology, AgentRouting::Clock::now(), {}).has_value(), "Limited-route snapshot rejected");
    test_routing::set_measurements(limited, io, entries);
    require(limited.select_path(service, "D", via_x) == automatic, "Configured path bypassed max_nodes");

    const auto original = topology;
    topology["links"][0] = edge("A", "D", 100.0);
    topology["nodes"][3]["report_age_ms"] = 15000u;
    update();
    require(routing.select_path(service, "D", {}) == automatic, "Cost change or stale terminal evicted a usable route");
    topology["links"].erase(0);
    update();
    require(routing.select_path(service, "D", {}) == via_x, "Removed edge survived cache validation");
    topology["links"][1]["quality"]["usable"] = false;
    update();
    require(routing.select_path(service, "D", {}) == via_y, "Unusable edge survived cache validation");
    test_access::AgentRouting_snapshot_(routing).created -= std::chrono::seconds(16);
    require(routing.select_path(service, "D", {}) == std::vector<std::string>{"D"}, "Expired snapshot retained a path");
    topology = original;
    routing.invalidate_snapshot();
    update();
    test_routing::set_measurements(routing, io, entries);
    require(routing.select_path(service, "D", {}) == automatic, "Fresh snapshot did not restore route");
    test_routing::set_measurements(routing, io, std::span(&entries[1], 1));
    require(routing.select_path(service, "D", via_x) == std::vector<std::string>{"D"},
            "Unmeasured ingress survived configured and cached route checks");
    test_routing::set_measurements(routing, io, entries);
    topology["nodes"].erase(1);
    topology["links"].erase(topology["links"].begin() + 1, topology["links"].begin() + 3);
    update();
    require(routing.select_path(service, "D", via_x) == automatic, "Offline Node did not trigger automatic fallback");

    AgentRouting empty(io, defaults);
    require(empty.select_path(service, "D", via_x).empty(), "No-topology fallback changed direct behavior");
}
}

int main()
{
    try
    {
        asio::io_context io(1);
        test_bandwidth(io);
        test_network_selection(io);
        test_destination_cache(io);
        test_configured_paths(io);
        require(AgentConfig{}.routing_max_nodes == 4, "Default real Node budget changed");
        const auto data = test_data::directory();
        const auto temporary = std::filesystem::temp_directory_path() /
            ("relayweave-routing-config-" + std::to_string(AgentRouting::Clock::now().time_since_epoch().count()) + ".json");
        ScopeGuard cleanup([temporary] { std::error_code ignored; std::filesystem::remove(temporary, ignored); });
        Json settings{{"server", {{"host", "127.0.0.1"}, {"port", 18443}}},
            {"certificate", {{"ca_file", (data / "tls_channel_test_ca.pem").string()},
                             {"business_ca_file", (data / "tls_channel_test_client_ca.pem").string()},
                             {"certificate_chain", (data / "tls_channel_test_client.pem").string()},
                             {"private_key", (data / "tls_channel_test_client.key").string()}}}};
        const auto write_settings = [&] { std::ofstream file(temporary); file << settings; };
        write_settings();
        const auto consumer = load_agent_config(temporary);
        require(consumer.network_label == "default", "Missing Agent network label did not default");
        require(consumer.revoked_file == temporary.string() + ".revoked.json", "Missing Consumer cache path");
        settings["services"] = Json::array();
        settings["certificate"]["revoked_file"] = "";
        write_settings();
        rejects([&] { load_agent_config(temporary); }, "Consumer accepted an empty revocation path");
        settings["certificate"].erase("revoked_file");
        for (std::size_t i = 0; i < max_registration_services; ++i)
            settings["services"].push_back(Json{{"name", "service-" + std::to_string(i)}, {"protocol", "tcp"},
                                                {"target_host", "127.0.0.1"}, {"target_port", 80}});
        write_settings();
        rejects([&] { load_agent_config(temporary); }, "Producer accepted without a revocation file");
        settings["certificate"]["revoked_file"] = (data / "revoked.json").string();
        write_settings();
        require(load_agent_config(temporary).services.size() == max_registration_services, "Full batch rejected");
        auto &service = settings["services"][0];
        service["allowed_peer_ids"] = Json::array();
        write_settings();
        rejects([&] { load_agent_config(temporary); }, "Plain service accepted a peer allowlist");
        service["protocol"] = "tls";
        for (const auto &ids : {Json::array({"bad id"}), Json::array({"a", "a"}), Json("a")})
        {
            service["allowed_peer_ids"] = ids;
            write_settings();
            rejects([&] { load_agent_config(temporary); }, "Invalid peer allowlist accepted");
        }
        const PeerIdentity phone{PeerRole::Consumer, "phone"};
        const PeerIdentity laptop{PeerRole::Agent, "laptop"};
        for (const auto *protocol : {"tls", "dtls"})
        {
            service["protocol"] = protocol;
            service.erase("allowed_peer_ids");
            write_settings();
            auto rule = load_agent_config(temporary).services.front();
            require(!rule.allows(phone) && rule.allows(laptop), "Missing allowlist must admit only full Agents");
            service["allowed_peer_ids"] = Json::array();
            write_settings();
            rule = load_agent_config(temporary).services.front();
            require(!rule.allows(phone) && !rule.allows(laptop), "Empty allowlist must deny all devices");
            service["allowed_peer_ids"] = Json::array({"phone", "laptop"});
            write_settings();
            rule = load_agent_config(temporary).services.front();
            require(rule.allows(phone) && rule.allows(laptop), "Listed device rejected");
            for (const auto role : {PeerRole::Agent, PeerRole::Consumer})
                require(!rule.allows({role, "unknown"}), "Unlisted device admitted");
            for (const auto role : {PeerRole::Producer, PeerRole::Dashboard})
                require(!rule.allows({role, "phone"}), "Allowlist overrode role restriction");
        }
        settings["services"].push_back(Json{{"name", "extra"}, {"protocol", "tcp"},
                                            {"target_host", "127.0.0.1"}, {"target_port", 80}});
        write_settings();
        rejects([&] { load_agent_config(temporary); }, "Oversized registration batch accepted");
        settings.erase("services");
        settings["network_label"] = "lo:host-a";
        write_settings();
        require(load_agent_config(temporary).network_label == "lo:host-a", "Agent network label was not parsed");
        for (const Json invalid : {Json(""), Json(1), Json(nullptr)})
        {
            settings["network_label"] = invalid;
            write_settings();
            rejects([&] { load_agent_config(temporary); }, "Invalid Agent network label accepted");
        }
        settings.erase("network_label");
        write_settings();
        require(load_agent_config(temporary).routing_max_nodes == 4, "Omitted routing did not default to four nodes");
        for (unsigned maximum : {1u, 4u, 8u})
        {
            settings["routing"] = {{"max_nodes", maximum}};
            write_settings();
            require(load_agent_config(temporary).routing_max_nodes == maximum, "Explicit Node budget lost");
        }
        for (unsigned maximum : {0u, 9u, 16u})
        {
            settings["routing"] = {{"max_nodes", maximum}};
            write_settings();
            rejects([&] { load_agent_config(temporary); }, "Out of range Node budget accepted by parser");
        }

        settings.erase("routing");
        settings["forwards"] = Json::array({Json{{"service", "shared"}, {"protocol", "tcp"},
                                                  {"listen_address", "127.0.0.1"}, {"listen_port", 10022}},
                                             Json{{"service", "shared"}, {"protocol", "tcp"},
                                                  {"listen_address", "127.0.0.1"}, {"listen_port", 10023},
                                                  {"path", {"A", "X", "D"}}}});
        write_settings();
        const auto forwards = load_agent_config(temporary).forwards;
        require(forwards[0].path.empty() && forwards[1].path == std::vector<std::string>({"A", "X", "D"}),
                "Per-forward path was not parsed independently");
        settings["forwards"][1]["path"] = Json::array();
        write_settings();
        require(load_agent_config(temporary).forwards[1].path.empty(), "Empty path did not select automatically");
        settings["forwards"][1]["path"] = {"A", "B", "C", "D", "E", "F", "G", "H"};
        write_settings();
        require(load_agent_config(temporary).forwards[1].path.size() == 8, "Eight-Node configured path rejected");
        for (const Json invalid : {Json(nullptr), Json(1), Json("A"), Json::array({1}), Json::array({""}),
                                   Json::array({"all"}), Json::array({std::string(257, 'x')}),
                                   Json::array({"A", "B", "A"}),
                                   Json::array({"A", "B", "C", "D", "E", "F", "G", "H", "I"})})
        {
            settings["forwards"][1]["path"] = invalid;
            write_settings();
            rejects([&] { load_agent_config(temporary); }, "Malformed configured path was accepted");
        }
        settings["forwards"][1].erase("path");
        settings["forwards"][1]["protocol"] = "dtls";
        write_settings();
        rejects([&] { load_agent_config(temporary); }, "Missing producer ID accepted");
        settings["forwards"][1]["peer_id"] = "bad id";
        write_settings();
        rejects([&] { load_agent_config(temporary); }, "Invalid producer ID accepted");
        settings["forwards"][1]["peer_id"] = "test-agent";
        settings["forwards"][1]["protocol"] = "udp";
        write_settings();
        rejects([&] { load_agent_config(temporary); }, "Plain UDP accepted a producer ID");
        settings["forwards"][1]["protocol"] = "dtls";
        settings["forwards"][1]["listen_port"] = 10022;
        write_settings();
        require(load_agent_config(temporary).forwards[1].protocol == RelayProtocol::Dtls, "DTLS listener rejected");
        settings["forwards"][0]["protocol"] = "udp";
        write_settings();
        rejects([&] { load_agent_config(temporary); }, "UDP and DTLS listeners shared a port");
        settings.erase("forwards");
        settings["relay"] = {{"udp_idle_timeout_ms", 250}, {"open_timeout_ms", 10000}};
        settings["channel"] = {{"disconnect_timeout_ms", 5000}};
        write_settings();
        const auto udp_settings = load_agent_config(temporary);
        require(udp_settings.udp_idle_timeout == std::chrono::milliseconds(250),
                "UDP idle configuration was not loaded");
        require(udp_settings.relay_open_timeout == std::chrono::seconds(10) &&
                    udp_settings.channel.disconnect_timeout == std::chrono::seconds(5),
                "Explicit Agent relay or shutdown deadline was ignored");
        settings.erase("channel");
        for (const Json invalid : {Json(0), Json(-1), Json(1.5), Json("invalid")})
        {
            settings["relay"] = {{"udp_idle_timeout_ms", invalid}};
            write_settings();
            rejects([&] { load_agent_config(temporary); }, "Invalid UDP idle timeout was accepted");
        }
        settings.erase("relay");
        write_settings();
        const auto defaults = load_agent_config(temporary);
        require(defaults.relay_open_timeout == std::chrono::seconds(8) &&
                    defaults.channel.disconnect_timeout == std::chrono::seconds(3),
                "Unexpected Agent relay or shutdown deadline");
        require(defaults.udp_idle_timeout == std::chrono::seconds(60),
                "UDP lifecycle defaults changed");

        const AgentConfig eight_nodes{.routing_max_nodes = 8};
        AgentRouting eight(io, eight_nodes);
        Json chain_nodes = Json::array();
        Json chain_links = Json::array();
        for (unsigned index = 0; index < 8; ++index)
        {
            chain_nodes.push_back(node(std::to_string(index), "192.0.2." + std::to_string(index + 1)));
            if (index != 0)
            {
                chain_links.push_back(edge(std::to_string(index - 1), std::to_string(index), 1.0));
            }
        }
        eight.begin_request(1, at(0));
        eight.accept_snapshot(snapshot(1, chain_nodes, chain_links), at(0), {});
        const std::vector<RouteGraph::Entry> ingress{{"0", 1.0}};
        const auto whole = calculate_path(io, eight, "7", ingress, at(0));
        require(whole && whole->nodes.size() == 8 && whole->nodes.front() == "0" && whole->nodes.back() == "7",
                "Agent or endpoints incorrectly counted against eight-node budget");
        AgentRouting four(io, defaults);
        four.begin_request(1, at(0));
        four.accept_snapshot(snapshot(1, chain_nodes, chain_links), at(0), {});
        require(calculate_path(io, four, "3", ingress, at(0)).has_value() && !calculate_path(io, four, "4", ingress, at(0)),
                "Configured four-node limit omitted endpoints");
        AgentRouting routing(io, defaults);
        const auto first = snapshot(1, Json::array({node("A", "192.0.2.1"), node("D", "192.0.2.2")}),
                                    Json::array({edge("A", "D", 5.0)}));
        routing.begin_request(1, at(0));
        require(routing.accept_snapshot(first, at(0), {}).has_value(), "Complete snapshot was not applied");
        require(!routing.accept_snapshot(first, at(0), {}), "Duplicate snapshot was applied");
        const std::vector<RouteGraph::Entry> access{{"A", 3.0}, {"D", 50.0}};
        require(!test_access::AgentRouting_best_path(routing, "D", at(0)), "Unmeasured ingress invented candidate routes");
        auto path = calculate_path(io, routing, "D", access, at(0));
        require(path && path->nodes == std::vector<std::string>({"A", "D"}), "Best entry was not selected");
        require(std::abs(path->cost - 10.0) < 1e-9, "Access edge/hop penalty was omitted");
        require(!calculate_path(io, routing, "D", {}, at(0)), "Empty measurements invented a route");
        const std::vector<RouteGraph::Entry> tied_access{{"D", 10.0}, {"A", 3.0}};
        const auto tied = calculate_path(io, routing, "D", tied_access, at(0));
        require(tied && tied->nodes == path->nodes && tied->cost == path->cost,
                "Equal-cost entries lost the deterministic path tie break");
        const std::vector<RouteGraph::Entry> only_a{access.front()};
        require(!calculate_path(io, routing, "D", only_a, at(15)), "Expired snapshot remained routable");
        require(!calculate_path(io, routing, "A", std::span(access).subspan(1), at(0)), "Reverse edge was invented");
        const auto direct = calculate_path(io, routing, "D", access, at(15));
        require(direct && direct->nodes == std::vector<std::string>({"D"}), "Local direct path needs stale topology");
        require(direct->cost == 50.0, "Direct access applied an expired remote cost");

        routing.begin_request(2, at(1));
        const auto invalid_nodes = snapshot(2, Json::array({node("A", "192.0.2.1"), node("A", "192.0.2.3")}),
                                            Json::array(), 2);
        rejects([&] { routing.accept_snapshot(invalid_nodes, at(1), {}); }, "Duplicate node was accepted");
        require(calculate_path(io, routing, "D", only_a, at(1)).has_value(), "Invalid response erased last good snapshot");
        require(!routing.accept_snapshot(snapshot(2, Json::array(), Json::array()), at(11), {}), "Timed-out response applied");
        routing.begin_request(3, at(1));
        rejects([&] { routing.accept_snapshot(snapshot(3, Json::array({node("A", "192.0.2.1")}),
                                                     Json::array({edge("A", "unknown", 1.0)}), 2), at(1), {}); },
                "Unknown endpoint was accepted");
        for (const auto &id : {"A", ""})
        {
            routing.begin_request(3, at(1));
            const auto bad_edge = snapshot(3, first.at("nodes"), Json::array({edge("A", id, 1.0)}), 2);
            rejects([&] { routing.accept_snapshot(bad_edge, at(1), {}); }, "Self or empty endpoint was accepted");
        }
        routing.begin_request(4, at(1));
        auto invalid = snapshot(4, Json::array({node("A", "192.0.2.1"), node("D", "192.0.2.2")}),
                             Json::array({edge("A", "D", 1.0)}), 2);
        invalid["links"][0]["quality"]["confidence"] = 2.0;
        rejects([&] { routing.accept_snapshot(invalid, at(1), {}); }, "Invalid quality was accepted");

        routing.begin_request(5, at(1));
        auto duplicate_links = snapshot(5, first.at("nodes"),
                                        Json::array({edge("A", "D", 1.0), edge("D", "A", 3.0),
                                                     edge("A", "D", 2.0)}), 2);
        duplicate_links["epoch"] = 12u;
        duplicate_links["nodes"][1]["available"] = 0.1;
        rejects([&] { routing.accept_snapshot(duplicate_links, at(1), {}); }, "Duplicate directed link was accepted");
        const auto retained = calculate_path(io, routing, "D", only_a, at(1));
        require(retained && retained->cost == path->cost && retained->nodes == path->nodes && routing.epoch() == 11u,
                "Late snapshot failure replaced the previous topology, availability or epoch");
        require(!routing.request_pending(at(1)), "Invalid links did not terminate the snapshot request");

        const AgentConfig one_node{.routing_max_nodes = 1};
        AgentRouting one_hop(io, one_node);
        one_hop.begin_request(1, at(0));
        one_hop.accept_snapshot(first, at(0), {});
        require(!calculate_path(io, one_hop, "D", only_a, at(0)), "Virtual Agent consumed or bypassed Node budget");
        AgentRouting producer(io, defaults);
        require(producer.set_required_targets({{"entry", "127.0.0.1"}}), "New required targets were not detected");
        require(!producer.set_required_targets({{"entry", "127.0.0.1"}}), "Identical targets appeared changed");
        require(producer.set_required_targets({{"entry", "127.0.0.2"}}), "Changed target host was not detected");
        require(producer.set_required_targets({}), "Removed targets were not detected");
        require(!producer.set_required_targets({}), "Repeated empty targets appeared changed");
        producer.begin_request(1, at(0));
        producer.accept_snapshot(first, at(0), {});
        require(!calculate_path(io, producer, "@agent", {}, at(0)), "Virtual source invented a zero-hop service route");

        routing.begin_request(5, at(0));
        routing.accept_snapshot(snapshot(5, Json::array({node("A", "192.0.2.1"), node("D", "192.0.2.2")}),
                                 Json::array({edge("A", "D", 1.0, 44900)}), 2), at(0), {});
        require(!calculate_path(io, routing, "D", only_a, at(0)), "Snapshot creation age was not added to edge age");
        // A fresh snapshot must not extend the life of an old source report.
        routing.begin_request(6, at(0));
        auto aged_report = snapshot(6, Json::array({node("A", "192.0.2.1"), node("D", "192.0.2.2")}),
                                Json::array({edge("A", "D", 5.0)}), 3);
        aged_report["created_age_ms"] = 0u;
        aged_report["nodes"][0]["report_age_ms"] = 14000u;
        routing.accept_snapshot(aged_report, at(0), {});
        require(calculate_path(io, routing, "D", only_a, at(0)).has_value(), "Fresh source report was rejected");
        require(!calculate_path(io, routing, "D", only_a, at(1)), "Source report remained usable at exactly 15 seconds");
        require(!calculate_path(io, routing, "D", only_a, at(2)), "16-second source report was masked by a fresh snapshot");
        require(calculate_path(io, routing, "D", access, at(2))->nodes == std::vector<std::string>({"D"}),
                "Stale remote report disabled valid direct access");

        routing.begin_request(7, at(0));
        auto fresh = snapshot(7, Json::array({node("A", "192.0.2.1"), node("D", "192.0.2.2")}),
                          Json::array({edge("A", "D", 5.0)}), 4);
        fresh["created_age_ms"] = 0u;
        routing.accept_snapshot(fresh, at(0), {});
        require(!calculate_path(io, routing, "D", only_a, at(-1)), "Snapshot was used before its creation time");
        fresh["request_id"] = 70u;
        fresh["links"][0]["quality"]["cost"] = 200.0;
        routing.begin_request(70, at(10));
        const auto repeated = routing.accept_snapshot(fresh, at(10), {});
        const auto reused = calculate_path(io, routing, "D", only_a, at(10));
        require(repeated && !repeated->revalidate_sessions && !repeated->refresh_probes &&
                    !routing.request_pending(at(10)) && reused && reused->cost == 10.0,
                "Same version replaced immutable measurements");
        require(!calculate_path(io, routing, "D", only_a, at(15)), "Repeated version extended snapshot lifetime");

        routing.begin_request(8, at(0));
        auto bad = snapshot(8, Json::array({node("A", "192.0.2.1"), node("A", "192.0.2.3")}), Json::array(), 5);
        rejects([&] { routing.accept_snapshot(bad, at(0), {}); }, "Malformed request did not terminate");
        bad["nodes"][1]["node_id"] = "D";
        require(!routing.accept_snapshot(bad, at(0), {}), "A terminated request resumed");

        routing.begin_request(9, at(0));
        auto competition = snapshot(9,
            Json::array({node("A", "192.0.2.1"), node("D", "192.0.2.2")}),
            Json::array({edge("A", "D", 5.0)}), 6);
        competition["created_age_ms"] = 0u;
        routing.accept_snapshot(competition, at(0), {});
        require(calculate_path(io, routing, "D", access, at(0))->nodes == std::vector<std::string>({"A", "D"}),
                "Good remote quality did not win over direct access");
        routing.begin_request(10, at(0));
        competition["request_id"] = 10u;
        competition["snapshot_version"] = 7u;
        competition["links"][0]["quality"]["cost"] = 60.0;
        routing.accept_snapshot(competition, at(0), {});
        require(calculate_path(io, routing, "D", access, at(0))->nodes == std::vector<std::string>({"D"}),
                "Degraded quality did not change the recommendation");

        routing.invalidate_snapshot();
        require(!calculate_path(io, routing, "D", only_a, at(0)), "Disconnected topology remained routable");

        routing.begin_request(1, at(0));
        rejects([&] { routing.accept_snapshot(Json{{"request_id", "invalid"}}, at(0), {}); },
                "Malformed request identity was accepted");
        require(routing.request_pending(at(0)), "Unrelated malformed response aborted the active request");
        require(routing.accept_snapshot(first, at(0), {}).has_value(), "Active request did not survive an unrelated malformed response");

        AgentRouting many_ingresses(io, defaults);
        many_ingresses.begin_request(1, at(0));
        many_ingresses.accept_snapshot(snapshot(1,
            Json::array({node("A", "127.0.0.1"), node("B", "127.0.0.2"), node("C", "127.0.0.3"),
                         node("E", "127.0.0.4"), node("D", "127.0.0.5")}),
            Json::array({edge("A", "D", 5.0), edge("B", "D", 5.0), edge("C", "D", 5.0), edge("E", "D", 5.0)})),
            at(0), {});
        const std::vector<RouteGraph::Entry> all_ingresses{{"A", 1.0}, {"B", 2.0}, {"C", 3.0}, {"E", 4.0}, {"D", 50.0}};
        const auto cheapest = calculate_path(io, many_ingresses, "D", all_ingresses, at(0));
        require(cheapest && cheapest->nodes == std::vector<std::string>({"A", "D"}) && cheapest->cost == 8.0,
                "Multi-source routing did not select the cheapest of five entries");
        std::cout << "[PASS] Agent complete snapshots and service paths\n";
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return 1;
    }
}
