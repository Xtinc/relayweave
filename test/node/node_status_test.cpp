#include "node_common.h"
#include "tls_test_config.h"
#include "registry_mgr.h"
#include "node_journal.h"
#include <limits>
#include <iostream>
#include <stdexcept>
#include <string>

namespace
{
using namespace std::chrono_literals;
void require(bool condition, const std::string &message)
{
    if (!condition)
        throw std::runtime_error(message);
}

void verify_service_ownership()
{
    using Result = RegistryMgr::Result;
    asio::io_context io;
    asio::ssl::context ssl(asio::ssl::context::tls);
    auto first = std::make_shared<TLSChannel>(asio::ip::tcp::socket(io), ssl, TLSChannelRole::S, test_tls::defaults);
    auto second = std::make_shared<TLSChannel>(asio::ip::tcp::socket(io), ssl, TLSChannelRole::S, test_tls::defaults);
    NodeJournal journal(io.get_executor());
    const ControlNodeConfig limits{"127.0.0.1", 0, 2, 3, 2};
    RegistryMgr registry(limits, journal);
    const auto a = registry.add(first);
    const auto b = registry.add(second);
    require(a && b && a != b && registry.full() && registry.find_session(a) == first &&
                registry.find_session(b) == second, "Session admission returned invalid IDs");
    const auto add = [&](RegistryMgr::SessionId id, const char *name) {
        return registry.register_service(id, name, RelayProtocol::Tcp);
    };
    require(add(a, "z") == Result::Registered && add(a, "a") == Result::Registered &&
                add(a, "extra") == Result::SessionLimitReached && add(a, "a") == Result::Registered &&
                add(b, "m") == Result::Registered,
            "Registration lost the per-owner limit");
    auto original = registry.find_service("a");
    require(original && add(a, "a") == Result::Registered &&
                registry.find_service("a")->traffic == original->traffic &&
                registry.register_service(a, "a", RelayProtocol::Udp) == Result::NameConflict &&
                add(b, "a") == Result::NameConflict && add(b, "extra") == Result::GlobalLimitReached &&
                add(a, "extra") == Result::SessionLimitReached,
            "Full registry lost registration identity or limits");
    require(registry.service_names() == std::vector<std::string>{"a", "m", "z"} &&
                registry.traffic_report().at(1).at("service") == "m", "Registry output is not ordered");
    registry.remove(a);
    const auto events = journal.report(njson::object(), "node").at("entries");
    require(events.size() == 5 && events[0]["code"] == "service.registered" &&
                events[0]["detail"] == "z/tcp" && events[1]["detail"] == "a/tcp" && events[2]["detail"] == "m/tcp",
            "Repeat or rejected registration changed the service journal");
    require(events[3]["code"] == "service.removed" && events[3]["detail"] == "z/tcp" &&
                events[4]["code"] == "service.removed" && events[4]["detail"] == "a/tcp",
            "Service removal events lost owner or duplicated registration");
    require(!registry.full() && !registry.find_session(a) && !registry.has_service("a", RelayProtocol::Tcp) &&
                add(a, "offline") == Result::RegistryStopped, "Disconnected session survived removal");
    require(registry.service_names() == std::vector<std::string>{"m"} && add(b, "a") == Result::Registered,
            "Removal did not release exactly the owner's names");
    registry.remove(a);
    auto replacement = registry.find_service("a");
    require(replacement && replacement->peer.session_id == b && replacement->traffic != original->traffic,
            "Reused name retained old ownership or accounting");
    require(registry.has_service("a", RelayProtocol::Tcp) && !registry.has_service("a", RelayProtocol::Udp),
            "Discovery ignored the registered protocol");
    second.reset();
    require(!registry.has_service("a", RelayProtocol::Tcp) && !registry.find_service("a"),
            "Expired session was still discoverable");
}

void verify_service_traffic_ema()
{
    ServiceTraffic traffic;
    const auto first_sample = ServiceTraffic::Clock::now() + 1s;
    traffic.rx.add(400);
    traffic.rx.add(600);
    traffic.tx.add(750);
    traffic.tx.add(1250);
    traffic.sample(first_sample);
    require(traffic.rx.total() == 1000 && traffic.tx.total() == 2000,
            "Service traffic totals were not preserved after sampling");
    require(traffic.rx_bytes_per_second() >= 999 && traffic.rx_bytes_per_second() <= 1000,
            "First RX bandwidth sample was not used to initialise the EMA");
    require(traffic.tx_bytes_per_second() >= 1999 && traffic.tx_bytes_per_second() <= 2000,
            "First TX bandwidth sample was not used to initialise the EMA");

    traffic.rx.add(3000);
    traffic.tx.add(4000);
    traffic.sample(first_sample + 1s);
    require(traffic.rx_bytes_per_second() >= 1999 && traffic.rx_bytes_per_second() <= 2000,
            "RX bandwidth EMA did not use alpha 0.5");
    require(traffic.tx_bytes_per_second() >= 2999 && traffic.tx_bytes_per_second() <= 3000,
            "TX bandwidth EMA did not use alpha 0.5");

    traffic.add_accessor("192.0.2.10:40000");
    traffic.add_accessor("192.0.2.10:40000");
    traffic.add_accessor("192.0.2.11:40001");
    auto accessors = traffic.accessors();
    require(accessors.size() == 2 && accessors.at("192.0.2.10:40000") == 2 &&
                accessors.at("192.0.2.11:40001") == 1,
            "Service accessors were not aggregated and sorted");
    traffic.remove_accessor("192.0.2.10:40000");
    traffic.remove_accessor("192.0.2.11:40001");
    accessors = traffic.accessors();
    require(accessors.size() == 1 && accessors.at("192.0.2.10:40000") == 1,
            "Service accessor connections were not removed correctly");
    traffic.remove_accessor("192.0.2.10:40000");
    require(traffic.accessors().empty(), "Service accessor remained after its last connection closed");

    traffic.sample(first_sample + 2s);
    require(traffic.rx_bytes_per_second() >= 999 && traffic.rx_bytes_per_second() <= 1000,
            "RX bandwidth EMA did not decay during an idle window");
    require(traffic.tx_bytes_per_second() >= 1499 && traffic.tx_bytes_per_second() <= 1500,
            "TX bandwidth EMA did not decay during an idle window");
}

void verify_status_fragmentation()
{
    const auto maximum = std::numeric_limits<std::uint64_t>::max();
    njson services = njson::array();
    for (std::size_t index = 0; index < 256; ++index)
    {
        auto prefix = "service-" + std::to_string(index) + "-";
        auto name = prefix + std::string(64 - prefix.size(), static_cast<char>('a' + index % 26));
        njson accessors = njson::object();
        for (std::size_t accessor = 0; accessor < 4; ++accessor)
        {
            accessors["203.0.113." + std::to_string((index * 4 + accessor) % 256) + ":" +
                      std::to_string(40000 + accessor)] = 1;
        }
        services.push_back(njson{{"service", std::move(name)},
                                 {"protocol", index % 2 == 0 ? "tcp" : "udp"},
                                 {"rx_bytes", maximum},
                                 {"tx_bytes", maximum},
                                 {"rx_bytes_per_second", maximum},
                                 {"tx_bytes_per_second", maximum},
                                 {"accessors", std::move(accessors)}});
    }

    njson base{{"request_id", maximum},
               {"node_id", "master-1"},
               {"uptime_ms", maximum}};
    base["agents"] = njson::array();
    base["services"] = services;
    base["relays"] = njson::array();
    for (std::size_t index = 0; index < 1000; ++index)
    {
        base["relays"].push_back(njson{{"mode", "multi"}, {"role", "ingress"},
                                     {"service", "ssh"}, {"protocol", "tcp"},
                                     {"epoch", maximum}, {"flow_id", maximum - index},
                                     {"agent_peer", "[2001:db8::1]:49152"},
                                     {"path", {"master-1", "node-b", "node-c"}}});
    }
    const CtrlMessage message{CtrlCommand::ServerStatusReported, std::move(base)};
    const auto frames = WireMessage::pack(message);
    require(frames.size() > WireMessage::max_payload_length + WireMessage::header_length,
            "Oversized server status was not fragmented");
    MessageReceiver receiver;
    std::optional<CtrlMessage> complete;
    for (std::size_t offset = 0; offset < frames.size();)
    {
        const auto remaining = std::span<const std::uint8_t>(frames).subspan(offset);
        const auto length = WireMessage::decode_length(remaining.first<WireMessage::header_length>());
        complete = receiver.receive(remaining.subspan(WireMessage::header_length, length));
        offset += WireMessage::header_length + length;
        require(complete.has_value() == (offset == frames.size()), "Partial status reached the business layer");
    }
    require(complete && complete->params == message.params,
            "Server status fragmentation lost or duplicated data");
}

} // namespace

int main()
{
    try
    {
        verify_service_ownership();
        verify_service_traffic_ema();
        verify_status_fragmentation();
        std::cout << "[PASS] Node traffic sampling, accessor lifetime and large status fragmentation\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
