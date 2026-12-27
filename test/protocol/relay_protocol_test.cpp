#include "udp_channel.h"
#include "message.h"
#include "peer_identity.h"

#include <algorithm>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <string>
#include <type_traits>
#include <utility>

using DecodeLengthFunction = decltype(&WireMessage::decode_length);
static_assert(std::is_invocable_r_v<std::uint32_t, DecodeLengthFunction, const WireMessage::Header &>);
static_assert(!std::is_invocable_v<DecodeLengthFunction,
                                   const std::array<std::uint8_t, WireMessage::header_length - 1> &>);
static_assert(ctrl_command_group(CtrlCommand::RelayPeerOpen) == CtrlCommand::Relay);
static_assert(ctrl_command_subgroup(CtrlCommand::RelayPeerOpen) == CtrlCommand::RelayPeer);
static_assert(ctrl_command_subgroup(CtrlCommand::RelayOpen) == CtrlCommand::Relay);
static_assert(ctrl_command_group(CtrlCommand::Unknown) == CtrlCommand::Unknown);
static_assert(ctrl_command_subgroup(CtrlCommand::Unknown) == CtrlCommand::Unknown);

namespace
{
void require(bool condition, const std::string &message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

void require_throws(const std::function<void()> &operation, const std::string &message)
{
    try
    {
        operation();
    }
    catch (const std::exception &)
    {
        return;
    }
    throw std::runtime_error(message);
}

CtrlMessage unpack_message(const BytesBuf &frame)
{
    require(frame.size() >= WireMessage::header_length, "Packed frame is missing its length header");
    const auto length =
        WireMessage::decode_length(std::span<const std::uint8_t>(frame).first<WireMessage::header_length>());
    require(frame.size() == WireMessage::header_length + length, "Packed frame length does not match its payload");
    return CtrlMessage::deserialize(std::span<const std::uint8_t>(frame.data() + WireMessage::header_length, length));
}

void test_control_commands()
{
    const CtrlMessage known{CtrlCommand::RelayOpen, njson{{"request_id", 42}}};
    require(known.command == "relay.open", "Control command enum has the wrong wire name");
    require(known.type() == CtrlCommand::RelayOpen, "Known control command was not parsed");
    require(known.params && known.params->at("request_id") == 42, "Control message params were changed");

    struct CommandCase
    {
        CtrlCommand command;
        std::string_view name;
        CtrlCommand group;
        CtrlCommand subgroup;
    };
    for (const auto &[command, name, group, subgroup] : {
             CommandCase{CtrlCommand::Ping, "ping", CtrlCommand::Heartbeat, CtrlCommand::Heartbeat},
             CommandCase{CtrlCommand::RelayOpen, "relay.open", CtrlCommand::Relay, CtrlCommand::Relay},
             CommandCase{CtrlCommand::RelayPeerOpen, "relay.peer.open", CtrlCommand::Relay, CtrlCommand::RelayPeer},
             CommandCase{CtrlCommand::RelayPeerAttached, "relay.peer.attached", CtrlCommand::Relay, CtrlCommand::RelayPeer},
             CommandCase{CtrlCommand::RelayPeerReady, "relay.peer.ready", CtrlCommand::Relay, CtrlCommand::RelayPeer},
             CommandCase{CtrlCommand::RelayPeerFinished, "relay.peer.finished", CtrlCommand::Relay, CtrlCommand::RelayPeer},
             CommandCase{CtrlCommand::RelayPeerClose, "relay.peer.close", CtrlCommand::Relay, CtrlCommand::RelayPeer},
             CommandCase{CtrlCommand::LinkPrepare, "link.prepare", CtrlCommand::Link, CtrlCommand::Link},
             CommandCase{CtrlCommand::LinkAttached, "link.attached", CtrlCommand::Link, CtrlCommand::Link},
             CommandCase{CtrlCommand::FlowOpen, "flow.open", CtrlCommand::Flow, CtrlCommand::Flow},
             CommandCase{CtrlCommand::FlowOpened, "flow.opened", CtrlCommand::Flow, CtrlCommand::Flow},
             CommandCase{CtrlCommand::FlowClose, "flow.close", CtrlCommand::Flow, CtrlCommand::Flow},
             CommandCase{CtrlCommand::FlowCloseRequest, "flow.close.request", CtrlCommand::Flow, CtrlCommand::Flow},
             CommandCase{CtrlCommand::ClusterJoined, "cluster.joined", CtrlCommand::Cluster, CtrlCommand::Cluster},
             CommandCase{CtrlCommand::TopologyMembers, "topology.members", CtrlCommand::Topology, CtrlCommand::Topology},
             CommandCase{CtrlCommand::TopologyReport, "topology.report", CtrlCommand::Topology, CtrlCommand::Topology},
             CommandCase{CtrlCommand::TopologyQuery, "topology.query", CtrlCommand::Topology, CtrlCommand::Topology},
             CommandCase{CtrlCommand::TopologySnapshot, "topology.snapshot", CtrlCommand::Topology, CtrlCommand::Topology},
             CommandCase{CtrlCommand::ServerIdentified, "server.identified", CtrlCommand::Server, CtrlCommand::Server},
             CommandCase{CtrlCommand::ServerStatusQuery, "server.status.query", CtrlCommand::Server, CtrlCommand::Server},
             CommandCase{CtrlCommand::ServerTrafficReported, "server.traffic.reported", CtrlCommand::Server, CtrlCommand::Server},
             CommandCase{CtrlCommand::ServiceRegister, "service.register", CtrlCommand::Service, CtrlCommand::Service},
             CommandCase{CtrlCommand::ServiceResult, "service.result", CtrlCommand::Service, CtrlCommand::Service},
             CommandCase{CtrlCommand::RevocationQuery, "revocation.query", CtrlCommand::Revocation, CtrlCommand::Revocation},
             CommandCase{CtrlCommand::RevocationUpdate, "revocation.update", CtrlCommand::Revocation, CtrlCommand::Revocation},
             CommandCase{CtrlCommand::RevocationSnapshot, "revocation.snapshot", CtrlCommand::Revocation, CtrlCommand::Revocation},
             CommandCase{CtrlCommand::RevocationResult, "revocation.result", CtrlCommand::Revocation, CtrlCommand::Revocation},
             CommandCase{CtrlCommand::ServiceListed, "service.listed", CtrlCommand::Service, CtrlCommand::Service}})
    {
        const auto message = unpack_message(WireMessage::pack(CtrlMessage{command}));
        require(message.command == name && message.type() == command, "Control command wire mapping is inconsistent");
        require(ctrl_command_group(message.type()) == group && ctrl_command_subgroup(message.type()) == subgroup,
                "Control command was assigned to the wrong group or subgroup");
    }

    require(parse_ctrl_command("relay.peer.unknown") == CtrlCommand::Unknown &&
                parse_ctrl_command("flow.unknown") == CtrlCommand::Unknown,
            "Unknown commands acquired a known command group");

    const CtrlMessage custom{"app.custom", njson{{"value", true}}};
    require(custom.type() == CtrlCommand::Unknown, "Custom control command was treated as a built-in command");
    require_throws([]() { static_cast<void>(CtrlMessage{CtrlCommand::Unknown}); },
                   "Unknown control command was serialized");
    require_throws([]() { static_cast<void>(CtrlMessage{CtrlCommand::RelayPeer}); },
                   "A classification-only enum value was serialized as a command");
}

void test_revocation_snapshots()
{
    Revocations replica(std::filesystem::path{});
    const auto initial = replica.snapshot();
    auto unordered = initial;
    unordered["version"] = 2u;
    const std::string low(64, 'a'), high(64, 'f');
    unordered["disabled_ids"] = {"z", "a"};
    unordered["revoked_fingerprints"] = {high, low};
    Revocations ordered(std::filesystem::path{});
    ordered.apply(unordered, {});
    const auto sorted = ordered.snapshot();
    require(sorted["disabled_ids"] == njson::array({"a", "z"}) &&
                sorted["revoked_fingerprints"] == njson::array({low, high}), "Unstable snapshot order");
    for (const auto key : {"disabled_ids", "revoked_fingerprints"})
    {
        auto duplicate = unordered;
        duplicate[key].push_back(unordered.at(key).front());
        require_throws([&] { replica.apply(duplicate, {}); }, "Duplicate policy entry accepted");
    }
    auto current = initial;
    current["version"] = 2u;
    current["disabled_ids"] = njson::array({"admin-laptop"});
    require(replica.apply(current, {}), "New policy was ignored");
    require(!replica.apply(current, {}), "Identical policy was applied twice");
    require_throws([&] { replica.apply(initial, {}); }, "Policy rollback accepted");
    auto candidate = current;
    candidate["disabled_ids"].clear();
    require_throws([&] { replica.apply(candidate, {}); }, "Conflicting policy with same version accepted");
    candidate["version"] = 3u;
    candidate["revoked_fingerprints"] = njson::array({"bad"});
    require_throws([&] { replica.apply(candidate, {}); }, "Malformed fingerprint accepted");
    require(replica.snapshot() == current, "Failed policy update changed the active list");

    const PeerIdentity admin{PeerRole::Dashboard, "monitor", std::string(64, 'a')};
    require_throws([&] {
        replica.update(njson{{"version", 2u}, {"action", "disable"}, {"value", "new"}, {"extra", true}}, {}, admin);
    }, "Unknown edit field accepted");
    const auto edit = [&](const char *action, const std::string &value) {
        return replica.update(njson{{"version", replica.version()}, {"action", action}, {"value", value}}, {}, admin);
    };
    require_throws([&] { edit("disable", "bad id"); }, "Invalid device ID accepted");
    require_throws([&] { edit("revoke", admin.fingerprint); }, "Active Dashboard fingerprint revoked");
    require_throws([&] { edit("revoke", "bad"); }, "Invalid fingerprint accepted");
    require(replica.snapshot() == current, "Rejected edit changed the list");

    for (std::size_t i = 1; i < max_revocations; ++i)
        current["disabled_ids"].push_back("phone-" + std::to_string(i));
    current["version"] = 3u;
    require(replica.apply(current, {}), "Full list rejected");
    current["revoked_fingerprints"].push_back(std::string(64, 'b'));
    current["version"] = 4u;
    require_throws([&] { replica.apply(current, {}); }, "Oversized mixed snapshot accepted");
    require_throws([&] { edit("revoke", std::string(64, 'b')); }, "Oversized edit accepted");
    require(replica.version() == 3, "Rejected update advanced version");
    edit("enable", "admin-laptop");
    const auto saved = edit("revoke", std::string(64, 'b'));
    require(saved == replica.snapshot(), "Dashboard reply differs from the applied policy");
    require(replica.version() == 5 && saved["disabled_ids"].size() == max_revocations - 1,
            "Removing a device did not free a slot for a fingerprint");
}

void test_revoked_device_metadata()
{
    Revocations policy(std::filesystem::path{});
    const PeerIdentity admin{PeerRole::Dashboard, "monitor", std::string(64, 'a')};
    const std::string digest(64, 'b');
    njson edit{{"version", 1u}, {"action", "revoke"}, {"value", digest}, {"device_id", "bad id"}};
    require_throws([&] { policy.update(edit, {}, admin); }, "Invalid device label accepted");
    edit["device_id"] = "phone";
    const auto saved = policy.update(edit, {}, admin);
    require(saved.at("revoked_devices").at(digest) == "phone", "Missing certificate label");
    require(!policy.snapshot().contains("revoked_devices"), "Management labels leaked to Agent snapshot");
    PeerIdentity peer{PeerRole::Agent, "phone", digest, std::chrono::system_clock::time_point::max()};
    require(policy.denied(peer), "Named certificate not revoked");
    peer.fingerprint = std::string(64, 'c');
    require(!policy.denied(peer), "Device label incorrectly used as a device ban");
    edit["version"] = 2u;
    edit["action"] = "unrevoke";
    require_throws([&] { policy.update(edit, {}, admin); }, "Unexpected device label accepted");
    edit.erase("device_id");
    require(!policy.update(edit, {}, admin).contains("revoked_devices"), "Restored certificate kept its label");
}

void test_common_json_validation()
{
    require(config::optional_string(njson::object(), "reason", "fallback") == "fallback",
            "Missing optional string did not use its fallback");
    require(config::optional_string(njson{{"reason", "closed"}}, "reason", "fallback") == "closed",
            "Optional string was not parsed");
    require_throws([]() { config::optional_string(njson{{"reason", 42}}, "reason", "fallback"); },
                   "Non-string optional field was accepted");

    initialize_logger_config(njson{{"log", {{"debug_enable", true}}}});
    require(proxy_is_debug_enabled(), "Logger debug flag was not enabled");
    initialize_logger_config(njson::object());
    require(!proxy_is_debug_enabled(), "Missing log config did not restore the default debug flag");
    require_throws([]() { initialize_logger_config(njson{{"log", {{"debug_enable", "yes"}}}}); },
                   "Non-boolean logger debug flag was accepted");
    require_throws([]() { initialize_logger_config(njson{{"log", {{"unknown", true}}}}); },
                   "Unknown logger field was accepted");
}

void test_round_trip(int role)
{
    constexpr uint64_t uuid = 42;
    constexpr uint64_t ticket = 0xfedcba9876543210ULL;
    const auto message = RelayAttach::to_msg({role, uuid, ticket});
    require(message.command == "relay.attach", "Unexpected relay attach command");
    require(message.params.has_value(), "Relay attach params are missing");
    require(message.params->at("role") == role, "Unexpected serialized relay role");
    require(message.params->at("uuid").is_number_unsigned(), "Relay UUID must be an unsigned integer");
    require(message.params->at("ticket").is_number_unsigned(), "Relay ticket must be an unsigned integer");

    const auto frame = WireMessage::pack(message);
    require(message.command == "relay.attach" && message.params.has_value(),
            "Packing an lvalue modified the original control message");
    const auto parsed = RelayAttach::from_msg(unpack_message(frame));
    require(parsed.role == role, "Relay role did not survive the framed CBOR round trip");
    require(parsed.uuid == uuid, "Relay UUID did not survive the framed CBOR round trip");
    require(parsed.ticket == ticket, "Relay ticket did not survive the framed CBOR round trip");
}

void test_attach_validation()
{
    constexpr uint64_t uuid = 42;
    constexpr uint64_t ticket = 99;
    const auto valid_params = njson{{"role", RelayAttach::Producer}, {"uuid", uuid}, {"ticket", ticket}};

    require_throws([&]() { RelayAttach::to_msg({99, uuid, ticket}); }, "Invalid relay role was accepted");
    require_throws([&]() { RelayAttach::to_msg({RelayAttach::Producer, 0, ticket}); },
                   "Zero relay UUID was accepted");
    require_throws([&]() { RelayAttach::to_msg({RelayAttach::Producer, uuid, 0}); },
                   "Zero ticket was accepted");
    require_throws([&]() { RelayAttach::from_msg(CtrlMessage{"relay.open", valid_params}); },
                   "Unexpected command was accepted as relay.attach");
    require_throws([&]() { RelayAttach::from_msg(CtrlMessage{"relay.attach"}); }, "Missing params were accepted");
    require_throws([&]() { RelayAttach::from_msg(CtrlMessage{"relay.attach", njson::array()}); },
                   "Non-object params were accepted");
    require_throws(
        [&]() {
            RelayAttach::from_msg(CtrlMessage{"relay.attach", njson{{"uuid", uuid}, {"ticket", ticket}}});
        },
        "Missing role was accepted");
    require_throws(
        [&]() {
            RelayAttach::from_msg(
                CtrlMessage{"relay.attach", njson{{"role", "producer"}, {"uuid", uuid}, {"ticket", ticket}}});
        },
        "Non-integer role was accepted");
    require_throws(
        [&]() {
            RelayAttach::from_msg(
                CtrlMessage{"relay.attach", njson{{"role", 99}, {"uuid", uuid}, {"ticket", ticket}}});
        },
        "Unknown role was accepted");
    require_throws(
        [&]() {
            RelayAttach::from_msg(
                CtrlMessage{"relay.attach", njson{{"role", RelayAttach::Producer}, {"ticket", ticket}}});
        },
        "Missing relay UUID was accepted");
    require_throws(
        [&]() {
            RelayAttach::from_msg(
                CtrlMessage{"relay.attach",
                            njson{{"role", RelayAttach::Producer}, {"uuid", "not-a-number"}, {"ticket", ticket}}});
        },
        "Non-numeric relay UUID was accepted");
    require_throws(
        [&]() {
            RelayAttach::from_msg(CtrlMessage{
                "relay.attach", njson{{"role", RelayAttach::Producer}, {"uuid", -1}, {"ticket", ticket}}});
        },
        "Negative relay UUID was accepted");
    require_throws(
        [&]() {
            RelayAttach::from_msg(CtrlMessage{
                "relay.attach", njson{{"role", RelayAttach::Producer}, {"uuid", uint64_t{0}}, {"ticket", ticket}}});
        },
        "Zero relay UUID was accepted");
    require_throws(
        [&]() {
            RelayAttach::from_msg(
                CtrlMessage{"relay.attach", njson{{"role", RelayAttach::Producer}, {"uuid", uuid}}});
        },
        "Missing ticket was accepted");
    require_throws(
        [&]() {
            RelayAttach::from_msg(CtrlMessage{
                "relay.attach",
                njson{{"role", RelayAttach::Producer}, {"uuid", uuid}, {"ticket", "not-a-number"}}});
        },
        "Non-numeric ticket was accepted");
    require_throws(
        [&]() {
            RelayAttach::from_msg(
                CtrlMessage{"relay.attach",
                            njson{{"role", RelayAttach::Producer}, {"uuid", uuid}, {"ticket", uint64_t{0}}}});
        },
        "Zero ticket was accepted");

    RelayAttach stream{RelayAttach::Producer, uuid, ticket, RelayAttach::ConnectionId{}};
    for (std::size_t i = 0; i < stream.connection_id->size(); ++i)
    {
        (*stream.connection_id)[i] = static_cast<std::uint8_t>(i * 7);
    }
    const auto encoded = RelayAttach::to_msg(stream);
    require(RelayAttach::from_msg(encoded).connection_id == stream.connection_id,
            "Connection ID failed its exact-byte round trip");
    for (const auto &invalid : {njson(1), njson(""), njson(std::string(63, '0')),
                               njson(std::string(65, '0')), njson(std::string(64, 'g'))})
    {
        auto bad = encoded;
        (*bad.params)["connection_id"] = invalid;
        require_throws([&] { RelayAttach::from_msg(bad); }, "Malformed connection ID accepted");
    }

    auto extended_params = valid_params;
    extended_params["future_field"] = true;
    const auto extended = RelayAttach::from_msg(CtrlMessage{"relay.attach", std::move(extended_params)});
    require(extended.role == RelayAttach::Producer && extended.uuid == uuid && extended.ticket == ticket,
            "Additional relay.attach params should be ignored");
}

void test_frame_validation()
{
    const BytesBuf expected_ping_frame{0x00, 0x00, 0x00, 0x0e, 0xa1, 0x67, 0x63, 0x6f, 0x6d,
                                       0x6d, 0x61, 0x6e, 0x64, 0x64, 0x70, 0x69, 0x6e, 0x67};
    require(WireMessage::pack(CtrlMessage{CtrlCommand::Ping}) == expected_ping_frame,
            "The packed ping frame changed its wire representation");

    const CtrlMessage nested_message{
        "test.message", njson{{"nested", njson{{"enabled", true}, {"values", njson::array({1, 2, 3})}}}}};
    const auto nested_frame = WireMessage::pack(nested_message);
    const auto nested_round_trip = unpack_message(nested_frame);
    require(nested_round_trip.command == nested_message.command && nested_round_trip.params == nested_message.params,
            "Nested control message did not survive a framed CBOR round trip");

    WireMessage::Header empty_length{};
    require_throws([&]() { WireMessage::decode_length(empty_length); }, "Zero payload length was accepted");

    WireMessage::Header oversized_length{0, 1, 0, 1};
    require_throws([&]() { WireMessage::decode_length(oversized_length); }, "Oversized payload length was accepted");

    require_throws([]() { WireMessage::pack(CtrlMessage{"invalid-command"}); },
                   "Invalid control command was accepted");
    require_throws([]() { WireMessage::pack(CtrlMessage{"test.message", njson::array()}); },
                   "Non-object control params were accepted");
    require_throws(
        []() {
            WireMessage::pack(
                CtrlMessage{"test.message", njson{{"value", std::string(WireMessage::max_message_length, 'x')}}});
        },
        "Control message larger than 16 MiB was accepted");

    require_throws([&]() { CtrlMessage::deserialize(BytesBuf{0xff}); }, "Malformed CBOR was accepted");
}

std::vector<BytesBuf> frame_payloads(const BytesBuf &frames)
{
    std::vector<BytesBuf> result;
    for (std::size_t offset = 0; offset < frames.size();)
    {
        const auto remaining = std::span<const std::uint8_t>(frames).subspan(offset);
        require(remaining.size() >= WireMessage::header_length, "Truncated fragment header");
        const auto length = WireMessage::decode_length(remaining.first<WireMessage::header_length>());
        require(length <= remaining.size() - WireMessage::header_length, "Truncated fragment body");
        const auto payload = remaining.subspan(WireMessage::header_length, length);
        result.emplace_back(payload.begin(), payload.end());
        offset += WireMessage::header_length + length;
    }
    return result;
}

void test_message_fragmentation()
{
    // Exact encoded boundaries, including the CBOR string length header.
    for (const auto size : {WireMessage::max_payload_length - 1, WireMessage::max_payload_length,
                            WireMessage::max_payload_length + 1, 2 * WireMessage::fragment_payload_length, std::size_t(200000),
                            WireMessage::max_message_length})
    {
        njson params{{"value", std::string(size - 64, 'x')}};
        for (int attempt = 0; attempt < 2; ++attempt)
        {
            const auto encoded = njson::to_cbor(njson{{"command", "test.message"}, {"params", params}}).size();
            auto &value = params["value"].get_ref<std::string &>();
            value.resize(value.size() + size - encoded, 'x');
        }
        const CtrlMessage message{"test.message", params};
        const auto pages = frame_payloads(WireMessage::pack(message));
        require((pages.size() == 1) == (size <= WireMessage::max_payload_length), "Wrong fragmentation boundary");
        MessageReceiver receiver;
        for (std::size_t index = 0; index < pages.size(); ++index)
        {
            const auto complete = receiver.receive(pages[index]);
            require(complete.has_value() == (index + 1 == pages.size()), "A partial message was delivered");
            if (complete)
                require(complete->command == message.command && complete->params == params, "Large round trip changed data");
        }
        if (size == WireMessage::max_message_length)
        {
            MessageReceiver oversized;
            for (std::size_t index = 0; index + 1 < pages.size(); ++index)
                require(!oversized.receive(pages[index]), "Non-final page completed an oversized message");
            auto final = njson::from_cbor(pages.back());
            final["__fragment"][2].get_binary().push_back('x');
            require(!oversized.receive(njson::to_cbor(final)), "Final page exceeded the total message limit");
        }
    }
    const CtrlMessage message{"test.message", njson{{"value", std::string(200000, 'x')}}};
    const auto pages = frame_payloads(WireMessage::pack(message));
    require(pages.size() >= 3, "Missing-page test needs multiple fragments");
    MessageReceiver missing;
    require(!missing.receive(pages[0]), "First fragment was delivered");
    require(!missing.receive(pages.back()), "Final fragment with missing pages was delivered");
    const auto ping = frame_payloads(WireMessage::pack(CtrlMessage{CtrlCommand::Ping})).front();
    require(missing.receive(ping)->type() == CtrlCommand::Ping, "Discard broke the connection");
    std::optional<CtrlMessage> recovered;
    for (const auto &page : pages)
        recovered = missing.receive(page);
    require(recovered && recovered->params == message.params, "Discard prevented the next message");

    MessageReceiver final_only;
    require(!final_only.receive(pages.back()), "Final page alone completed a message");

    MessageReceiver interrupted;
    interrupted.receive(pages[0]);
    for (const auto &page : pages)
        recovered = interrupted.receive(page);
    require(recovered && recovered->params == message.params, "New batch did not replace an incomplete message");

    MessageReceiver inconsistent;
    inconsistent.receive(pages[0]);
    auto changed = njson::from_cbor(pages[1]);
    changed["__fragment"][1] = pages.size() + 1;
    require(!inconsistent.receive(njson::to_cbor(changed)), "Inconsistent page count was accepted");
    require(!inconsistent.receive(pages.back()), "Invalid batch resumed");

    MessageReceiver empty_final;
    for (std::size_t index = 0; index + 1 < pages.size(); ++index)
        empty_final.receive(pages[index]);
    auto final = njson::from_cbor(pages.back());
    final["__fragment"][2] = njson::binary(BytesBuf{});
    require(!empty_final.receive(njson::to_cbor(final)), "Empty final page was accepted");

    for (const auto &invalid : {njson::array({0u, 0u, njson::binary(BytesBuf{1})}),
                               njson::array({0u, 100000u, njson::binary(BytesBuf{1})}),
                               njson::array({0u, 2u, njson::binary(BytesBuf{1})}),
                               njson::array({2u, 2u, njson::binary(BytesBuf{1})})})
        require(!missing.receive(njson::to_cbor(njson{{"__fragment", invalid}})), "Invalid fragment was accepted");
    require_throws([&] { missing.receive(njson::to_cbor(njson{{"__fragment", "invalid"}})); },
                   "Malformed fragment envelope was accepted");
    require_throws([&] { missing.receive(njson::to_cbor(njson::array())); },
                   "Non-object control payload was accepted");

    for (const auto &invalid : {njson::object(), njson{{"command", 1u}}, njson{{"command", "invalid-command"}},
                               njson{{"command", "ping"}, {"params", njson::array()}}})
    {
        const auto payload = njson::to_cbor(invalid);
        require_throws([&] { missing.receive(payload); }, "Plain message bypassed validation");
        require_throws([&] { CtrlMessage::deserialize(payload); }, "Direct message bypassed validation");
    }

    MessageReceiver malformed;
    auto first = njson::from_cbor(pages[0]);
    first["__fragment"][2].get_binary()[0] = 0xff;
    malformed.receive(njson::to_cbor(first));
    for (std::size_t index = 1; index + 1 < pages.size(); ++index)
        malformed.receive(pages[index]);
    require_throws([&] { malformed.receive(pages.back()); }, "Malformed assembled CBOR was accepted");
    for (const auto &page : pages)
        recovered = malformed.receive(page);
    require(recovered && recovered->params == message.params, "Decode failure left assembly state active");
}

void test_message_size_estimate()
{
    for (const auto &params : {njson{{"value", "small"}},
                               njson{{"value", std::string(140000, 'x')}, {"float", 1.5},
                                     {"binary", njson::binary({0, 1, 255})}, {"nested", njson::array({true, 23, 256})}}})
    {
        const CtrlMessage message{"test.message", params};
        const auto size = njson::to_cbor(njson{{"command", message.command}, {"params", params}}).size();
        WireMessage::validate(message, size + 256);
        require_throws([&] { WireMessage::validate(message, size - 1); }, "Size estimate admitted an oversized message");
    }
}

void test_link_frames()
{
    using Header = LnkFrameHeader;
    using Kind = LnkFrType;
    const Header data{Kind::Data, true, 4096, 0x0102030405060708, 0x1112131415161718};
    const Header::Buffer wire{0x4e, 2, 1, 1, 0, 0, 0x10, 0, 1, 2, 3, 4, 5, 6, 7, 8,
                              0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0, 0, 0, 0, 0, 0, 0, 0};
    require(data.encode() == wire, "NodeLink DATA wire format changed");
    for (const auto &frame : {
             data, Header{Kind::Data, false, Header::maximum_payload, 7, 9},
             Header{Kind::Fin, false, 0, 7, 9}, Header{Kind::Reset, false, 512, 7, 9},
             Header{Kind::Ping, false, 0, 7, 0, UINT64_MAX}, Header{Kind::Pong, false, 0, 7, 0, UINT64_MAX},
             Header{Kind::Attach, false, 512, 7}, Header{Kind::Attached, false, 512, 7},
             Header{Kind::Credit, true, 0, 7, 9, 1048576}})
    {
        const auto decoded = Header::decode(frame.encode());
        require(decoded.kind == frame.kind && decoded.reverse == frame.reverse && decoded.epoch == frame.epoch &&
                    decoded.id == frame.id && decoded.body_length == frame.body_length && decoded.sequence == frame.sequence,
                "NodeLink header round trip failed for type " + std::to_string(static_cast<int>(frame.kind)));
    }

    // Mutate raw magic, version, type (including retired type 6) and flags independently.
    for (const auto [offset, byte] : {std::pair{0, 0}, {1, 1}, {2, 255}, {2, 6}, {3, 2}})
    {
        auto bytes = wire;
        bytes[offset] = static_cast<std::uint8_t>(byte);
        require_throws([&] { Header::decode(bytes); }, "Accepted invalid NodeLink byte " + std::to_string(offset));
    }
    for (const auto &bad : {
             Header{Kind::Data, false, 1, 0, 9}, Header{Kind::Data, false, 1, 7, 0},
             Header{Kind::Data, false, 1, 7, 9, 1}, Header{Kind::Data, false, Header::maximum_payload + 1, 7, 9},
             Header{Kind::Fin, false, 1, 7, 9}, Header{Kind::Reset, false, 513, 7, 9},
             Header{Kind::Credit, false, 0, 7, 9, 0}, Header{Kind::Credit, false, 1, 7, 9, 1},
             Header{Kind::Credit, false, 0, 7, 0, 1}, Header{Kind::Ping, false, 0, 7},
             Header{Kind::Pong, true, 0, 7, 0, 1}, Header{Kind::Attach, false, 0, 7}})
    {
        require_throws([&] { Header::decode(bad.encode()); },
                       "Accepted invalid NodeLink fields for type " + std::to_string(static_cast<int>(bad.kind)));
    }
}

void test_udp_session_header()
{
    constexpr std::uint64_t session_id = 0x0102030405060708ULL;
    const DatagramHeader::Buffer expected{1, 2, 3, 4, 5, 6, 7, 8};
    const auto encoded = DatagramHeader::encode(session_id);
    require(encoded == expected, "UDP session ID was not encoded in network byte order");
    const auto decoded = DatagramHeader::decode(encoded);
    require(decoded && *decoded == session_id, "UDP session ID did not survive a header round trip");

    DatagramHeader::Buffer zero{};
    require(!DatagramHeader::decode(zero), "Zero UDP session ID was accepted");
    require(!DatagramHeader::decode(std::span(encoded).first(7)), "Short UDP session header was accepted");
    require_throws([]() { DatagramHeader::encode(0); }, "Zero UDP session ID was encoded");
    require(DatagramHeader::maximum_user_payload + DatagramHeader::length ==
                DatagramHeader::maximum_wire_payload,
            "UDP payload limit does not reserve room for the session header");
}

void test_mtu_schedule()
{
    using namespace std::chrono_literals;
    const auto now = PathMTU::Clock::now();
    PathMTU path;
    auto tick = [&](bool ok) {
        path.sent();
        return path.next(ok, now);
    };
    require(tick(false).empty(), "A failed ordinary echo launched size probes");
    const auto initial = tick(true);
    require(initial.size() == 7 && std::ranges::count(initial, 1200) == 1 && std::ranges::count(initial, 576) == 1,
            "The first reply did not launch the full cold batch");
    require(tick(true).empty(), "A second RTT started a duplicate batch");
    for (auto it = initial.rbegin(); it != initial.rend(); ++it)
    {
        require(!path.measured(now), "An incomplete batch published a partial measurement");
        const bool ready = path.record(*it, *it <= 1300, *it > 1300 ? 1300 : 0, now);
        require(ready == !path.pending(), "A partial batch woke a connection early");
    }
    require(!path.pending() && path.measured(now) == 1300, "Reordered replies lost the largest confirmed size");
    for (unsigned sent = 4; sent < 60; ++sent)
        require(tick(true).empty(), "PMTU refresh was triggered before 60 ordinary echoes");

    const auto refresh = tick(true);
    require(refresh.size() == 1 && refresh.front() == 1500, "Missing single-size refresh on the 60th echo");
    path.record(1500, false, 1372, now);
    require(path.measured(now) == 1300, "An unconfirmed hint replaced the cached value");
    const auto hinted = tick(true);
    require(hinted.size() == 1 && hinted.front() == 1372, "A router hint did not advance on the next tick");
    path.record(1372, true, 0, now);
    require(path.measured(now) == 1372 && tick(true).empty(), "A confirmed router hint did not finish the refresh");
    const auto later = now + 121s;
    require(!path.measured(later), "An expired measurement remained usable");
    const auto cold = path.next(true, later);
    require(!cold.empty(), "Expired measurement did not start a new batch");
    path.record(cold.back(), true, 0, later);
    require(!path.measured(later), "An early reply revived an expired measurement");

    PathMTU lost;
    for (const auto size : lost.next(true, now))
        lost.record(size, false, 0, now);
    require(lost.cached(now) && !lost.measured(now) && lost.next(true, now + 4s).empty(),
            "A failed size batch must suppress retries without reporting a measured MTU");
    const auto recovered = lost.next(true, now + 5s);
    require(recovered.size() == initial.size(), "A failed batch did not expire");
    for (const auto size : recovered)
        require(lost.record(size, true, 0, now + 5s) == (size == PathMTU::maximum),
                "The maximum reply must wake waiters exactly once");

    // Exercise the real batch and subsequent RTT ticks for every IPv4 boundary, including total loss.
    for (unsigned mtu = PathMTU::minimum - 1; mtu <= PathMTU::maximum; ++mtu)
    {
        PathMTU silent;
        for (unsigned round = 0;; ++round)
        {
            silent.sent();
            const auto sizes = silent.next(true, now);
            if (sizes.empty())
                break;
            require(round < 16 && (round == 0 || sizes.size() == 1), "Invalid incremental MTU search");
            for (auto size : sizes)
                silent.record(size, size <= mtu, 0, now);
        }
        require(!silent.pending() && silent.measured(now) == (mtu < PathMTU::minimum ? 0 : mtu),
                "Silent loss produced an incorrect path MTU");
    }
}

void test_udp_limits()
{
    require(UdpLimits::budget(1300, false) == 1256 && UdpLimits::budget(1300, true) == 1224,
            "UDP headers were counted incorrectly");
    njson params = njson::object();
    UdpLimits{1224, 1324}.write(params);
    const auto limits = UdpLimits::read(params);
    require(limits.intersect({1256, 1256}).reverse == 1256 && limits.intersect({}).forward == 0,
            "Peer limit or legacy negotiation failed");
    params["udp_forward_bytes"] = 0u;
    require_throws([&]() { UdpLimits::read(params); }, "Zero fragment budget accepted");
}

void test_protocol_selection()
{
    require(config::message_protocol(njson{{"protocol", "tcp"}}) == RelayProtocol::Tcp,
            "TCP protocol was not parsed");
    require(config::message_protocol(njson{{"protocol", "tls"}}) == RelayProtocol::Tls,
            "TLS protocol was not parsed");
    require(relay_protocol_name(RelayProtocol::Tls) == "tls", "TLS protocol name was not serialized");
    require(config::message_protocol(njson{{"protocol", "udp"}}) == RelayProtocol::Udp,
            "UDP protocol was not parsed");
    require(config::message_protocol(njson{{"protocol", "dtls"}}) == RelayProtocol::Dtls &&
                relay_protocol_name(RelayProtocol::Dtls) == "dtls", "DTLS protocol round trip failed");
    require(is_encrypted(RelayProtocol::Dtls) && relay_transport(RelayProtocol::Dtls) == RelayProtocol::Udp,
            "DTLS changed its carrier or lost encryption");
    require_throws([]() { config::message_protocol(njson::object()); }, "Missing protocol was accepted");
    require_throws([]() { config::message_protocol(njson{{"protocol", "quic"}}); },
                   "Unknown protocol was accepted");
    require_throws([]() { config::required_protocol(njson::object(), "service"); },
                   "Missing configuration protocol was accepted");

}
} // namespace

int main()
{
    try
    {
        test_control_commands();
        test_revocation_snapshots();
        test_revoked_device_metadata();
        test_common_json_validation();
        test_round_trip(RelayAttach::Producer);
        test_round_trip(RelayAttach::Consumer);
        test_attach_validation();
        test_frame_validation();
        test_message_fragmentation();
        test_message_size_estimate();
        test_link_frames();
        test_udp_session_header();
        test_mtu_schedule();
        test_udp_limits();
        test_protocol_selection();
        std::cout << "[PASS] relay framing, UDP session header, and validation\n";
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return 1;
    }
}
