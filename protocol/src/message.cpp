#include "message.h"
#include <map>
#include <algorithm>
#include <asio/ip/address.hpp>
#include <cassert>
#include <fstream>
#include <stdexcept>
#include <string_view>
#include <utility>

static constexpr std::pair<RelayProtocol, std::string_view> relay_protocols[] = {
    {RelayProtocol::Tcp, "tcp"},
    {RelayProtocol::Tls, "tls"},
    {RelayProtocol::Udp, "udp"},
    {RelayProtocol::Dtls, "dtls"},
};

std::string_view relay_protocol_name(RelayProtocol protocol) noexcept
{
    const auto entry =
        std::ranges::find_if(relay_protocols, [protocol](const auto &item) { return item.first == protocol; });
    return entry == std::end(relay_protocols) ? "unknown" : entry->second;
}

RelayProtocol parse_relay_protocol(std::string_view value)
{
    const auto entry =
        std::ranges::find_if(relay_protocols, [value](const auto &item) { return item.second == value; });
    if (entry == std::end(relay_protocols))
    {
        throw std::invalid_argument("protocol must be tcp, tls, udp, or dtls");
    }
    return entry->first;
}

static constexpr std::pair<CtrlCommand, std::string_view> ctrl_commands[] = {
    {CtrlCommand::RevocationQuery, "revocation.query"},
    {CtrlCommand::RevocationUpdate, "revocation.update"},
    {CtrlCommand::RevocationSnapshot, "revocation.snapshot"},
    {CtrlCommand::RevocationResult, "revocation.result"},
    {CtrlCommand::Ping, "ping"},
    {CtrlCommand::Pong, "pong"},
    {CtrlCommand::RelayAttach, "relay.attach"},
    {CtrlCommand::ServerIdentify, "server.identify"},
    {CtrlCommand::ServerIdentified, "server.identified"},
    {CtrlCommand::ServiceRegister, "service.register"},
    {CtrlCommand::ServiceResult, "service.result"},
    {CtrlCommand::ServiceLookup, "service.lookup"},
    {CtrlCommand::ServiceLocated, "service.located"},
    {CtrlCommand::ServiceList, "service.list"},
    {CtrlCommand::ServiceListed, "service.listed"},
    {CtrlCommand::ServerLoad, "server.load"},
    {CtrlCommand::ServerLoaded, "server.loaded"},
    {CtrlCommand::ServerTraffic, "server.traffic"},
    {CtrlCommand::ServerTrafficReported, "server.traffic.reported"},
    {CtrlCommand::ServerCluster, "server.cluster"},
    {CtrlCommand::ServerStatusQuery, "server.status.query"},
    {CtrlCommand::ServerStatusReport, "server.status.report"},
    {CtrlCommand::ServerStatusReported, "server.status.reported"},
    {CtrlCommand::TopologyMembers, "topology.members"},
    {CtrlCommand::TopologyReport, "topology.report"},
    {CtrlCommand::TopologyQuery, "topology.query"},
    {CtrlCommand::TopologySnapshot, "topology.snapshot"},
    {CtrlCommand::RelayOpen, "relay.open"},
    {CtrlCommand::RelayOpened, "relay.opened"},
    {CtrlCommand::RelayOffer, "relay.offer"},
    {CtrlCommand::RelayReady, "relay.ready"},
    {CtrlCommand::RelayReject, "relay.reject"},
    {CtrlCommand::RelayCancel, "relay.cancel"},
    {CtrlCommand::RelayClosed, "relay.closed"},
    {CtrlCommand::RelayError, "relay.error"},
    {CtrlCommand::RelayDetach, "relay.detach"},
    {CtrlCommand::RelayPeerOpen, "relay.peer.open"},
    {CtrlCommand::RelayPeerAttached, "relay.peer.attached"},
    {CtrlCommand::RelayPeerReady, "relay.peer.ready"},
    {CtrlCommand::RelayPeerFinished, "relay.peer.finished"},
    {CtrlCommand::RelayPeerClose, "relay.peer.close"},
    {CtrlCommand::LinkPrepare, "link.prepare"},
    {CtrlCommand::LinkPrepared, "link.prepared"},
    {CtrlCommand::LinkConnect, "link.connect"},
    {CtrlCommand::LinkReady, "link.ready"},
    {CtrlCommand::LinkError, "link.error"},
    {CtrlCommand::LinkClose, "link.close"},
    {CtrlCommand::LinkClosed, "link.closed"},
    {CtrlCommand::LinkAttach, "link.attach"},
    {CtrlCommand::LinkAttached, "link.attached"},
    {CtrlCommand::FlowPrepare, "flow.prepare"},
    {CtrlCommand::FlowPrepared, "flow.prepared"},
    {CtrlCommand::FlowCommit, "flow.commit"},
    {CtrlCommand::FlowCommitted, "flow.committed"},
    {CtrlCommand::FlowError, "flow.error"},
    {CtrlCommand::FlowClose, "flow.close"},
    {CtrlCommand::FlowClosed, "flow.closed"},
    {CtrlCommand::FlowOpen, "flow.open"},
    {CtrlCommand::FlowOpened, "flow.opened"},
    {CtrlCommand::FlowCloseRequest, "flow.close.request"},
    {CtrlCommand::ClusterJoin, "cluster.join"},
    {CtrlCommand::ClusterJoined, "cluster.joined"},
    {CtrlCommand::ClusterError, "cluster.error"},
};

static_assert(
    [] {
        for (std::size_t i = 0; i < std::size(ctrl_commands); ++i)
        {
            for (std::size_t j = i + 1; j < std::size(ctrl_commands); ++j)
            {
                if (ctrl_commands[i].first == ctrl_commands[j].first ||
                    ctrl_commands[i].second == ctrl_commands[j].second)
                {
                    return false;
                }
            }
        }
        return true;
    }(),
    "Control command values and wire names must be unique");

std::string_view ctrl_command_name(CtrlCommand command) noexcept
{
    const auto entry =
        std::ranges::find_if(ctrl_commands, [command](const auto &item) { return item.first == command; });
    return entry == std::end(ctrl_commands) ? std::string_view{} : entry->second;
}

CtrlCommand parse_ctrl_command(std::string_view command) noexcept
{
    const auto entry =
        std::ranges::find_if(ctrl_commands, [command](const auto &item) { return item.second == command; });
    return entry == std::end(ctrl_commands) ? CtrlCommand::Unknown : entry->first;
}

CtrlMessage::CtrlMessage(std::string command_value, std::optional<njson> params_value)
    : command(std::move(command_value)), params(std::move(params_value))
{
}

CtrlMessage::CtrlMessage(CtrlCommand command_value, std::optional<njson> params_value)
    : command(ctrl_command_name(command_value)), params(std::move(params_value))
{
    if (command.empty())
        throw std::invalid_argument("Unknown control command");
}

CtrlCommand CtrlMessage::type() const noexcept
{
    return parse_ctrl_command(command);
}

namespace config
{
njson load_json(const std::filesystem::path &path)
{
    std::ifstream input(path);
    if (!input)
    {
        throw std::runtime_error("Cannot open configuration file: " + path.string());
    }

    try
    {
        auto root = njson::parse(input);
        if (!root.is_object())
        {
            throw std::runtime_error("Configuration root must be an object");
        }
        return root;
    }
    catch (const njson::exception &exception)
    {
        throw std::runtime_error("Invalid configuration file " + path.string() + ": " + exception.what());
    }
}

void reject_unknown_fields(const njson &object, std::initializer_list<std::string_view> allowed,
                           std::string_view location)
{
    if (!object.is_object())
    {
        throw std::runtime_error(std::string(location) + " must be an object");
    }

    for (const auto &[name, _] : object.items())
    {
        const auto known =
            std::ranges::any_of(allowed, [&name](std::string_view allowed_name) { return name == allowed_name; });
        if (!known)
        {
            const auto field = std::string(location) + "." + name;
            static const std::map<std::string, std::string> migrations{
                {"cluster.port", "set cluster.control_port, tcp_port and udp_port explicitly"},
                {"routing.enabled", "remove enabled, use routing.max_nodes or forwards[].path"},
                {"udp.service_wait_timeout_ms", "remove this field, use udp.setup_timeout_ms for setup deadlines"},
                {"control.advertise_address", "set root.network_ports with a default label"},
                {"cluster.label", "move labels to root.network_ports[]"},
                {"cluster.label_address", "move addresses to root.network_ports[]"},
                {"root.tls", "use certificate for credentials and tcp for the shared TCP/TLS listener"},
                {"proxy.auth_file", "remove auth_file, restrict listeners to loopback and authorize via Agent TLS"},
            };
            const auto hint = migrations.find(field);
            throw std::runtime_error("Unknown configuration field: " + field +
                                     (hint == migrations.end() ? "" : ". Migration: " + hint->second));
        }
    }
}

const njson &required_object(const njson &parent, std::string_view name, std::string_view location)
{
    const auto iterator = parent.find(name);
    if (iterator == parent.end())
    {
        throw std::runtime_error("Missing configuration field: " + std::string(location) + "." + std::string(name));
    }
    if (!iterator->is_object())
    {
        throw std::runtime_error(std::string(location) + "." + std::string(name) + " must be an object");
    }
    return *iterator;
}

std::string required_string(const njson &parent, std::string_view name, std::string_view location)
{
    const auto iterator = parent.find(name);
    if (iterator == parent.end() || !iterator->is_string())
    {
        throw std::runtime_error(std::string(location) + "." + std::string(name) + " must be a string");
    }
    auto value = iterator->get<std::string>();
    if (value.empty())
    {
        throw std::runtime_error(std::string(location) + "." + std::string(name) + " must not be empty");
    }
    return value;
}

std::uint64_t optional_unsigned(const njson &parent, std::string_view name, std::uint64_t default_value,
                                std::uint64_t minimum, std::uint64_t maximum, std::string_view location)
{
    const auto iterator = parent.find(name);
    if (iterator == parent.end())
    {
        return default_value;
    }
    const auto *value = iterator->get_ptr<const njson::number_unsigned_t *>();
    if (!value || *value < minimum || *value > maximum)
    {
        throw std::runtime_error(std::string(location) + "." + std::string(name) + "=" + iterator->dump() +
                                 " must be an unsigned integer in [" + std::to_string(minimum) + ", " +
                                 std::to_string(maximum) + "]");
    }
    return *value;
}

std::uint16_t required_port(const njson &parent, std::string_view name, std::string_view location)
{
    const auto value = optional_unsigned(parent, name, 0, 1, 65535, location);
    if (!parent.contains(name))
    {
        throw std::runtime_error("Missing configuration field: " + std::string(location) + "." + std::string(name));
    }
    return static_cast<std::uint16_t>(value);
}

RelayProtocol required_protocol(const njson &parent, std::string_view location)
{
    try
    {
        return parse_relay_protocol(required_string(parent, "protocol", location));
    }
    catch (const std::invalid_argument &error)
    {
        throw std::runtime_error(std::string(location) + "." + error.what());
    }
}

std::chrono::steady_clock::duration optional_duration(const njson &parent, std::string_view name,
                                                      std::chrono::steady_clock::duration default_value,
                                                      std::string_view location)
{
    const auto default_ms = std::chrono::duration_cast<std::chrono::milliseconds>(default_value).count();
    const auto value = optional_unsigned(parent, name, static_cast<std::uint64_t>(default_ms), 1,
                                         static_cast<std::uint64_t>(max_duration_ms), location);
    return std::chrono::milliseconds(value);
}

std::filesystem::path required_file(const njson &parent, std::string_view name,
                                    const std::filesystem::path &configuration_directory, std::string_view location)
{
    auto path = std::filesystem::path(required_string(parent, name, location));
    if (path.is_relative())
    {
        path = configuration_directory / path;
    }
    path = std::filesystem::absolute(path).lexically_normal();
    if (!std::filesystem::is_regular_file(path))
    {
        throw std::runtime_error(std::string(location) + "." + std::string(name) +
                                 " is not a regular file: " + path.string());
    }
    return path;
}

std::filesystem::path configuration_directory(const std::filesystem::path &path)
{
    return std::filesystem::absolute(path).lexically_normal().parent_path();
}

bool check_illegal_service_name(std::string_view name)
{
    return name.empty() || name.size() > 64 || !std::ranges::all_of(name, [](const char ch) {
               return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '.' ||
                      ch == '_' || ch == '-';
           });
}

const njson &message_params(const CtrlMessage &message)
{
    if (!message.params || !message.params->is_object())
    {
        throw std::invalid_argument("Control message params must be an object");
    }
    return *message.params;
}

static const njson &require_field(const njson &params, std::string_view name)
{
    const auto iterator = params.find(name);
    if (iterator == params.end())
    {
        throw std::invalid_argument(std::string(name) + " is required");
    }
    return *iterator;
}

std::uint64_t require_unsigned(const njson &params, std::string_view name, bool reject_zero)
{
    const auto &value = require_field(params, name);
    if (!value.is_number_unsigned())
    {
        throw std::invalid_argument(std::string(name) + " must be an unsigned integer");
    }
    const auto result = value.get<std::uint64_t>();
    if (reject_zero && result == 0)
    {
        throw std::invalid_argument(std::string(name) + " must not be zero");
    }
    return result;
}

std::optional<std::uint64_t> optional_unsigned(const njson &params, std::string_view name, bool reject_zero)
{
    const auto iterator = params.find(name);
    if (iterator == params.end())
    {
        return std::nullopt;
    }
    if (!iterator->is_number_unsigned())
    {
        throw std::invalid_argument(std::string(name) + " must be an unsigned integer");
    }
    const auto value = iterator->get<std::uint64_t>();
    if (reject_zero && value == 0)
    {
        throw std::invalid_argument(std::string(name) + " must not be zero");
    }
    return value;
}

std::string optional_string(const njson &params, std::string_view name, std::string_view fallback)
{
    const auto iterator = params.find(name);
    if (iterator == params.end())
    {
        return std::string(fallback);
    }
    if (!iterator->is_string())
    {
        throw std::invalid_argument(std::string(name) + " must be a string");
    }
    return iterator->get<std::string>();
}

std::string message_service(const njson &params)
{
    const auto &value = require_field(params, "service");
    if (!value.is_string())
    {
        throw std::invalid_argument("service must be a string");
    }
    auto name = value.get<std::string>();
    if (check_illegal_service_name(name))
    {
        throw std::invalid_argument("service contains invalid characters or has an invalid length");
    }
    return name;
}

std::uint16_t message_data_port(const njson &params)
{
    const auto port = require_unsigned(params, "data_port");
    if (port == 0 || port > 65535)
    {
        throw std::invalid_argument("data_port is outside the valid range");
    }
    return static_cast<std::uint16_t>(port);
}

RelayProtocol message_protocol(const njson &params)
{
    const auto &value = require_field(params, "protocol");
    if (!value.is_string())
    {
        throw std::invalid_argument("protocol must be a string");
    }
    return parse_relay_protocol(value.get_ref<const std::string &>());
}
} // namespace config

std::string exception_description(std::exception_ptr failure)
{
    if (!failure)
        return "none";
    try
    {
        std::rethrow_exception(failure);
    }
    catch (const std::exception &error)
    {
        return error.what();
    }
    catch (...)
    {
        return "unknown exception";
    }
}

static bool message_debug_enabled = false;

bool proxy_is_debug_enabled()
{
    return message_debug_enabled;
}

void initialize_logger_config(const njson &root)
{
    message_debug_enabled = false;
    const auto log = root.find("log");
    if (log == root.end())
    {
        return;
    }

    config::reject_unknown_fields(*log, {"debug_enable"}, "log");
    const auto debug = log->find("debug_enable");
    if (debug != log->end())
    {
        if (!debug->is_boolean())
        {
            throw std::runtime_error("log.debug_enable must be a boolean");
        }
        message_debug_enabled = debug->get<bool>();
    }
}

static bool validate_command(std::string_view command)
{
    if (command.empty() || command.length() > CtrlMessage::max_command_length)
    {
        return false;
    }

    return std::ranges::all_of(command, [](char ch) {
        return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '.';
    });
}

static void validate_message(const CtrlMessage &message)
{
    if (!validate_command(message.command))
    {
        throw std::invalid_argument("Invalid command: " + message.command);
    }

    if (message.params && !message.params->is_object())
    {
        throw std::invalid_argument("Message params must be an object");
    }
}

static njson make_message_json(CtrlMessage message)
{
    validate_message(message);
    njson root = njson::object();
    root["command"] = std::move(message.command);
    if (message.params)
    {
        root["params"] = std::move(*message.params);
    }
    return root;
}

static CtrlMessage parse_message_json(njson root)
{
    if (!root.is_object())
    {
        throw std::logic_error("Top level must be an object");
    }

    const auto command = root.find("command");
    if (command == root.end() || !command->is_string())
    {
        throw std::logic_error("CBOR root must contain a string field 'command'");
    }

    const auto &recv_cmd = command->get_ref<const njson::string_t &>();
    if (!validate_command(recv_cmd))
    {
        throw std::logic_error("Invalid command: " + recv_cmd);
    }

    const auto params = root.find("params");
    if (params != root.end() && !params->is_object())
    {
        throw std::logic_error("CBOR field 'params' must be an object");
    }

    CtrlMessage message{};
    message.command = std::move(command->get_ref<njson::string_t &>());
    if (params != root.end())
    {
        message.params.emplace(std::move(*params));
    }

    return message;
}

CtrlMessage CtrlMessage::deserialize(std::span<const uint8_t> payload)
{
    if (payload.empty())
    {
        throw std::invalid_argument("Payload is empty");
    }
    return parse_message_json(
        njson::from_cbor(payload.begin(), payload.end(), true, true, njson::cbor_tag_handler_t::ignore));
}

static constexpr WireMessage::Header encode_length(std::uint32_t length) noexcept
{
    return {static_cast<std::uint8_t>((length >> 24U) & 0xffU), static_cast<std::uint8_t>((length >> 16U) & 0xffU),
            static_cast<std::uint8_t>((length >> 8U) & 0xffU), static_cast<std::uint8_t>(length & 0xffU)};
}

std::uint32_t WireMessage::decode_length(std::span<const std::uint8_t, header_length> header)
{
    const auto length = (static_cast<std::uint32_t>(header[0]) << 24U) |
                        (static_cast<std::uint32_t>(header[1]) << 16U) | (static_cast<std::uint32_t>(header[2]) << 8U) |
                        static_cast<std::uint32_t>(header[3]);
    if (length == 0 || length > max_payload_length)
    {
        char buffer[256];
        snprintf(buffer, sizeof(buffer), "Invalid payload length: %u (valid range: [1, %zu])", length,
                 max_payload_length);
        throw std::runtime_error(buffer);
    }

    return length;
}

static void append_frame(BytesBuf &frames, const BytesBuf &payload)
{
    const auto header = encode_length(static_cast<std::uint32_t>(payload.size()));
    frames.insert(frames.end(), header.begin(), header.end());
    frames.insert(frames.end(), payload.begin(), payload.end());
}

namespace
{
// Conservatively allow 9 bytes for each scalar or length prefix. Strings and
// binary retain their byte lengths; binary may also carry a 9-byte subtype tag.
std::size_t estimate_cbor_size(const njson &value)
{
    std::size_t size = 9;
    if (value.is_string())
        return size + value.get_ref<const njson::string_t &>().size();
    if (value.is_binary())
        return size + 9 + value.get_binary().size();
    if (value.is_object())
    {
        for (const auto &[key, child] : value.items())
            size += 9 + key.size() + estimate_cbor_size(child);
    }
    else if (value.is_array())
    {
        for (const auto &child : value)
            size += estimate_cbor_size(child);
    }
    return size;
}

} // namespace

void WireMessage::validate(const CtrlMessage &message, std::size_t maximum_length)
{
    validate_message(message);
    // Generous allowance for the fixed command/params envelope, without building a JSON copy.
    const auto size = 64 + message.command.size() + (message.params ? estimate_cbor_size(*message.params) : 0);
    if (size > maximum_length)
        throw std::length_error("Control message exceeds estimated size budget");
}

BytesBuf WireMessage::pack(CtrlMessage message)
{
    const auto payload = njson::to_cbor(make_message_json(std::move(message)));
    if (payload.size() > max_message_length)
        throw std::invalid_argument("Control message exceeds 16 MiB");
    BytesBuf frames;
    if (payload.size() <= max_payload_length)
    {
        append_frame(frames, payload);
        return frames;
    }

    const auto count = (payload.size() + fragment_payload_length - 1) / fragment_payload_length;
    for (std::size_t index = 0; index < count; ++index)
    {
        const auto begin = payload.begin() + index * fragment_payload_length;
        const auto end = begin + std::min(fragment_payload_length, payload.size() - index * fragment_payload_length);
        append_frame(frames, njson::to_cbor(njson{
                                 {"__fragment", njson::array({index, count, njson::binary(BytesBuf(begin, end))})}}));
    }
    return frames;
}

void MessageReceiver::reset() noexcept
{
    assembled_.clear();
    next_page_ = page_count_ = 0;
}

std::optional<CtrlMessage> MessageReceiver::receive(std::span<const std::uint8_t> payload)
{
    if (payload.empty() || payload.size() > WireMessage::max_payload_length)
        throw std::invalid_argument("Invalid control frame payload size");
    auto root = njson::from_cbor(payload.begin(), payload.end(), true, true, njson::cbor_tag_handler_t::ignore);
    if (!root.contains("__fragment"))
    {
        reset();
        return parse_message_json(std::move(root));
    }
    const auto &fragment = root.at("__fragment");
    if (root.size() != 1 || !fragment.is_array() || fragment.size() != 3 || !fragment[0].is_number_unsigned() ||
        !fragment[1].is_number_unsigned() || !fragment[2].is_binary())
        throw std::invalid_argument("Invalid control message fragment envelope");
    const auto index = fragment[0].get<std::uint64_t>();
    const auto count = fragment[1].get<std::uint64_t>();
    const auto &bytes = fragment[2].get_binary();
    constexpr auto chunk = WireMessage::fragment_payload_length;
    constexpr auto max_count = (WireMessage::max_message_length + chunk - 1) / chunk;
    if (index == 0)
    {
        reset(); // A new TCP fragment batch replaces any unfinished message.
        if (count < 2 || count > max_count || bytes.size() != chunk)
        {
            return std::nullopt;
        }
        page_count_ = count;
        next_page_ = 1;
        // Full pages have a fixed length, so the page count bounds the required capacity.
        assembled_.reserve(std::min(page_count_ * chunk, WireMessage::max_message_length));
        assembled_.insert(assembled_.end(), bytes.begin(), bytes.end());
        return std::nullopt;
    }

    if (index != next_page_ || count != page_count_)
    {
        reset();
        return std::nullopt;
    }

    const auto final = index == count - 1;
    const auto valid_size =
        final ? !bytes.empty() && bytes.size() <= std::min(chunk, WireMessage::max_message_length - assembled_.size())
              : bytes.size() == chunk;
    if (!valid_size)
    {
        reset();
        return std::nullopt;
    }

    assembled_.insert(assembled_.end(), bytes.begin(), bytes.end());
    ++next_page_;
    if (!final)
    {
        return std::nullopt;
    }

    auto complete = std::move(assembled_);
    reset();
    return CtrlMessage::deserialize(complete);
}

DatagramHeader::Buffer DatagramHeader::encode(std::uint64_t session_id)
{
    if (session_id == 0)
    {
        throw std::invalid_argument("UDP session ID must not be zero");
    }

    Buffer header{};
    for (std::size_t index = 0; index < header.size(); ++index)
    {
        header[index] = static_cast<std::uint8_t>(session_id >> (56 - index * 8));
    }
    return header;
}

std::optional<std::uint64_t> DatagramHeader::decode(std::span<const std::uint8_t> header) noexcept
{
    if (header.size() != length)
    {
        return std::nullopt;
    }

    std::uint64_t session_id = 0;
    for (const auto byte : header)
    {
        session_id = (session_id << 8) | byte;
    }
    return session_id == 0 ? std::nullopt : std::optional(session_id);
}

std::string encode_hex(std::span<const std::uint8_t> bytes)
{
    constexpr char hex[] = "0123456789abcdef";
    std::string result;
    result.reserve(bytes.size() * 2);
    for (const auto byte : bytes)
    {
        result += hex[byte >> 4];
        result += hex[byte & 15];
    }
    return result;
}

CtrlMessage RelayAttach::to_msg(const RelayAttach &self)
{
    if (self.role != Producer && self.role != Consumer)
    {
        throw std::invalid_argument("Invalid relay role");
    }

    if (self.uuid == 0 || self.ticket == 0)
    {
        throw std::invalid_argument("relay.attach uuid and ticket must not be zero");
    }

    njson params{{"role", self.role}, {"uuid", self.uuid}, {"ticket", self.ticket}};
    if (self.connection_id)
    {
        params["connection_id"] = encode_hex(*self.connection_id);
    }
    return CtrlMessage{CtrlCommand::RelayAttach, std::move(params)};
}

RelayAttach RelayAttach::from_msg(const CtrlMessage &message)
{
    if (message.type() != CtrlCommand::RelayAttach)
    {
        throw std::invalid_argument("Expected relay.attach message");
    }
    const auto &params = config::message_params(message);

    const auto role_iterator = params.find("role");
    if (role_iterator == params.end() || !role_iterator->is_number_integer())
    {
        throw std::invalid_argument("relay.attach role must be an integer");
    }

    if (*role_iterator != Producer && *role_iterator != Consumer)
    {
        throw std::invalid_argument("Invalid relay.attach role");
    }
    const auto role = *role_iterator == Producer ? Producer : Consumer;

    RelayAttach result{role, config::require_unsigned(params, "uuid", true),
                       config::require_unsigned(params, "ticket", true), {}};
    if (params.contains("connection_id"))
    {
        const auto encoded = config::optional_string(params, "connection_id", "");
        result.connection_id.emplace();
        if (encoded.size() != result.connection_id->size() * 2)
        {
            throw std::invalid_argument("Invalid connection_id length");
        }
        const auto nibble = [](char ch) -> unsigned {
            if (ch >= '0' && ch <= '9')
            {
                return ch - '0';
            }
            if (ch >= 'a' && ch <= 'f')
            {
                return ch - 'a' + 10;
            }
            throw std::invalid_argument("Invalid connection_id encoding");
        };
        for (std::size_t i = 0; i < result.connection_id->size(); ++i)
        {
            (*result.connection_id)[i] = (nibble(encoded[i * 2]) << 4) | nibble(encoded[i * 2 + 1]);
        }
    }
    return result;
}

namespace
{
void encode_lnk_integer(std::span<std::uint8_t> output, std::uint64_t value)
{
    for (std::size_t i = output.size(); i != 0; --i)
    {
        output[i - 1] = static_cast<std::uint8_t>(value);
        value >>= 8;
    }
}
std::uint64_t decode_lnk_integer(std::span<const std::uint8_t> input)
{
    std::uint64_t value = 0;
    for (const auto byte : input)
    {
        value = (value << 8) | byte;
    }
    return value;
}
} // namespace

void LnkFrameHeader::validate() const
{
    if (!epoch || body_length > maximum_payload)
    {
        throw std::invalid_argument("invalid node frame epoch or body length");
    }
    switch (kind)
    {
    case LnkFrType::Credit:
        if (!id || !sequence || body_length)
        {
            throw std::invalid_argument("invalid NodeFlow credit header");
        }
        break;
    case LnkFrType::Data:
    case LnkFrType::Fin:
    case LnkFrType::Reset:
        if (!id || sequence || (kind == LnkFrType::Fin && body_length) ||
            (kind == LnkFrType::Reset && body_length > maximum_reason))
        {
            throw std::invalid_argument("invalid NodeFlow header");
        }
        break;
    case LnkFrType::Ping:
    case LnkFrType::Pong:
        if (id || !sequence || body_length || reverse)
        {
            throw std::invalid_argument("invalid node heartbeat header");
        }
        break;
    case LnkFrType::Attach:
    case LnkFrType::Attached:
        if (id || sequence || !body_length || reverse)
        {
            throw std::invalid_argument("invalid node bootstrap header");
        }
        break;
    default:
        throw std::invalid_argument("unknown node frame kind");
    }
}

LnkFrameHeader::Buffer LnkFrameHeader::encode() const noexcept
{
    Buffer output{};
    output[0] = magic;
    output[1] = version;
    output[2] = static_cast<std::uint8_t>(kind);
    output[3] = reverse ? 1 : 0;
    auto bytes = std::span(output);
    encode_lnk_integer(bytes.subspan<4, 4>(), body_length);
    encode_lnk_integer(bytes.subspan<8, 8>(), epoch);
    encode_lnk_integer(bytes.subspan<16, 8>(), id);
    encode_lnk_integer(bytes.subspan<24, 8>(), sequence);
    return output;
}

LnkFrameHeader LnkFrameHeader::decode(std::span<const std::uint8_t, length> header)
{
    if (header[0] != magic || header[1] != version || header[3] > 1)
    {
        throw std::invalid_argument("invalid node frame magic, version or flags");
    }
    LnkFrameHeader result{static_cast<LnkFrType>(header[2]),
                          header[3] != 0,
                          static_cast<std::uint32_t>(decode_lnk_integer(header.subspan<4, 4>())),
                          decode_lnk_integer(header.subspan<8, 8>()),
                          decode_lnk_integer(header.subspan<16, 8>()),
                          decode_lnk_integer(header.subspan<24, 8>())};
    result.validate();
    return result;
}

CtrlMessage decode_ctrl_datagram(std::span<const std::uint8_t> datagram)
{
    if (datagram.size() < WireMessage::header_length)
    {
        throw std::invalid_argument("datagram frame header truncated");
    }
    const auto length = WireMessage::decode_length(datagram.first<WireMessage::header_length>());
    if (length != datagram.size() - WireMessage::header_length)
    {
        throw std::invalid_argument("datagram frame length mismatch");
    }
    return CtrlMessage::deserialize(datagram.subspan(WireMessage::header_length));
}

NodeAddress NodeAddress::from_params(const njson &params, std::string_view location)
{
    const auto prefix = std::string(location);
    const auto ports = params.find("network_ports");
    if (ports == params.end() || !ports->is_array() || ports->empty() || ports->size() > 4)
    {
        throw std::invalid_argument(prefix + ": network_ports must contain 1 to 4 entries");
    }
    NodeAddress result;
    for (const auto &entry : *ports)
    {
        config::reject_unknown_fields(entry, {"label", "address"}, location);
        result.entries_[result.count_++] = {config::required_string(entry, "label", location),
                                           config::required_string(entry, "address", location)};
    }
    std::sort(result.entries_.begin(), result.entries_.begin() + result.count_,
              [](const Entry &a, const Entry &b) { return a.label < b.label; });
    bool has_default = false;
    std::string_view previous;
    for (const auto &entry : result.entries())
    {
        if (entry.label == previous)
        {
            throw std::invalid_argument(prefix + ": network_ports labels must be unique");
        }
        previous = entry.label;
        has_default = has_default || entry.label == "default";
        asio::error_code error;
        const auto ip = asio::ip::make_address(entry.address, error);
        if (error ? entry.label != "default"
                  : (!ip.is_v4() || ip.is_unspecified() || ip.is_multicast() || ip.to_v4().to_uint() == 0xffffffffU))
        {
            throw std::invalid_argument(prefix + ": network_ports address must be unicast IPv4 (default also permits a hostname)");
        }
    }
    if (!has_default)
    {
        throw std::invalid_argument(prefix + ": network_ports requires a default label");
    }
    return result;
}

njson NodeAddress::to_params() const
{
    assert(count_ != 0);
    auto ports = njson::array();
    for (const auto &entry : entries())
    {
        ports.push_back(njson{{"label", entry.label}, {"address", entry.address}});
    }
    return njson{{"network_ports", std::move(ports)}};
}

const NodeAddress::Entry &NodeAddress::select(std::string_view label) const noexcept
{
    const Entry *fallback = nullptr;
    for (const auto &entry : entries())
    {
        if (entry.label == label)
        {
            return entry;
        }
        if (entry.label == "default")
        {
            fallback = &entry;
        }
    }
    assert(fallback != nullptr);
    return *fallback;
}

const std::string &NodeAddress::address_for(std::string_view label) const noexcept
{
    return select(label).address;
}

std::string_view NodeAddress::common_label(const NodeAddress &peer) const noexcept
{
    for (const auto &entry : entries())
    {
        if (entry.label != "default" && std::ranges::any_of(peer.entries(), [&](const Entry &other) {
                return entry.label == other.label;
            }))
        {
            return entry.label;
        }
    }
    return "default";
}

const std::string &NodeAddress::address_for(const NodeAddress &peer) const
{
    return address_for(common_label(peer));
}
