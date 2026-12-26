#include "relay_agent.h"
#include <algorithm>
#include <future>
#include <unordered_set>
#include <utility>

AgentConfig load_agent_config(const std::filesystem::path &path)
{
    using namespace config;
    const auto root = load_json(path);
    reject_unknown_fields(
        root, {"log", "server", "certificate", "services", "forwards", "relay",
               "reconnect", "channel", "routing", "network_label"}, "root");

    const auto &server = required_object(root, "server", "root");
    reject_unknown_fields(server, {"host", "port", "connect_timeout_ms"}, "server");
    const auto &certificate = required_object(root, "certificate", "root");
    reject_unknown_fields(certificate, {"ca_file", "revoked_file", "business_ca_file", "certificate_chain",
                                        "private_key", "server_name"}, "certificate");

    constexpr std::size_t max_path_nodes = 8;
    AgentConfig result;
    result.network_label = optional_string(root, "network_label", "default");
    if (result.network_label.empty())
    {
        throw std::invalid_argument("network_label must not be empty");
    }
    result.host = required_string(server, "host", "server");
    result.port = required_port(server, "port", "server");
    result.connect_timeout = optional_duration(server, "connect_timeout_ms", result.connect_timeout, "server");
    const auto base = configuration_directory(path);
    result.business_ca_file = required_file(certificate, "business_ca_file", base, "certificate");
    result.ca_file = required_file(certificate, "ca_file", base, "certificate");
    result.certificate_chain = required_file(certificate, "certificate_chain", base, "certificate");
    result.private_key = required_file(certificate, "private_key", base, "certificate");
    const auto server_name_iter = certificate.find("server_name");
    if (server_name_iter != certificate.end())
    {
        if (!server_name_iter->is_string())
        {
            throw std::runtime_error("certificate.server_name must be a string");
        }
        result.server_name = server_name_iter->get<std::string>();
    }
    result.channel = parse_channel_config(root);
    if (const auto routing = root.find("routing"); routing != root.end())
    {
        reject_unknown_fields(*routing, {"max_nodes"}, "routing");
        result.routing_max_nodes = static_cast<std::size_t>(
            optional_unsigned(*routing, "max_nodes", result.routing_max_nodes, 1, max_path_nodes, "routing"));
    }

    const auto services = root.find("services");
    if (services != root.end())
    {
        if (!services->is_array())
        {
            throw std::runtime_error("root.services must be an array");
        }
        if (services->size() > max_registration_services)
            throw std::runtime_error("root.services exceeds the registration batch limit of " +
                                     std::to_string(max_registration_services));
        std::unordered_set<std::string> names;
        for (std::size_t index = 0; index < services->size(); ++index)
        {
            const auto &service = services->at(index);
            const auto location = "services[" + std::to_string(index) + "]";
            reject_unknown_fields(service, {"name", "target_host", "target_port", "protocol", "allowed_peer_ids"}, location);
            AgentServiceConfig parsed;
            parsed.name = required_string(service, "name", location);
            if (check_illegal_service_name(parsed.name))
            {
                throw std::runtime_error(location + ".name contains invalid characters or has an invalid length");
            }
            parsed.target_host = required_string(service, "target_host", location);
            parsed.target_port = required_port(service, "target_port", location);
            parsed.protocol = required_protocol(service, location);
            if (const auto ids = service.find("allowed_peer_ids"); ids != service.end())
            {
                if (!is_encrypted(parsed.protocol) || !ids->is_array())
                    throw std::invalid_argument(location + ".allowed_peer_ids requires TLS/DTLS and an array");
                auto &allowed = parsed.allowed_peer_ids.emplace();
                for (const auto &entry : *ids)
                {
                    const auto &id = entry.get_ref<const std::string &>();
                    if (!valid_device_id(id) || !allowed.insert(id).second)
                        throw std::invalid_argument(location + ".allowed_peer_ids contains an invalid or duplicate ID");
                }
            }
            if (!names.insert(parsed.name).second)
            {
                throw std::runtime_error("Duplicate service name: " + parsed.name);
            }
            result.services.push_back(std::move(parsed));
        }
    }

    if (!result.services.empty() || certificate.contains("revoked_file"))
        result.revoked_file = required_file(certificate, "revoked_file", base, "certificate");
    else
    {
        result.revoked_file = std::filesystem::absolute(path);
        result.revoked_file += ".revoked.json";
    }

    const auto forwards = root.find("forwards");
    if (forwards != root.end())
    {
        if (!forwards->is_array())
        {
            throw std::runtime_error("root.forwards must be an array");
        }
        std::unordered_set<std::string> listen_endpoints;
        for (std::size_t index = 0; index < forwards->size(); ++index)
        {
            const auto &forward = forwards->at(index);
            const auto location = "forwards[" + std::to_string(index) + "]";
            reject_unknown_fields(forward, {"service", "listen_address", "listen_port", "protocol", "path", "peer_id"}, location);
            AgentForwardConfig parsed;
            parsed.service = required_string(forward, "service", location);
            if (check_illegal_service_name(parsed.service))
            {
                throw std::runtime_error(location + ".service contains invalid characters or has an invalid length");
            }
            parsed.listen_address = required_string(forward, "listen_address", location);
            parsed.listen_port = required_port(forward, "listen_port", location);
            parsed.protocol = required_protocol(forward, location);
            if (is_encrypted(parsed.protocol))
            {
                parsed.peer_id = required_string(forward, "peer_id", location);
                if (!valid_device_id(parsed.peer_id))
                    throw std::invalid_argument(location + ".peer_id is invalid");
            }
            else if (forward.contains("peer_id"))
                throw std::invalid_argument(location + ".peer_id requires TLS or DTLS");
            if (const auto path = forward.find("path"); path != forward.end())
            {
                if (!path->is_array() || path->size() > max_path_nodes)
                {
                    throw std::runtime_error(location + ".path must be an array of at most 8 Node IDs");
                }
                for (const auto &node : *path)
                {
                    if (!node.is_string())
                    {
                        throw std::runtime_error(location + ".path requires valid nonempty Node IDs");
                    }
                    const auto &id = node.get_ref<const std::string &>();
                    if (id.empty() || id.size() > 256 || id == "all")
                    {
                        throw std::runtime_error(location + ".path requires valid nonempty Node IDs");
                    }
                    if (std::ranges::find(parsed.path, id) != parsed.path.end())
                    {
                        throw std::runtime_error(location + ".path must not repeat a Node");
                    }
                    parsed.path.push_back(id);
                }
            }
            const auto endpoint_key = std::string(is_datagram(parsed.protocol) ? "udp" : "stream") + ":" +
                                      parsed.listen_address + ":" + std::to_string(parsed.listen_port);
            if (!listen_endpoints.insert(endpoint_key).second)
            {
                throw std::runtime_error("Duplicate forward listen endpoint: " + endpoint_key);
            }
            result.forwards.push_back(std::move(parsed));
        }
    }

    const auto relay = root.find("relay");
    if (relay != root.end())
    {
        reject_unknown_fields(*relay, {"open_timeout_ms", "udp_idle_timeout_ms"}, "relay");
        result.relay_open_timeout = optional_duration(*relay, "open_timeout_ms", result.relay_open_timeout, "relay");
        result.udp_idle_timeout = optional_duration(*relay, "udp_idle_timeout_ms", result.udp_idle_timeout, "relay");
    }

    const auto reconnect = root.find("reconnect");
    if (reconnect != root.end())
    {
        reject_unknown_fields(*reconnect, {"initial_delay_ms", "max_delay_ms"}, "reconnect");
        result.reconnect_initial_delay =
            optional_duration(*reconnect, "initial_delay_ms", result.reconnect_initial_delay, "reconnect");
        result.reconnect_max_delay =
            optional_duration(*reconnect, "max_delay_ms", result.reconnect_max_delay, "reconnect");
    }
    if (result.reconnect_initial_delay > result.reconnect_max_delay)
    {
        throw std::runtime_error("reconnect.initial_delay_ms must not exceed reconnect.max_delay_ms");
    }
    initialize_logger_config(root);
    return result;
}

RelayAgent::RelayAgent(asio::io_context &control_io, asio::io_context &transfer_io, asio::ssl::context &ssl_context,
                       AgentConfig config)
    : control_executor_(control_io.get_executor()), config_(std::move(config)),
      routing_(control_io, config_),
      connection_(control_executor_, ssl_context, config_),
      forwarder_(*this, transfer_io.get_executor(), ssl_context, config_),
      control_(control_executor_, config_, connection_, routing_, forwarder_)
{
    if (&control_io == &transfer_io)
    {
        throw std::invalid_argument("Control and transfer channels require distinct io_context instances");
    }
}

void RelayAgent::start()
{
    if (state_ != State::Created)
    {
        PROXY_ERROR_PRINT("RelayWeave Agent can only be started once.");
        return;
    }
    state_ = State::Running;
    forwarder_.start();
    connection_.start(control_);
    control_.start();
}

void RelayAgent::stop()
{
    if (state_ != State::Running)
    {
        state_ = State::Stopped;
        return;
    }
    PROXY_INFO_PRINT("Agent stopping");
    auto control_stop = asio::post(control_executor_, asio::use_future([this] {
        control_.stop();
        connection_.stop();
        routing_.stop();
    }));
    asio::post(forwarder_.executor(), asio::use_future([this] { forwarder_.stop(); })).get();
    control_stop.get();
    state_ = State::Stopped;
}

asio::awaitable<RelaySelection> RelayAgent::select_relay(ServiceKey service, std::string destination,
                                                         std::chrono::steady_clock::time_point deadline,
                                                         std::vector<std::string> path)
{
    return asio::co_spawn(control_executor_,
                          control_.select_relay(std::move(service), std::move(destination), deadline, std::move(path)),
                          asio::use_awaitable);
}
