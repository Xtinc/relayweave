#include "relay_agent.h"
#include "config_check.h"
#include <algorithm>
#include <exception>
#include <future>
#include <stdexcept>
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
        result.implicit_cache = true;
        result.revoked_file += ".revoked.json";
    }

    const auto forwards = root.find("forwards");
    if (forwards != root.end())
    {
        if (!forwards->is_array())
        {
            throw std::runtime_error("root.forwards must be an array");
        }
        ListenerSet tcp;
        ListenerSet udp;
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
            auto &listeners = is_datagram(parsed.protocol) ? udp : tcp;
            listeners.add(parsed.listen_address, parsed.listen_port, location + ".listen_address");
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

RelayAgent::RelayAgent(asio::io_context &control_io, asio::io_context &tcp_io, asio::io_context &udp_io,
                       asio::ssl::context &ssl_context, AgentConfig config)
    : control_executor_(control_io.get_executor()), config_(std::move(config)),
      routing_(control_io, config_),
      connection_(control_executor_, ssl_context, config_),
      revocations_(std::make_shared<Revocations>(config_.revoked_file, config_.implicit_cache)),
      streams_(*this, tcp_io.get_executor(), ssl_context, config_, revocations_),
      datagrams_(*this, udp_io.get_executor(), ssl_context, config_, revocations_),
      control_(control_executor_, config_, connection_, routing_, streams_, datagrams_, revocations_)
{
    if (&control_io == &tcp_io || &control_io == &udp_io || &tcp_io == &udp_io)
    {
        throw std::invalid_argument("Control and transfer channels require distinct io_context instances");
    }
}

std::uint64_t RelayAgent::allocate_relay_request()
{
    auto id = next_relay_request_.load(std::memory_order_relaxed);
    while (id != 0)
    {
        if (next_relay_request_.compare_exchange_weak(id, id + 1, std::memory_order_relaxed))
        {
            return id;
        }
    }
    throw std::overflow_error("Agent relay request IDs exhausted");
}

void RelayAgent::start()
{
    if (state_ != State::Created)
    {
        PROXY_ERROR_PRINT("RelayWeave Agent can only be started once.");
        return;
    }
    state_ = State::Running;
    streams_.start();
    datagrams_.start();
    connection_.start(control_);
    control_.start();
}

namespace
{
void try_cleanup(std::exception_ptr &failure, auto &&action) noexcept
{
    try
    {
        action();
    }
    catch (...)
    {
        if (!failure)
            failure = std::current_exception();
    }
}
} // namespace

void RelayAgent::stop()
{
    if (state_ == State::Created || state_ == State::Stopped)
    {
        state_ = State::Stopped;
        return;
    }
    PROXY_INFO_PRINT("Agent stopping");
    std::exception_ptr failure;
    std::future<void> control_stop;
    std::future<void> tcp_stop;
    std::future<void> udp_stop;
    try_cleanup(failure, [&] {
        control_stop = asio::post(control_executor_, asio::use_future([this] {
            std::exception_ptr error;
            try_cleanup(error, [&] { control_.stop(); });
            try_cleanup(error, [&] { connection_.stop(); });
            try_cleanup(error, [&] { routing_.stop(); });
            if (error)
                std::rethrow_exception(error);
        }));
    });
    try_cleanup(failure, [&] { tcp_stop = asio::post(streams_.executor(), asio::use_future([this] { streams_.stop(); })); });
    try_cleanup(failure, [&] { udp_stop = asio::post(datagrams_.executor(), asio::use_future([this] { datagrams_.stop(); })); });
    for (auto *task : {&tcp_stop, &udp_stop, &control_stop})
    {
        if (task->valid())
        {
            try_cleanup(failure, [task] { task->get(); });
        }
    }
    if (failure)
    {
        state_ = State::StopFailed;
        std::rethrow_exception(failure);
    }
    state_ = State::Stopped;
}

bool RelayAgent::stop_for_exit(std::exception_ptr &failure) noexcept
{
    for (int attempt = 0; attempt < 2; ++attempt)
    {
        try_cleanup(failure, [this] { stop(); });
        if (state_ == State::Stopped)
            return true;
    }
    return false;
}

asio::awaitable<RelaySelection> RelayAgent::select_relay(ServiceKey service, std::string destination,
                                                         std::chrono::steady_clock::time_point deadline,
                                                         std::vector<std::string> path)
{
    return asio::co_spawn(control_executor_,
                          control_.select_relay(std::move(service), std::move(destination), deadline, std::move(path)),
                          asio::use_awaitable);
}

void RelayAgent::recheck_service(std::uint64_t generation, ServiceKey service, std::string destination)
{
    asio::post(control_executor_, [this, generation, service = std::move(service), destination = std::move(destination)] {
        control_.recheck_service(generation, service, destination);
    });
}

void RelayAgent::service_failed(std::uint64_t generation, ServiceKey service, std::string destination, std::string reason)
{
    asio::post(control_executor_, [this, generation, service = std::move(service),
                                   destination = std::move(destination), reason = std::move(reason)] {
        control_.service_failed(generation, service, destination, reason);
    });
}
