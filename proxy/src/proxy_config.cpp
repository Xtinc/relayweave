#include "proxy_config.h"
#include "message.h"
#include <asio/ip/address.hpp>

const char *proxy_protocol_name(ProxyProtocol protocol) noexcept
{
    return protocol == ProxyProtocol::Http ? "http" : "socks5";
}

ProxyConfig load_proxy_config(const std::filesystem::path &path)
{
    using namespace config;
    const auto root = load_json(path);
    reject_unknown_fields(root, {"log", "proxy", "socks5", "http"}, "root");
    const auto &proxy = required_object(root, "proxy", "root");
    reject_unknown_fields(proxy, {"max_connections", "handshake_timeout_ms", "connect_timeout_ms",
                                 "udp_max_targets", "udp_target_timeout_ms"}, "proxy");

    ProxyConfig result;
    result.max_connections = static_cast<std::size_t>(
        optional_unsigned(proxy, "max_connections", result.max_connections, 1, max_connection_count, "proxy"));
    result.handshake_timeout = optional_duration(proxy, "handshake_timeout_ms", result.handshake_timeout, "proxy");
    result.connect_timeout = optional_duration(proxy, "connect_timeout_ms", result.connect_timeout, "proxy");
    result.udp_max_targets = static_cast<std::size_t>(
        optional_unsigned(proxy, "udp_max_targets", result.udp_max_targets, 1, 4096, "proxy"));
    result.udp_target_timeout = optional_duration(proxy, "udp_target_timeout_ms", result.udp_target_timeout, "proxy");
    const auto load_listener = [](ProxyListenerConfig &listener, const njson &value, std::string_view name) {
        listener.address = required_string(value, "address", name);
        listener.port = required_port(value, "port", name);
        asio::error_code error;
        static_cast<void>(asio::ip::make_address(listener.address, error));
        if (error)
        {
            throw std::runtime_error(std::string(name) + ".address must be a numeric IP address");
        }
    };
    if (root.contains("socks5"))
    {
        const auto &socks5 = required_object(root, "socks5", "root");
        reject_unknown_fields(socks5, {"address", "port", "auth_file", "allow_udp", "allowed_targets"}, "socks5");
        load_listener(result.socks5, socks5, "socks5");
        if (socks5.contains("auth_file"))
        {
            result.socks5_auth = Socks5Auth(required_file(socks5, "auth_file", configuration_directory(path), "socks5"));
        }
        if (socks5.contains("allow_udp") && !socks5.at("allow_udp").is_boolean())
        {
            throw std::runtime_error("socks5.allow_udp must be a boolean");
        }
        result.socks5_allow_udp = socks5.value("allow_udp", !socks5.contains("allowed_targets"));
        if (const auto targets = socks5.find("allowed_targets"); targets != socks5.end())
        {
            if (!targets->is_array() || result.socks5_allow_udp)
            {
                throw std::runtime_error("socks5.allowed_targets requires an array and disabled UDP");
            }
            auto &allowed = result.socks5_targets.emplace();
            for (const auto &target : *targets)
            {
                reject_unknown_fields(target, {"address", "port"}, "socks5 target");
                const auto address = asio::ip::make_address(required_string(target, "address", "socks5 target"));
                allowed.emplace(address, required_port(target, "port", "socks5 target"));
            }
        }
    }
    if (root.contains("http"))
    {
        const auto &http = required_object(root, "http", "root");
        reject_unknown_fields(http, {"address", "port", "max_header_bytes"}, "http");
        load_listener(result.http, http, "http");
        result.http.max_header_bytes = static_cast<std::size_t>(
            optional_unsigned(http, "max_header_bytes", result.http.max_header_bytes, 1024, 1024 * 1024, "http"));
    }
    if (!result.socks5.port && !result.http.port)
    {
        throw std::runtime_error("at least one proxy listener is required");
    }
    if (result.socks5.port == result.http.port)
    {
        const auto socks = asio::ip::make_address(result.socks5.address);
        const auto http = asio::ip::make_address(result.http.address);
        if (socks == http || socks.is_unspecified() || http.is_unspecified())
        {
            throw std::runtime_error("socks5 and http listener addresses overlap");
        }
    }
    initialize_logger_config(root);
    return result;
}
