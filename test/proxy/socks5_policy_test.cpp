#include "udp_fixture.h"
#include "message.h"
#include <fstream>
#include <iostream>

namespace
{
using namespace proxy_test;
using Bytes = std::vector<std::uint8_t>;
const auto local = asio::ip::address_v4::loopback();

struct Files
{
    std::filesystem::path dir = std::filesystem::temp_directory_path() /
                                ("rw_socks5_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    std::filesystem::path config = dir / "proxy.json";

    Files() { require(std::filesystem::create_directory(dir), "Cannot create test directory"); }
    ~Files()
    {
        std::error_code ignored;
        std::filesystem::remove_all(dir, ignored);
    }
};

template <class F> void rejected(F fn)
{
    try
    {
        fn();
    }
    catch (const std::exception &)
    {
        return;
    }
    throw std::runtime_error("Invalid proxy configuration accepted");
}

void verify_config(const Files &files)
{
    const auto example = load_proxy_config(std::filesystem::path(__FILE__).parent_path().parent_path().parent_path() /
                                           "examples" / "proxy.restricted.example.json");
    require(example.socks5_targets && !example.socks5_allow_udp && !example.http.port,
            "Invalid restricted example");
    njson config = {{"proxy", njson::object()},
                    {"socks5", {{"address", "127.0.0.1"}, {"port", 1080}, {"auth_file", "users.json"}}}};
    const auto load = [&] {
        std::ofstream(files.config) << config;
        return load_proxy_config(files.config);
    };
    rejected(load);
    auto &listener = config["socks5"];
    listener.erase("auth_file");
    listener["allowed_targets"] = {{{"address", "127.0.0.1"}, {"port", 80}}};
    const auto restricted = load();
    require(!restricted.socks5_allow_udp && restricted.socks5_targets->contains({local, 80}), "Invalid ACL");
    listener["allow_udp"] = true;
    rejected(load);
    listener["allow_udp"] = "false";
    rejected(load);
    listener.erase("allow_udp");
    listener["allowed_targets"][0]["address"] = "example.invalid";
    rejected(load);
    listener["allowed_targets"] = njson::array();
    require(load().socks5_targets->empty(), "An empty allowlist should deny all targets");
}

void send(tcp::socket &socket, const Bytes &data)
{
    asio::write(socket, asio::buffer(data));
}

void expect(tcp::socket &socket, const Bytes &expected)
{
    Bytes reply(expected.size());
    asio::read(socket, asio::buffer(reply));
    require(reply == expected, "Unexpected SOCKS5 reply");
}

tcp::socket negotiate(asio::io_context &io, const RunningProxy &proxy)
{
    tcp::socket socket(io);
    socket.connect({local, proxy.config.socks5.port});
    send(socket, {5, 2, 0, 2});
    expect(socket, {5, 0});
    return socket;
}

void command(tcp::socket &socket, std::uint8_t cmd, std::uint16_t port,
             std::uint8_t expected = 0, std::string_view domain = {})
{
    Bytes frame{5, cmd, 0};
    const auto address = address_bytes({local, port}, domain);
    frame.insert(frame.end(), address.begin(), address.end());
    send(socket, frame);
    std::array<std::uint8_t, 10> reply;
    asio::read(socket, asio::buffer(reply));
    require(reply[0] == 5 && reply[1] == expected && reply[3] == 1, "Unexpected SOCKS5 command status");
}

void verify_protocol()
{
    auto config = test_config();
    config.socks5_allow_udp = false;
    asio::io_context io;
    tcp::acceptor origin(io, {local, 0});
    const auto port = origin.local_endpoint().port();
    config.socks5_targets.emplace().insert(origin.local_endpoint());
    RunningProxy proxy(config);
    auto client = negotiate(io, proxy);
    command(client, 1, port, 0, "localhost");
    auto server = origin.accept();
    send(client, {1, 2, 3});
    expect(server, {1, 2, 3});
    for (auto domain : {"", "localhost"})
    {
        auto denied = negotiate(io, proxy);
        command(denied, 1, port == 80 ? 81 : 80, 2, domain);
    }
    auto udp = negotiate(io, proxy);
    command(udp, 3, 0, 2);
}

}

int main()
{
    try
    {
        verify_config(Files{});
        verify_protocol();
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
