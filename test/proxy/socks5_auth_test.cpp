#include "udp_fixture.h"
#include "message.h"
#include <openssl/crypto.h>
#include <fstream>
#include <iostream>
#include <openssl/sha.h>

namespace
{
using namespace proxy_test;
using Bytes = std::vector<std::uint8_t>;
const auto local = asio::ip::address_v4::loopback();

struct Files
{
    std::filesystem::path dir = std::filesystem::temp_directory_path() /
                                ("rw_socks5_" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()));
    std::filesystem::path users = dir / "users.json";
    std::filesystem::path config = dir / "proxy.json";

    Files() { require(std::filesystem::create_directory(dir), "Cannot create test directory"); }
    ~Files()
    {
        std::error_code ignored;
        std::filesystem::remove_all(dir, ignored);
    }
    void save(const njson &accounts) const { std::ofstream(users) << njson{{"users", accounts}}; }
};

njson account(const std::string &name, std::string_view password)
{
    unsigned char digest[SHA256_DIGEST_LENGTH];
    SHA256(reinterpret_cast<const unsigned char *>(password.data()), password.size(), digest);
    char hex[2 * SHA256_DIGEST_LENGTH + 1];
    require(OPENSSL_buf2hexstr_ex(hex, sizeof(hex), nullptr, digest, sizeof(digest), '\0'), "Digest conversion failed");
    return {{"username", name}, {"password_sha256", hex}};
}

template <class F> std::string rejected(F fn)
{
    try
    {
        fn();
    }
    catch (const std::exception &failure)
    {
        return failure.what();
    }
    throw std::runtime_error("Invalid account configuration accepted");
}

void verify_config(const Files &files)
{
    const auto example = load_proxy_config(std::filesystem::path(__FILE__).parent_path().parent_path().parent_path() /
                                           "proxy" / "proxy.auth.example.json");
    require(!example.socks5_auth.file().empty() && !example.socks5_allow_udp && !example.http.port,
            "Invalid authenticated example");
    const auto active = account("phone", "abc");
    auto disabled = account("tablet", "xyz");
    disabled["enabled"] = false;
    njson config = {{"proxy", njson::object()},
                    {"socks5", {{"address", "127.0.0.1"}, {"port", 1080}, {"auth_file", "users.json"}}}};
    const auto load = [&] {
        std::ofstream(files.config) << config;
        return load_proxy_config(files.config);
    };
    rejected(load);
    files.save({active, disabled});
    const auto auth = load().socks5_auth;
    require(auth.file() == files.users && auth.verify("phone", "abc"), "Relative credential file not loaded");
    require(!auth.verify("tablet", "xyz") && !auth.verify("phone", "abcX") && !auth.verify("other", "abc"),
            "Disabled, incorrect or unknown credentials accepted");

    auto &listener = config["socks5"];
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
    listener.erase("allowed_targets");
    files.save(njson::array());
    require(!load().socks5_auth.verify("phone", "abc"), "Empty table accepted credentials");
    files.save({active, active});
    rejected(load);
    files.save({disabled, disabled});
    rejected(load);
    const std::string visible = "!device%42~";
    files.save(njson::array({account(visible, "abc")}));
    require(load().socks5_auth.verify(visible, "abc"), "Visible ASCII username rejected");
    for (const std::string &name : std::vector<std::string>{"", std::string(256, 'x'), "white space", "tab\t",
                                                            "line\rbreak", "line\nbreak", std::string("a\0b", 3),
                                                            "ctl\x1f", "del\x7f", "non-ascii\xc3\xa9"})
    {
        files.save(njson::array({account(name, "abc")}));
        rejected(load);
    }
    for (const njson &change : std::vector<njson>{{{"enabled", 1}}, {{"password", "plain"}}, {{"password_sha256", "12"}},
                                                  {{"password_sha256", std::string(64, 'z')}}})
    {
        auto invalid = active;
        invalid.update(change);
        files.save(njson::array({invalid}));
        rejected(load);
    }
    std::ofstream(files.users) << R"({"users":[{"password_sha256":"sensitive-token)";
    const auto reason = rejected(load);
    require(reason.find("JSON") != std::string::npos && reason.find("sensitive-token") == std::string::npos,
            "Invalid JSON diagnostics must explain the failure without echoing credential data");
    auto unknown = active;
    unknown["sensitive-token"] = true;
    files.save(njson::array({unknown}));
    require(rejected(load).find("sensitive-token") == std::string::npos, "Unknown field disclosed in diagnostics");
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

void closed(tcp::socket &socket)
{
    asio::error_code error;
    char byte;
    socket.read_some(asio::buffer(&byte, 1), error);
    require(error == asio::error::eof || error == asio::error::connection_reset, "Session still open");
}

Bytes credentials(const std::string &name, std::string_view password)
{
    Bytes data{1, static_cast<std::uint8_t>(name.size())};
    data.insert(data.end(), name.begin(), name.end());
    data.push_back(static_cast<std::uint8_t>(password.size()));
    data.insert(data.end(), password.begin(), password.end());
    return data;
}

tcp::socket negotiate(asio::io_context &io, const RunningProxy &proxy)
{
    tcp::socket socket(io);
    socket.connect({local, proxy.config.socks5.port});
    send(socket, {5, 2, 0, 2});
    expect(socket, {5, 2});
    return socket;
}

tcp::socket login(asio::io_context &io, const RunningProxy &proxy, const std::string &name,
                  std::string_view password)
{
    auto socket = negotiate(io, proxy);
    send(socket, credentials(name, password));
    expect(socket, {1, 0});
    return socket;
}

std::uint16_t command(tcp::socket &socket, std::uint8_t cmd, std::uint16_t port,
                      std::uint8_t expected = 0, std::string_view domain = {})
{
    Bytes frame{5, cmd, 0};
    const auto address = address_bytes({local, port}, domain);
    frame.insert(frame.end(), address.begin(), address.end());
    send(socket, frame);
    std::array<std::uint8_t, 10> reply;
    asio::read(socket, asio::buffer(reply));
    require(reply[0] == 5 && reply[1] == expected && reply[3] == 1, "Unexpected SOCKS5 command status");
    return static_cast<std::uint16_t>(reply[8] << 8 | reply[9]);
}

void verify_protocol(const Files &files)
{
    const std::string longest(255, 'a');
    std::string password(255, 'p');
    password[0] = '\0';
    files.save({account(longest, password), account("a", "b")});
    auto config = test_config();
    config.socks5_auth = Socks5Auth(files.users);
    config.socks5_allow_udp = false;
    asio::io_context io;
    tcp::acceptor origin(io, {local, 0});
    const auto port = origin.local_endpoint().port();
    config.socks5_targets.emplace().insert(origin.local_endpoint());
    RunningProxy proxy(config);
    tcp::socket anonymous(io);
    anonymous.connect({local, config.socks5.port});
    send(anonymous, {5, 1, 0});
    expect(anonymous, {5, 0xff});
    closed(anonymous);
    for (const auto &bad : std::vector<Bytes>{{2, 1}, {1, 0}, {1, 1, 'a', 0},
                                              credentials("a", "bad"), credentials("unknown", "b")})
    {
        auto client = negotiate(io, proxy);
        send(client, bad);
        expect(client, {1, 1});
        closed(client);
    }
    auto truncated = negotiate(io, proxy);
    send(truncated, {1, 1, 'a', 2, 'b'});
    truncated.shutdown(tcp::socket::shutdown_send);
    closed(truncated);
    auto partial = negotiate(io, proxy);
    send(partial, {1, 1, 'a', 1});
    closed(partial);

    auto client = login(io, proxy, longest, password);
    command(client, 1, port, 0, "localhost");
    auto server = origin.accept();
    send(client, {1, 2, 3});
    expect(server, {1, 2, 3});
    for (auto domain : {"", "localhost"})
    {
        auto denied = login(io, proxy, "a", "b");
        command(denied, 1, port == 80 ? 81 : 80, 2, domain);
    }
    auto udp = login(io, proxy, "a", "b");
    command(udp, 3, 0, 2);
}

void verify_reload(const Files &files)
{
    auto phone = account("phone", "one");
    const auto tablet = account("tablet", "two");
    files.save({phone, tablet});
    auto config = test_config();
    config.socks5_auth = Socks5Auth(files.users);
    RunningProxy proxy(config);
    asio::io_context io;
    tcp::acceptor origin(io, {local, 0});
    auto primary = login(io, proxy, "phone", "one");
    command(primary, 1, origin.local_endpoint().port());
    auto upstream = origin.accept();
    auto control = login(io, proxy, "phone", "one");
    const udp::endpoint relay(local, command(control, 3, 0));
    udp::socket sender(io, {local, 0});
    udp::socket receiver(io, {local, 0});
    const Bytes data{7, 8, 9};
    const auto datagram = packet(receiver.local_endpoint(), data);
    sender.send_to(asio::buffer(datagram), relay);
    require(required_receive(io, receiver).data == data, "Authenticated UDP was not forwarded");
    auto other = login(io, proxy, "tablet", "two");
    command(other, 1, origin.local_endpoint().port());
    auto second = origin.accept();
    files.save({tablet, tablet});
    rejected([&] { proxy.reload(); });
    send(primary, {42});
    expect(upstream, {42});

    auto pending = negotiate(io, proxy);
    send(pending, {1, 5, 'p', 'h', 'o', 'n', 'e', 3});
    auto before_command = login(io, proxy, "phone", "one");
    phone["enabled"] = false;
    files.save({phone, tablet});
    proxy.reload();
    closed(primary);
    closed(upstream);
    closed(control);
    closed(before_command);
    sender.send_to(asio::buffer(datagram), relay);
    require(!receive(io, receiver, 100ms), "Revoked association forwarded a datagram");
    send(pending, {'o', 'n', 'e'});
    expect(pending, {1, 1});
    closed(pending);
    send(other, {43});
    expect(second, {43});
    files.save(njson::array({account("tablet", "three")}));
    proxy.reload();
    closed(other);
    auto stale = negotiate(io, proxy);
    send(stale, credentials("tablet", "two"));
    expect(stale, {1, 1});
    auto rotated = login(io, proxy, "tablet", "three");
    files.save(njson::array());
    proxy.reload();
    closed(rotated);
    auto rejected_user = negotiate(io, proxy);
    send(rejected_user, credentials("tablet", "three"));
    expect(rejected_user, {1, 1});
}
} // namespace

int main(int argc, char **)
{
    try
    {
        Files files;
        if (argc > 1)
            verify_config(files);
        else
        {
            verify_protocol(files);
            verify_reload(files);
        }
        std::cout << "[PASS] SOCKS5 authentication\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
