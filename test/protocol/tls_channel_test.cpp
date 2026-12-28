#include "test_data.h"
#include "tls_test_config.h"

#include <array>
#include <chrono>
#include <exception>
#include <filesystem>
#include <future>
#include <iostream>
#include <memory>
#include <openssl/ssl.h>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <utility>

namespace
{
using namespace std::chrono_literals;
using tcp = asio::ip::tcp;

template <typename... Config>
constexpr bool can_construct_channel =
    std::is_constructible_v<TLSChannel, tcp::socket &&, asio::ssl::context &, TLSChannelRole, Config...>;

static_assert(can_construct_channel<TLSChannelConfig &>);
static_assert(can_construct_channel<const TLSChannelConfig &>);
static_assert(!can_construct_channel<>);
static_assert(!can_construct_channel<TLSChannelConfig &&>);
static_assert(!can_construct_channel<const TLSChannelConfig &&>);

struct DataFiles
{
    std::filesystem::path server_ca;
    std::filesystem::path server_certificate;
    std::filesystem::path server_private_key;
    std::filesystem::path client_ca;
    std::filesystem::path client_certificate;
    std::filesystem::path client_private_key;
};

struct SocketPair
{
    tcp::socket client;
    tcp::socket server;
};

class IoRunner
{
  public:
    explicit IoRunner(asio::io_context &io)
        : io_(io), guard_(asio::make_work_guard(io)), thread_([&io]() { io.run(); })
    {
    }

    ~IoRunner()
    {
        guard_.reset();
        if (std::uncaught_exceptions())
            io_.stop();
    }

  private:
    asio::io_context &io_;
    asio::executor_work_guard<asio::io_context::executor_type> guard_;
    std::jthread thread_;
};

void require(bool condition, const std::string &message)
{
    if (!condition)
    {
        throw std::runtime_error(message);
    }
}

void require_file(const std::filesystem::path &path)
{
    require(std::filesystem::is_regular_file(path), "Missing test data file: " + path.string());
}

DataFiles load_data_files()
{
    const auto directory = test_data::directory();
    DataFiles files{directory / "tls_channel_test_ca.pem",
                    directory / "tls_channel_test_server.pem",
                    directory / "tls_channel_test_server.key",
                    directory / "tls_channel_test_client_ca.pem",
                    directory / "tls_channel_test_client.pem",
                    directory / "tls_channel_test_client.key"};
    require_file(files.server_ca);
    require_file(files.server_certificate);
    require_file(files.server_private_key);
    require_file(files.client_ca);
    require_file(files.client_certificate);
    require_file(files.client_private_key);
    return files;
}

void configure_common(asio::ssl::context &context)
{
    context.set_options(asio::ssl::context::default_workarounds | asio::ssl::context::no_sslv2 |
                        asio::ssl::context::no_sslv3 | asio::ssl::context::no_tlsv1 |
                        asio::ssl::context::no_tlsv1_1);
}

void configure_server(asio::ssl::context &context, const DataFiles &files)
{
    configure_common(context);
    context.use_certificate_chain_file(files.server_certificate.string());
    context.use_private_key_file(files.server_private_key.string(), asio::ssl::context::pem);
    context.load_verify_file(files.client_ca.string());
    require(SSL_CTX_check_private_key(context.native_handle()) == 1, "Server test certificate and key do not match");
}

void configure_client(asio::ssl::context &context, const DataFiles &files, bool with_certificate)
{
    configure_common(context);
    context.load_verify_file(files.server_ca.string());
    if (with_certificate)
    {
        context.use_certificate_chain_file(files.client_certificate.string());
        context.use_private_key_file(files.client_private_key.string(), asio::ssl::context::pem);
        require(SSL_CTX_check_private_key(context.native_handle()) == 1,
                "Client test certificate and key do not match");
    }
}

SocketPair make_socket_pair(asio::io_context &io)
{
    tcp::acceptor acceptor(io, tcp::endpoint(asio::ip::address_v4::loopback(), 0));
    tcp::socket client(io);
    client.connect(tcp::endpoint(asio::ip::address_v4::loopback(), acceptor.local_endpoint().port()));
    tcp::socket server = acceptor.accept();
    return {std::move(client), std::move(server)};
}

bool failed(std::future<void> &result)
{
    try
    {
        result.get();
        return false;
    }
    catch (...)
    {
        return true;
    }
}

bool failed_with_logic_error(std::future<void> &result)
{
    try
    {
        result.get();
        return false;
    }
    catch (const std::logic_error &)
    {
        return true;
    }
    catch (...)
    {
        return false;
    }
}

void test_success_and_start_contract(const DataFiles &files)
{
    asio::ssl::context server_context(asio::ssl::context::tls_server);
    asio::ssl::context client_context(asio::ssl::context::tls_client);
    configure_server(server_context, files);
    configure_client(client_context, files, true);

    asio::io_context io;
    IoRunner runner(io);
    {
        auto idle = make_socket_pair(io);
        auto config = test_tls::fast;
        config.handshake_timeout = 50ms;
        auto attempt = std::make_shared<TLSChannel>(std::move(idle.client), client_context, TLSChannelRole::C, config);
        auto result = asio::co_spawn(io, attempt->start("localhost"), asio::use_future);
        require(failed(result), "TLS handshake did not time out with an idle peer");
    }

    auto sockets = make_socket_pair(io);
    auto client =
        std::make_shared<TLSChannel>(std::move(sockets.client), client_context, TLSChannelRole::C, test_tls::fast);
    auto server =
        std::make_shared<TLSChannel>(std::move(sockets.server), server_context, TLSChannelRole::S, test_tls::fast);

    auto client_start = asio::co_spawn(io, client->start("localhost"), asio::use_future);
    auto server_start = asio::co_spawn(io, server->start({}), asio::use_future);
    client_start.get();
    server_start.get();

    const CtrlMessage large{"test.large", njson{{"value", std::string(200000, 'x')}}};
    auto received = asio::co_spawn(io, server->async_receive(2s), asio::use_future);
    client->send(large);
    const auto complete = received.get();
    require(complete.command == large.command && complete.params == large.params,
            "TLS channel did not transparently assemble a large message");
    auto echoed = asio::co_spawn(io, client->async_receive(2s), asio::use_future);
    server->send(complete);
    require(echoed.get().params == large.params, "TLS channel large reply changed data");

    auto repeated_start = asio::co_spawn(io, client->start("localhost"), asio::use_future);
    require(failed_with_logic_error(repeated_start), "A second start() call did not throw std::logic_error");

    client->disconnect();
    client->disconnect();
    server->disconnect();
}

void expect_handshake_failure(std::future<void> &result, bool violation)
{
    try
    {
        result.get();
    }
    catch (const asio::system_error &error)
    {
        require(TLSChannel::peer_violation(error.code()) == violation, "Wrong handshake failure classification");
        return;
    }
    throw std::runtime_error("Unexpected server handshake success");
}

void test_handshake_failures(const DataFiles &files)
{
    asio::ssl::context context(asio::ssl::context::tls_server);
    configure_server(context, files);
    asio::io_context io;
    IoRunner runner(io);
    auto config = test_tls::fast;
    config.handshake_timeout = 200ms;
    for (const std::string_view scenario : {"eof", "reset", "timeout", "http"})
    {
        auto sockets = make_socket_pair(io);
        auto server = std::make_shared<TLSChannel>(std::move(sockets.server), context, TLSChannelRole::S, config);
        auto result = asio::co_spawn(io, server->start({}), asio::use_future);
        if (scenario == "http")
            asio::write(sockets.client, asio::buffer("GET / HTTP/1.0\r\n\r\n"));
        else if (scenario != "timeout")
        {
            if (scenario == "reset")
                sockets.client.set_option(asio::socket_base::linger(true, 0));
            sockets.client.close();
        }
        expect_handshake_failure(result, scenario == "http");
    }
}

void test_client_certificate_failure(DataFiles files, bool present)
{
    asio::ssl::context server_context(asio::ssl::context::tls_server);
    asio::ssl::context client_context(asio::ssl::context::tls_client);
    if (present)
        files.client_ca = files.server_ca; // Reject the client certificate signed by a different CA.
    configure_server(server_context, files);
    configure_client(client_context, files, present);

    asio::io_context io;
    auto sockets = make_socket_pair(io);
    auto client =
        std::make_shared<TLSChannel>(std::move(sockets.client), client_context, TLSChannelRole::C, test_tls::fast);
    auto server =
        std::make_shared<TLSChannel>(std::move(sockets.server), server_context, TLSChannelRole::S, test_tls::fast);
    auto client_start = asio::co_spawn(io, client->start("localhost"), asio::use_future);
    auto server_start = asio::co_spawn(io, server->start({}), asio::use_future);
    IoRunner runner(io);

    failed(client_start);
    expect_handshake_failure(server_start, true);
    client->disconnect();
    server->disconnect();
}

void test_host_name_mismatch(const DataFiles &files)
{
    asio::ssl::context server_context(asio::ssl::context::tls_server);
    asio::ssl::context client_context(asio::ssl::context::tls_client);
    configure_server(server_context, files);
    configure_client(client_context, files, true);

    asio::io_context io;
    auto sockets = make_socket_pair(io);
    auto client =
        std::make_shared<TLSChannel>(std::move(sockets.client), client_context, TLSChannelRole::C, test_tls::fast);
    auto server =
        std::make_shared<TLSChannel>(std::move(sockets.server), server_context, TLSChannelRole::S, test_tls::fast);
    auto client_start = asio::co_spawn(io, client->start("wrong-host.invalid"), asio::use_future);
    auto server_start = asio::co_spawn(io, server->start({}), asio::use_future);
    IoRunner runner(io);

    require(failed(client_start), "The client accepted a server certificate with the wrong host name");
    failed(server_start);
    client->disconnect();
    server->disconnect();
}

void test_disconnect_during_handshake(const DataFiles &files)
{
    asio::ssl::context client_context(asio::ssl::context::tls_client);
    configure_client(client_context, files, true);

    asio::io_context io;
    auto sockets = make_socket_pair(io);
    auto client =
        std::make_shared<TLSChannel>(std::move(sockets.client), client_context, TLSChannelRole::C, test_tls::fast);
    auto start_result = asio::co_spawn(io, client->start("localhost"), asio::use_future);
    client->disconnect();
    io.run();

    require(failed(start_result), "Disconnecting during the TLS handshake did not cancel start()");
}

void test_shutdown_timeout(const DataFiles &files)
{
    asio::ssl::context server_context(asio::ssl::context::tls_server);
    asio::ssl::context client_context(asio::ssl::context::tls_client);
    configure_server(server_context, files);
    configure_client(client_context, files, true);
    asio::io_context io;
    auto sockets = make_socket_pair(io);
    TLSStream peer(std::move(sockets.server), server_context);
    configure_tls_server(peer);
    auto config = test_tls::fast;
    config.disconnect_timeout = 100ms;
    std::weak_ptr<TLSChannel> retired;
    std::chrono::steady_clock::time_point closing;
    {
        IoRunner runner(io);
        auto client = std::make_shared<TLSChannel>(std::move(sockets.client), client_context, TLSChannelRole::C, config);
        retired = client;
        auto started = asio::co_spawn(io, client->start("localhost"), asio::use_future);
        peer.handshake(asio::ssl::stream_base::server);
        started.get();

        closing = std::chrono::steady_clock::now();
        client->disconnect();
        client.reset();
        // Read close_notify without replying. Only the channel's own timeout can finish shutdown.
        std::array<char, 1> data{};
        asio::error_code error;
        peer.read_some(asio::buffer(data), error);
        require(error == asio::error::eof, "Peer did not receive TLS close_notify");
    }
    const auto elapsed = std::chrono::steady_clock::now() - closing;
    require(elapsed >= config.disconnect_timeout && elapsed < 2s, "TLS shutdown ignored its configured timeout");
    require(retired.expired(), "Channel survived executor drainage");
}

void test_send_encoding_failure_closes_channel(const DataFiles &files)
{
    asio::ssl::context server_context(asio::ssl::context::tls_server);
    asio::ssl::context client_context(asio::ssl::context::tls_client);
    configure_server(server_context, files);
    configure_client(client_context, files, true);

    asio::io_context io;
    auto sockets = make_socket_pair(io);
    auto client =
        std::make_shared<TLSChannel>(std::move(sockets.client), client_context, TLSChannelRole::C, test_tls::fast);
    auto server =
        std::make_shared<TLSChannel>(std::move(sockets.server), server_context, TLSChannelRole::S, test_tls::fast);
    auto client_start = asio::co_spawn(io, client->start("localhost"), asio::use_future);
    auto server_start = asio::co_spawn(io, server->start({}), asio::use_future);
    IoRunner runner(io);
    client_start.get();
    server_start.get();

    auto client_closed = asio::co_spawn(io, test_tls::expect_closed(*client, 3s), asio::use_future);
    auto server_closed = asio::co_spawn(io, test_tls::expect_closed(*server, 3s), asio::use_future);
    client->send(CtrlMessage{"invalid-command"});
    client_closed.get();
    server_closed.get();
}
} // namespace

int main()
{
    try
    {
        const auto files = load_data_files();
        test_success_and_start_contract(files);
        std::cout << "[PASS] successful mTLS and start contract\n";
        test_handshake_failures(files);
        test_client_certificate_failure(files, false);
        test_client_certificate_failure(files, true);
        std::cout << "[PASS] server handshake failure classification and certificate rejection\n";
        test_host_name_mismatch(files);
        std::cout << "[PASS] server host-name mismatch rejected\n";
        test_disconnect_during_handshake(files);
        std::cout << "[PASS] disconnect during handshake\n";
        test_shutdown_timeout(files);
        std::cout << "[PASS] shutdown timeout and final channel release\n";
        test_send_encoding_failure_closes_channel(files);
        std::cout << "[PASS] send encoding failure closes channel\n";
        return 0;
    }
    catch (const std::exception &exception)
    {
        std::cerr << "[FAIL] " << exception.what() << '\n';
        return 1;
    }
}
