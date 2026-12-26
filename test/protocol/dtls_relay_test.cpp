#include "dtls_channel.h"
#include "platform.h"
#include "tls_credentials.h"
#include "tls_channel.h"
#include <future>
#include <iostream>
#include <thread>

namespace
{
using namespace std::chrono_literals;
using udp = asio::ip::udp;
using Clock = std::chrono::steady_clock;

void require(bool ok, const char *why)
{
    if (!ok)
    {
        throw std::runtime_error(why);
    }
}

/** @brief A loopback datagram relay with deterministic packet loss between two genuine DTLS endpoints. */
struct Fixture
{
    asio::io_context io{1};
    const udp::endpoint loopback{asio::ip::address_v4::loopback(), 0};
    udp::socket client{io, loopback};
    udp::socket server{io, loopback};
    udp::socket left{io, loopback};
    udp::socket right{io, loopback};
    asio::ssl::context client_context = test_tls::business("consumer", RelayProtocol::Dtls);
    asio::ssl::context server_context = test_tls::business("producer", RelayProtocol::Dtls);
    UdpChannel outbound;
    UdpChannel inbound;
    DtlsChannel consumer{client_context, outbound, false, "echo"};
    DtlsChannel producer;

    explicit Fixture(std::string_view service = "echo") : producer(server_context, inbound, true, service)
    {
        client.connect(left.local_endpoint());
        left.connect(client.local_endpoint());
        server.connect(right.local_endpoint());
        right.connect(server.local_endpoint());
        left.non_blocking(true);
        right.non_blocking(true);
        for (auto *carrier : {&outbound, &inbound})
        {
            carrier->configure(DatagramHeader::encode(42), DatagramHeader::maximum_user_payload);
        }
    }

    ~Fixture()
    {
        asio::error_code ignored;
        client.close(ignored);
        server.close(ignored);
        io.restart();
        io.run();
    }

    static BytesBuf take(udp::socket &socket)
    {
        BytesBuf wire(20000);
        asio::error_code ec;
        const auto size = socket.receive(asio::buffer(wire), 0, ec);
        if (ec == asio::error::would_block || ec == asio::error::try_again)
        {
            return {};
        }
        if (ec)
        {
            throw asio::system_error(ec);
        }
        wire.resize(size);
        return wire;
    }

    void step()
    {
        io.restart();
        io.run_for(1ms);
    }

    template <typename T> T finish(std::future<T> &task)
    {
        const auto end = Clock::now() + 1s;
        while (task.wait_for(0ms) != std::future_status::ready)
        {
            require(Clock::now() < end, "DTLS operation did not drain");
            step();
        }
        return task.get();
    }

    /** @brief Stop at the verified request so the test can reorder or block the first confirmation. */
    std::future<void> request(Clock::time_point deadline, bool drop_hello = false)
    {
        auto c = asio::co_spawn(io, consumer.handshake(client, deadline), asio::use_future);
        auto s = asio::co_spawn(io, producer.handshake(server, deadline), asio::use_future);
        while (s.wait_for(0ms) != std::future_status::ready)
        {
            require(Clock::now() < deadline, "DTLS setup stalled");
            step();
            if (const auto wire = take(left); !wire.empty() && !std::exchange(drop_hello, false))
            {
                right.send(asio::buffer(wire));
            }
            if (const auto wire = take(right); !wire.empty())
            {
                left.send(asio::buffer(wire));
            }
        }
        s.get();
        require(!drop_hello, "Handshake bypassed loss injection");
        return c;
    }

    BytesBuf confirm(Clock::time_point deadline)
    {
        auto ack = asio::co_spawn(io, producer.confirm(server, deadline), asio::use_future);
        finish(ack);
        auto wire = take(right);
        require(!wire.empty(), "Missing service confirmation");
        return wire;
    }

    void connect(bool drop_hello = false)
    {
        const auto deadline = Clock::now() + 3s;
        auto c = request(deadline, drop_hello);
        left.send(asio::buffer(confirm(deadline)));
        finish(c);
    }

    void reply(std::size_t size)
    {
        const BytesBuf data(size, 0x3c);
        auto sent = asio::co_spawn(io, producer.send(server, data), asio::use_future);
        require(finish(sent), "Reply send failed");
        const auto wire = take(right);
        require(!wire.empty(), "Missing reply record");
        left.send(asio::buffer(wire));
        step();
    }

    std::vector<BytesBuf> send(const BytesBuf &data)
    {
        auto result = asio::co_spawn(io, consumer.send(client, data), asio::use_future);
        require(finish(result), "DTLS send failed");
        std::vector<BytesBuf> records;
        for (;;)
        {
            auto packet = take(left);
            if (packet.empty())
            {
                return records;
            }
            records.push_back(std::move(packet));
        }
    }

    void expect(std::future<asio::const_buffer> &task, const BytesBuf &data)
    {
        const auto buffer = finish(task);
        const auto bytes = std::span(static_cast<const std::uint8_t *>(buffer.data()), buffer.size());
        require(std::ranges::equal(bytes, data), "Corrupt or unexpected DTLS delivery");
    }

    void expect(const BytesBuf &data)
    {
        auto task = asio::co_spawn(io, producer.receive(server), asio::use_future);
        expect(task, data);
    }

    void check_request_hidden(std::future<asio::const_buffer> &task)
    {
        const BytesBuf marker{42};
        right.send(asio::buffer(send(marker).at(0)));
        expect(task, marker);
    }

    void fragment()
    {
        outbound.activate(client, UdpLimits::unknown_link(), false);
        inbound.activate(server, UdpLimits::unknown_link(), true);
    }
};

void records()
{
    Fixture f;
    f.connect();
    BytesBuf large(DatagramHeader::maximum_user_payload);
    for (std::size_t i = 0; i < large.size(); ++i)
    {
        large[i] = static_cast<std::uint8_t>(i * 41 + i / 16376);
    }
    const auto packets = f.send(large);
    require(packets.size() == 4, "Wrong DTLS record count");
    for (auto it = packets.rbegin(); it != packets.rend(); ++it)
    {
        f.right.send(asio::buffer(*it));
    }
    f.expect(large);

    const auto missing = f.send(large);
    f.right.send(asio::buffer(missing.front()));
    const BytesBuf secret(96, 0x7e);
    const auto sealed = f.send(secret).at(0);
    require(std::ranges::search(sealed, secret).empty(), "Plaintext reached the carrier");
    auto damaged = sealed;
    damaged.back() ^= 1;
    f.right.send(asio::buffer(damaged));
    const BytesBuf marker{3, 2, 1};
    f.right.send(asio::buffer(f.send(marker).at(0)));
    f.expect(marker);
    f.right.send(asio::buffer(sealed));
    f.expect(secret);
    f.right.send(asio::buffer(sealed));
    f.right.send(asio::buffer(f.send({}).at(0)));
    f.expect({});
    f.io.restart();
    asio::steady_timer silence(f.io, 300ms);
    silence.async_wait(asio::detached);
    f.io.run();
    require(f.take(f.left).empty() && f.take(f.right).empty(), "Business data triggered a retry or ACK");
}

void minimum_mtu()
{
    Fixture f;
    for (auto *socket : {&f.left, &f.server})
    {
        socket->set_option(asio::socket_base::receive_buffer_size(512 * 1024));
    }
    f.outbound.configure(DatagramHeader::encode(42), LnkFrameHeader::maximum_payload);
    f.inbound.configure(DatagramHeader::encode(42), LnkFrameHeader::maximum_payload);
    f.fragment();
    f.connect(true);

    const BytesBuf maximum(LnkFrameHeader::maximum_payload, 0x5a);
    const auto fragments = f.send(maximum);
    require(fragments.size() == 132, "Unexpected DTLS fragment count at MTU 576");
    require(fragments.size() <= UdpLimits::routed_burst, "Maximum DTLS burst does not fit the routed queue");
    for (const auto &fragment : fragments)
    {
        require(fragment.size() <= DatagramHeader::length + UdpLimits::header + UdpLimits::smallest,
                "DTLS exceeded the negotiated fragment budget");
        f.right.send(asio::buffer(fragment));
    }
    f.expect(maximum);

    const auto incomplete = f.send(maximum);
    for (std::size_t i = 1; i < incomplete.size(); ++i)
    {
        f.right.send(asio::buffer(incomplete[i]));
    }
    const BytesBuf next{1, 2, 3};
    f.right.send(asio::buffer(f.send(next).at(0)));
    f.expect(next);

    const BytesBuf oversized(maximum.size() + 1);
    auto result = asio::co_spawn(f.io, f.consumer.send(f.client, oversized), asio::use_future);
    require(!f.finish(result) && f.take(f.left).empty(), "Oversized datagram reached the carrier");
}

void confirmation_order()
{
    for (const bool lose : {false, true})
    {
        Fixture f;
        const auto deadline = Clock::now() + 4s;
        auto client = f.request(deadline, lose);
        auto ack = f.confirm(deadline);
        f.reply(0);
        f.reply(128);
        require(client.wait_for(0ms) != std::future_status::ready, "Early data completed or aborted setup");
        require(f.take(f.left).empty(), "Early data triggered an immediate retry");
        std::future<asio::const_buffer> receiving;
        if (lose)
        {
            receiving = asio::co_spawn(f.io, f.producer.receive(f.server), asio::use_future);
            f.io.run_for(350ms);
            auto retry = f.take(f.left);
            require(!retry.empty(), "Lost confirmation was not retried");
            f.right.send(asio::buffer(retry));
            f.step();
            ack = f.take(f.right);
            require(!ack.empty(), "Duplicate request was not acknowledged");
        }
        f.left.send(asio::buffer(ack));
        f.finish(client);
        if (receiving.valid())
        {
            f.check_request_hidden(receiving);
        }
        auto reply = asio::co_spawn(f.io, f.consumer.receive(f.client), asio::use_future);
        f.reply(17);
        f.expect(reply, BytesBuf(17, 0x3c));
    }
}

void expect_error(Fixture &f, auto &task, asio::error_code expected, std::string_view stage = {})
{
    try
    {
        f.finish(task);
        throw std::runtime_error("Unexpected successful operation");
    }
    catch (const asio::system_error &error)
    {
        require(error.code() == expected, "Timeout and cancellation were not distinguished");
        require(std::string_view(error.what()).find(stage) != std::string_view::npos, "Unexpected failure stage");
    }
}

void setup_deadlines()
{
    {
        Fixture f;
        const auto deadline = Clock::now() + 450ms;
        auto client = f.request(deadline);
        f.confirm(deadline);
        const auto stop = Clock::now() + 750ms;
        while (Clock::now() < stop && client.wait_for(0ms) != std::future_status::ready)
        {
            f.reply(64);
            std::this_thread::sleep_for(10ms);
        }
        expect_error(f, client, asio::error::timed_out, "service confirmation");
        require(!f.take(f.left).empty() && f.take(f.left).empty(), "Early traffic changed the retry interval");
    }
    {
        Fixture f;
        // Connecting the target can exhaust the budget before confirm() starts.
        const auto end = Clock::now() + 250ms;
        auto client = f.request(end);
        std::this_thread::sleep_until(end);
        auto ack = asio::co_spawn(f.io, f.producer.confirm(f.server, end), asio::use_future);
        expect_error(f, ack, asio::error::timed_out, "service confirmation");
        require(f.take(f.right).empty(), "Expired setup sent a late confirmation");
        expect_error(f, client, asio::error::timed_out, "service confirmation");
    }
}

#if RELAYWEAVE_PLATFORM_LINUX
/** @brief Use connected local datagram descriptors to force backpressure without changing the host network. */
void local_pair(udp::socket &sender, udp::socket &peer)
{
    asio::local::datagram_protocol::socket a(sender.get_executor());
    asio::local::datagram_protocol::socket b(peer.get_executor());
    asio::local::connect_pair(a, b);
    sender.close();
    peer.close();
    sender.assign(udp::v4(), a.release());
    peer.assign(udp::v4(), b.release());
    sender.set_option(asio::socket_base::send_buffer_size(8192));
    sender.non_blocking(true);
    peer.non_blocking(true);
}

void fill(udp::socket &sender)
{
    const std::array<std::uint8_t, 1> byte{};
    for (;;)
    {
        asio::error_code error;
        sender.send(asio::buffer(byte), 0, error);
        if (error == asio::error::would_block || error == asio::error::try_again)
        {
            return;
        }
        if (error)
        {
            throw asio::system_error(error);
        }
    }
}

void blocked_setup()
{
    for (const bool cancel : {false, true})
    {
        Fixture f;
        local_pair(f.client, f.left);
        fill(f.client);
        const auto now = Clock::now();
        auto hello = asio::co_spawn(f.io, f.consumer.handshake(f.client, now + 3s, now + 150ms), asio::use_future);
        f.step();
        if (!cancel)
        {
            expect_error(f, hello, asio::error::timed_out, "DTLS handshake");
            continue;
        }
        f.client.cancel();
        expect_error(f, hello, asio::error::operation_aborted);
    }
    {
        // Leave one send slot for the first packet of the fragmented server flight.
        Fixture f;
        f.fragment();
        local_pair(f.server, f.right);
        fill(f.server);
        require(f.take(f.right).size() == 1, "Missing send queue filler");
        const auto end = Clock::now() + 250ms;
        auto client = asio::co_spawn(f.io, f.consumer.handshake(f.client, end + 2s), asio::use_future);
        auto server = asio::co_spawn(f.io, f.producer.handshake(f.server, end), asio::use_future);
        f.step();
        for (auto wire = f.take(f.left); !wire.empty(); wire = f.take(f.left))
            f.right.send(asio::buffer(wire));
        expect_error(f, server, asio::error::timed_out, "DTLS handshake");
        auto wire = f.take(f.right);
        while (wire.size() == 1)
            wire = f.take(f.right);
        require(wire.size() > DatagramHeader::length + UdpLimits::header, "Missing first server packet");
        f.client.cancel();
        expect_error(f, client, asio::error::operation_aborted);
        require(f.take(f.right).empty(), "Cancelled handshake resumed sending fragments");
    }
    {
        Fixture f;
        local_pair(f.client, f.left);
        auto client = f.request(Clock::now() + 450ms);
        fill(f.client);
        expect_error(f, client, asio::error::timed_out, "service confirmation");
    }
    {
        Fixture f;
        local_pair(f.server, f.right);
        const auto deadline = Clock::now() + 250ms;
        auto client = f.request(deadline);
        fill(f.server);
        auto ack = asio::co_spawn(f.io, f.producer.confirm(f.server, deadline), asio::use_future);
        expect_error(f, ack, asio::error::timed_out, "service confirmation");
        expect_error(f, client, asio::error::timed_out, "service confirmation");
    }
}

/** @brief Delay a genuine duplicate request until a business datagram is blocked in async_send. */
void overlapping_confirmation()
{
    Fixture f;
    f.fragment();
    local_pair(f.server, f.right);
    const auto deadline = Clock::now() + 600ms;
    auto client = f.request(deadline);
    const auto ack = f.confirm(deadline);
    f.io.run_for(350ms);
    const auto retry = f.take(f.left);
    require(!retry.empty(), "Missing duplicate service request");
    f.left.send(asio::buffer(ack));
    f.finish(client);
    std::this_thread::sleep_until(deadline);

    fill(f.server);
    const BytesBuf data(1800, 0x6d);
    auto send = asio::co_spawn(f.io, f.producer.send(f.server, data), asio::use_future);
    auto read = asio::co_spawn(f.io, f.producer.receive(f.server), asio::use_future);
    f.step();
    f.right.send(asio::buffer(retry));
    f.step();
    require(send.wait_for(0ms) != std::future_status::ready && read.wait_for(0ms) != std::future_status::ready,
            "Expected an outstanding application send and acknowledgement");
    for (auto filler = f.take(f.right); !filler.empty(); filler = f.take(f.right))
    {
        require(filler.size() == 1, "Unexpected datagram before unblocking sends");
    }
    require(f.finish(send), "Blocked application send failed");
    f.step();
    auto received = asio::co_spawn(f.io, f.consumer.receive(f.client), asio::use_future);
    for (int i = 0; i < 5; ++i)
    {
        const auto wire = f.take(f.right);
        require(!wire.empty(), "Missing one of four data fragments or the late confirmation");
        f.left.send(asio::buffer(wire));
    }
    f.expect(received, data);
    f.check_request_hidden(read);
}
#endif

void establishment()
{
    Fixture mismatch("different");
    try
    {
        mismatch.connect();
        throw std::runtime_error("Unexpected service acceptance");
    }
    catch (const std::runtime_error &error)
    {
        require(std::string_view(error.what()) == "DTLS service mismatch", "Wrong service was not rejected");
    }
    for (const bool cancel : {false, true})
    {
        Fixture f;
        auto task = asio::co_spawn(f.io, f.consumer.handshake(f.client, Clock::now() + (cancel ? 3s : 50ms)),
                                   asio::use_future);
        f.step();
        if (cancel)
        {
            f.client.close();
        }
        expect_error(f, task, cancel ? asio::error::operation_aborted : asio::error::timed_out);
    }
}
}

int main()
{
    try
    {
        records();
        minimum_mtu();
        establishment();
        confirmation_order();
        setup_deadlines();
#if RELAYWEAVE_PLATFORM_LINUX
        blocked_setup();
        overlapping_confirmation();
#endif
        std::cout << "[PASS] DTLS datagram integrity, ordering, loss, setup retry and cancellation\n";
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
