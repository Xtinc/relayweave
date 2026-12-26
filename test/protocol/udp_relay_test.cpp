#include "udp_channel.h"
#include "xfr_channel.h"

#include <algorithm>
#include <bit>
#include <chrono>
#include <future>
#include <iostream>
#include <stdexcept>

namespace
{
using namespace std::chrono_literals;
using udp = asio::ip::udp;

void require(bool condition, const char *message)
{
    if (!condition)
        throw std::runtime_error(message);
}

struct Sockets
{
    asio::io_context io{1};
    const udp::endpoint loopback{asio::ip::address_v4::loopback(), 0};
    udp::socket target{io, loopback}, transfer{io, loopback};
    udp::socket target_peer{io, loopback}, transfer_peer{io, loopback};
    const DatagramHeader::Buffer header = DatagramHeader::encode(0x0102030405060708ULL);
    UdpChannel channel;
    std::future<void> relay;

    explicit Sockets(UdpLimits limits = {})
    {
        target.connect(target_peer.local_endpoint());
        target_peer.connect(target.local_endpoint());
        transfer.connect(transfer_peer.local_endpoint());
        transfer_peer.connect(transfer.local_endpoint());
        channel.configure(header, DatagramHeader::maximum_user_payload);
        channel.activate(transfer, limits, true);
        relay = asio::co_spawn(io, relay_udp_connected(target, transfer, channel), asio::use_future);
        io.poll(); // Both directions are waiting before injecting a packet/error.
    }

    ~Sockets()
    {
        asio::error_code ignored;
        target.close(ignored);
        transfer.close(ignored);
        target_peer.close(ignored);
        transfer_peer.close(ignored);
        io.restart();
        io.run_for(100ms);
    }

    template <class T> void wait(std::future<T> &result)
    {
        io.restart();
        const auto deadline = std::chrono::steady_clock::now() + 500ms;
        while (result.wait_for(0ms) != std::future_status::ready && std::chrono::steady_clock::now() < deadline)
            io.run_for(1ms);
        require(result.wait_for(0ms) == std::future_status::ready, "UDP operation did not complete");
    }

    BytesBuf receive(udp::socket &peer)
    {
        auto result = asio::co_spawn(io, [&peer]() -> asio::awaitable<BytesBuf> {
            BytesBuf bytes(DatagramHeader::maximum_wire_payload + 1);
            const auto size = co_await peer.async_receive(asio::buffer(bytes), asio::use_awaitable);
            bytes.resize(size);
            co_return bytes;
        }, asio::use_future);
        wait(result);
        return result.get();
    }

    BytesBuf frame(const BytesBuf &payload) const
    {
        BytesBuf result(header.begin(), header.end());
        result.insert(result.end(), payload.begin(), payload.end());
        return result;
    }

    void require_no_packet(udp::socket &peer)
    {
        peer.non_blocking(true);
        std::array<std::uint8_t, 1> buffer{};
        asio::error_code error;
        peer.receive(asio::buffer(buffer), 0, error);
        peer.non_blocking(false);
        require(error == asio::error::would_block || error == asio::error::try_again,
                "Dropped UDP packet was forwarded or duplicated");
    }
};

// Build the expected wire bytes independently of the sender's encoder.
auto fragment_header(std::uint32_t id, std::uint16_t offset, std::uint16_t total)
{
    const std::array<std::uint32_t, 2> words{htonl(id), htonl((std::uint32_t(offset) << 16) | total)};
    return std::bit_cast<std::array<std::uint8_t, 8>>(words);
}

struct ChannelPair
{
    asio::io_context io{1};
    const udp::endpoint loopback{asio::ip::address_v4::loopback(), 0};
    udp::socket sender{io, loopback}, receiver{io, loopback};
    const DatagramHeader::Buffer session = DatagramHeader::encode(42);
    UdpChannel channel;

    ChannelPair()
    {
        sender.connect(receiver.local_endpoint());
        receiver.connect(sender.local_endpoint());
        channel.configure(session, LnkFrameHeader::maximum_payload);
    }

    template <class T> T run(asio::awaitable<T> task)
    {
        auto result = asio::co_spawn(io, std::move(task), asio::use_future);
        io.run();
        io.restart();
        return result.get();
    }
};

void fragment_wire_budget(bool producer, std::size_t budget)
{
    ChannelPair pair;
    pair.channel.activate(pair.sender, {UdpLimits::budget(1300, true), 800}, producer);
    pair.receiver.non_blocking(true);
    std::array<std::uint8_t, 1500> wire;
    // Each send must start with business data and end with a one-byte final fragment.
    const BytesBuf data(4 * budget + 1, 0x7a);
    for (unsigned id : {1u, 2u})
    {
        require(pair.run(pair.channel.send(pair.sender, data)), "Fragmented UDP send failed");
        for (std::size_t offset = 0; offset < data.size(); offset += budget)
        {
            const auto size = pair.receiver.receive(asio::buffer(wire));
            const auto expected = fragment_header(id, offset, data.size());
            require(size == pair.session.size() + expected.size() + std::min(budget, data.size() - offset),
                    "UDP send changed the negotiated fragment budget");
            require(std::equal(pair.session.begin(), pair.session.end(), wire.begin()) &&
                        std::equal(expected.begin(), expected.end(), wire.begin() + pair.session.size()),
                    "Unexpected UDP probe or fragment header");
        }
    }
}

void receive_across_timeout()
{
    using Clock = std::chrono::steady_clock;
    ChannelPair legacy;
    legacy.sender.send(asio::buffer(legacy.session));
    require(!legacy.run(legacy.channel.receive(legacy.receiver, Clock::now())).data(),
            "Expired deadline consumed a queued datagram");
    const auto unframed = legacy.run(legacy.channel.receive(legacy.receiver, Clock::now() + 500ms));
    require(unframed.data() && unframed.size() == 0, "Empty legacy datagram was mistaken for a timeout");

    constexpr auto budget = UdpLimits::smallest;
    ChannelPair pair;
    pair.channel.activate(pair.receiver, {budget, budget}, true);
    auto send = [&](unsigned id, unsigned offset, unsigned total, const BytesBuf &payload) {
        const auto header = fragment_header(id, offset, total);
        pair.sender.send(std::array{asio::buffer(pair.session), asio::buffer(header), asio::buffer(payload)});
    };
    auto timed_receive = [&](auto timeout) {
        return pair.run(pair.channel.receive(pair.receiver, Clock::now() + timeout));
    };

    // The empty datagram proves the first fragment has already been consumed.
    send(1, 0, budget + 1, BytesBuf(budget, 0x12));
    send(2, 0, 0, {});
    const auto empty = timed_receive(500ms);
    require(empty.data() && empty.size() == 0, "Empty UDP datagram was mistaken for a timeout");
    require(!timed_receive(20ms).data(), "Incomplete UDP datagram did not time out");

    send(1, budget, budget + 1, {0x34});
    send(3, 0, 0, {}); // End the receive even if the pending assembly was lost.
    const auto packet = pair.run(pair.channel.receive(pair.receiver));
    const auto *data = static_cast<const std::uint8_t *>(packet.data());
    require(packet.size() == budget + 1 && data[0] == 0x12 && data[budget] == 0x34,
            "UDP assembly did not survive switching from timed to ordinary receive");
}

void fragment_reassembly()
{
    constexpr auto budget = UdpLimits::smallest;
    Sockets sockets({budget, 800});
    const auto send = [&](std::uint32_t id, unsigned offset, unsigned length, unsigned total) {
        const auto header = fragment_header(id, offset, total);
        BytesBuf packet(sockets.header.begin(), sockets.header.end());
        packet.insert(packet.end(), header.begin(), header.end());
        for (unsigned i = 0; i < length; ++i)
            packet.push_back(static_cast<std::uint8_t>(id + offset + i));
        sockets.transfer_peer.send(asio::buffer(packet));
        sockets.io.poll();
    };
    const auto expect = [&](std::uint32_t id, unsigned total) {
        const auto data = sockets.receive(sockets.target_peer);
        require(data.size() == total, "Unexpected reassembled length or delivery order");
        for (unsigned i = 0; i < total; ++i)
            require(data[i] == static_cast<std::uint8_t>(id + i), "Interleaved or stale UDP payload");
    };

    // Tail first, then a complete single packet while this assembly is still live.
    constexpr auto first = UINT32_MAX - 2;
    send(first, 1000, 1, 1001);
    send(first, 1000, 1, 1001);
    send(first, 0, budget, 1001);
    send(first, 500, 499, 1001); // short middle
    send(first, 500, 500, 1002); // conflicting total
    send(first, 0, 1, 1);       // conflicting single packet
    send(UINT32_MAX, 0, budget, budget);
    expect(UINT32_MAX, budget);
    send(UINT32_MAX, 0, budget, budget); // duplicate single
    send(1, 1, 500, 1001);               // misaligned, must not displace first
    send(1, 0, budget + 1, 1001);        // truncated input must not look like a full fragment
    send(1, 1000, 2, 1001);              // oversized tail
    send(1, 1000, 0, 1000);              // empty tail
    send(first, 500, budget, 1001);
    expect(first, 1001);
    send(first, 0, 1, 1); // completed ID
    send(0, 0, 1, 1);
    send(1, 0, 0, 0);
    expect(1, 0);

    // An incomplete datagram survives a newer fragmented ID across wrap.
    send(first + 1, 0, budget, 501);
    send(2, 0, budget, 501);
    send(first + 1, 500, 1, 501);
    expect(first + 1, 501);

    // Two fragmented datagrams can finish in either order. Duplicates and
    // conflicting headers must not overwrite the older assembly.
    send(3, 500, 1, 501);
    send(2, 0, budget, 501);
    send(2, 0, 1, 1);
    send(2, 500, 2, 502);
    send(2, 500, 1, 501);
    send(3, 0, budget, 501);
    expect(2, 501);
    expect(3, 501);

    send(4, 500, 1, 501);
    send(5, 0, budget, 501);
    send(5, 500, 1, 501);
    expect(5, 501);
    send(4, 0, budget, 501);
    expect(4, 501);

    // A third assembly evicts only the oldest, and a late fragment cannot revive it.
    for (unsigned id = 6; id <= 8; ++id)
        send(id, 0, budget, 501);
    for (unsigned id = 6; id <= 8; ++id)
        send(id, 500, 1, 501);
    expect(7, 501);
    expect(8, 501);

    // Repeated losses must not block the next complete maximum-sized datagram.
    for (unsigned id = 9; id < 16; ++id)
        send(id, 0, budget, 501);
    constexpr auto maximum = DatagramHeader::maximum_user_payload;
    for (std::size_t offset = 0; offset < maximum; offset += budget)
        send(16, offset, std::min<std::size_t>(budget, maximum - offset), maximum);
    expect(16, maximum);

    // A long run of single packets can advance the sequence by more than half its range.
    send(0x40000020, 0, 1, 1);
    expect(0x40000020, 1);
    send(0x80000020, 0, budget, 501);
    send(0x80000020, budget, 1, 501);
    expect(0x80000020, 501);
    sockets.require_no_packet(sockets.target_peer);
}

void payload_boundaries()
{
    Sockets sockets;
    for (const auto size : {std::size_t{0}, std::size_t{1}, std::size_t{4097},
                           DatagramHeader::maximum_user_payload})
    {
        BytesBuf payload(size);
        for (std::size_t i = 0; i < size; ++i)
            payload[i] = static_cast<std::uint8_t>(i * 31);
        const auto wire = sockets.frame(payload);
        sockets.target_peer.send(asio::buffer(payload));
        require(sockets.receive(sockets.transfer_peer) == wire, "UDP payload/header changed on send");
        sockets.transfer_peer.send(asio::buffer(wire));
        require(sockets.receive(sockets.target_peer) == payload, "UDP payload/header changed on receive");
    }
    require(sockets.relay.wait_for(0ms) != std::future_status::ready, "Valid packets terminated UDP relay");
}

void invalid_packets_do_not_stop_relay()
{
    Sockets sockets;
    const BytesBuf short_header(DatagramHeader::length - 1, 1);
    auto wrong_session = sockets.frame({11, 22});
    wrong_session[0] ^= 0xff;
    const BytesBuf zero_session(DatagramHeader::length, 0);
    for (const auto &invalid : {short_header, wrong_session, zero_session})
        sockets.transfer_peer.send(asio::buffer(invalid));
    // UDP preserves packet boundaries: the marker must be the first delivered
    // packet after invalid input, so no timeout-based drop assertion is needed.
    const BytesBuf marker{77, 88, 99};
    sockets.transfer_peer.send(asio::buffer(sockets.frame(marker)));
    require(sockets.receive(sockets.target_peer) == marker, "Invalid session/header was forwarded");
    sockets.require_no_packet(sockets.target_peer);

    const BytesBuf oversized(DatagramHeader::maximum_user_payload + 1, 42);
    sockets.target_peer.send(asio::buffer(oversized));
    sockets.target_peer.send(asio::buffer(marker));
    require(sockets.receive(sockets.transfer_peer) == sockets.frame(marker),
            "Oversized payload was forwarded or stopped the next packet");
    sockets.require_no_packet(sockets.transfer_peer);
    require(sockets.relay.wait_for(0ms) != std::future_status::ready, "Invalid packet terminated UDP relay");
}

void io_failure_drains_other_direction()
{
    for (const bool close_target : {false, true})
    {
        Sockets sockets;
        (close_target ? sockets.target : sockets.transfer).close();
        sockets.wait(sockets.relay);
        bool failed = false;
        try
        {
            sockets.relay.get();
        }
        catch (const asio::system_error &error)
        {
            failed = error.code() == asio::error::operation_aborted;
        }
        require(failed, "UDP relay did not preserve the original socket error");
    }
}
} // namespace

int main()
{
    try
    {
        fragment_wire_budget(false, 1224);
        fragment_wire_budget(true, 800);
        receive_across_timeout();
        fragment_reassembly();
        payload_boundaries();
        invalid_packets_do_not_stop_relay();
        io_failure_drains_other_direction();
        std::cout << "[PASS] UDP fragmentation, payload boundaries, invalid packet recovery and bidirectional failure drain\n";
        return 0;
    }
    catch (const std::exception &error)
    {
        std::cerr << "[FAIL] " << error.what() << '\n';
        return 1;
    }
}
