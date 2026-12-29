#include "dtls_channel.h"
#include "tls_channel.h"
#include <asio/experimental/parallel_group.hpp>
#include <openssl/err.h>

namespace
{
using namespace std::chrono_literals;
constexpr std::array<std::uint8_t, 4> confirmation{};

[[noreturn]] void dtls_error(const char *operation)
{
    const auto code = ERR_get_error();
    std::array<char, 256> detail{};
    ERR_error_string_n(code, detail.data(), detail.size());
    throw std::runtime_error(std::string(operation) + ": " + (code ? detail.data() : "DTLS peer closed or I/O failed"));
}

/** @brief Run a setup stage on transfer_io and drain all its I/O before reusing the socket. */
asio::awaitable<void> run_setup(asio::steady_timer &timer, auto operation, const char *stage)
{
    using Clock = std::chrono::steady_clock;
    const auto check_deadline = [&] {
        if (Clock::now() >= timer.expiry())
        {
            throw asio::system_error(asio::error::timed_out, stage);
        }
    };
    check_deadline();
    const auto result = co_await asio::experimental::make_parallel_group(
        asio::co_spawn(timer.get_executor(), std::move(operation), asio::deferred),
        timer.async_wait(asio::deferred))
        .async_wait(asio::experimental::wait_for_one(), asio::use_awaitable);
    if (std::get<0>(result).front() == 1)
    {
        const auto timer_error = std::get<asio::error_code>(result);
        throw asio::system_error(timer_error ? timer_error : asio::error::timed_out, stage);
    }
    if (const auto error = std::get<std::exception_ptr>(result))
    {
        std::rethrow_exception(error);
    }
    check_deadline();
}
}

DtlsChannel::DtlsChannel(asio::ssl::context &context, UdpChannel &channel, bool producer, std::string_view service)
    : channel_(channel), ssl_(SSL_new(context.native_handle()), SSL_free), producer_(producer),
      request_(confirmation.size(), 0)
{
    if (config::check_illegal_service_name(service))
    {
        throw std::invalid_argument("Invalid DTLS service name");
    }
    request_.insert(request_.end(), service.begin(), service.end());
    BIO *internal = nullptr;
    BIO *network = nullptr;
    if (!ssl_ || !BIO_new_bio_dgram_pair(&internal, 2 * wire_size, &network, 2 * wire_size))
    {
        dtls_error("Create DTLS session");
    }
    network_.reset(network);
    SSL_set_bio(ssl_.get(), internal, internal);
    if (!SSL_set_mtu(ssl_.get(), wire_size))
    {
        dtls_error("Configure DTLS record MTU");
    }
    if (producer)
    {
        SSL_set_accept_state(ssl_.get());
    }
    else
    {
        SSL_set_connect_state(ssl_.get());
    }
}

asio::awaitable<bool> DtlsChannel::flush(Socket &socket, Packet &packet)
{
    auto read_output = [this](std::span<std::uint8_t> buffer) {
        const int size = BIO_read(network_.get(), buffer.data(), static_cast<int>(buffer.size()));
        if (size <= 0)
        {
            dtls_error("Read DTLS output");
        }
        return size;
    };
    const auto size = read_output(packet);
    const auto first = Bytes(packet).first(size);
    std::vector<BytesBuf> extra;
    while (const auto pending = BIO_ctrl_pending(network_.get()))
    {
        read_output(extra.emplace_back(pending));
    }
    if (extra.empty())
    {
        return channel_.send(socket, first);
    }
    return send_flight(socket, first, std::move(extra));
}

asio::awaitable<bool> DtlsChannel::send_flight(Socket &socket, Bytes first, std::vector<BytesBuf> extra)
{
    bool sent = co_await channel_.send(socket, first);
    for (const auto &datagram : extra)
    {
        sent &= co_await channel_.send(socket, datagram);
    }
    co_return sent;
}

DtlsChannel::Clock::time_point DtlsChannel::input_deadline(Clock::time_point until) const
{
    timeval timeout{};
    int infinite = 0;
    if (!SSL_get_event_timeout(ssl_.get(), &timeout, &infinite))
    {
        dtls_error("Read DTLS timeout");
    }
    auto wake = until;
    if (!infinite)
    {
        const auto delay = std::chrono::seconds(timeout.tv_sec) + std::chrono::microseconds(timeout.tv_usec);
        wake = std::min(until, Clock::now() + delay);
    }
    return wake;
}

bool DtlsChannel::process_input(asio::const_buffer packet, Clock::time_point until)
{
    if (packet.data())
    {
        if (packet.size() == 0 || packet.size() > wire_size)
        {
            return false;
        }
        const auto size = static_cast<int>(packet.size());
        if (BIO_write(network_.get(), packet.data(), size) != size)
        {
            dtls_error("Write DTLS input");
        }
        return false;
    }

    if (Clock::now() >= until)
    {
        return false;
    }
    ERR_clear_error();
    if (!SSL_handle_events(ssl_.get()))
    {
        dtls_error("Handle DTLS timeout");
    }
    return BIO_ctrl_pending(network_.get()) != 0;
}

asio::awaitable<bool> DtlsChannel::write_record(Socket &socket, Bytes record, Packet &packet)
{
    ERR_clear_error();
    std::size_t written = 0;
    if (SSL_write_ex(ssl_.get(), record.data(), record.size(), &written) != 1 || written != record.size())
    {
        dtls_error("Encrypt DTLS record");
    }
    return flush(socket, packet);
}

asio::awaitable<asio::const_buffer> DtlsChannel::read(Socket &socket, ReadMode mode, Clock::time_point until)
{
    const bool handshaking = mode == ReadMode::Handshake;
    while (until == Clock::time_point::max() || Clock::now() < until)
    {
        ERR_clear_error();
        std::size_t size = 0;
        const auto result = handshaking ? SSL_do_handshake(ssl_.get())
                                        : SSL_read_ex(ssl_.get(), plaintext_.data(), plaintext_.size(), &size);
        const bool ready = result == 1;
        if (!ready && SSL_get_error(ssl_.get(), result) != SSL_ERROR_WANT_READ)
        {
            dtls_error(handshaking ? "DTLS handshake" : "Decrypt DTLS record");
        }
        if (BIO_ctrl_pending(network_.get()))
        {
            co_await flush(socket, control_);
        }
        if (!ready)
        {
            const auto packet = co_await channel_.receive(socket, input_deadline(until));
            if (process_input(packet, until))
            {
                co_await flush(socket, control_);
            }
            continue;
        }
        if (mode != ReadMode::Datagram)
        {
            co_return asio::buffer(plaintext_.data(), size);
        }
        const auto record = Bytes(plaintext_).first(size);
        if (producer_ && std::ranges::equal(record, request_))
        {
            co_await write_record(socket, confirmation, control_);
            continue;
        }
        if (const auto datagram = assembly_.accept(record, UdpLimits::dtls_segment, channel_.limit()))
        {
            co_return *datagram;
        }
    }
    co_return asio::const_buffer{};
}

asio::awaitable<void> DtlsChannel::handshake(Socket &socket, Clock::time_point deadline, Clock::time_point handshake_until,
                                            std::function<void(PeerIdentity)> authorize)
{
    asio::steady_timer timer(socket.get_executor(), std::min(handshake_until, deadline));
    co_await run_setup(timer, read(socket, ReadMode::Handshake), "DTLS handshake");
    auto peer = peer_identity(ssl_.get());
    if (authorize)
    {
        authorize(std::move(peer));
    }
    PROXY_DEBUG_PRINT("DTLS handshake complete role=%s version=%s cipher=%s", producer_ ? "server" : "client",
                      SSL_get_version(ssl_.get()), SSL_get_cipher(ssl_.get()));

    timer.expires_at(deadline);
    co_await run_setup(timer, exchange_service(socket), "DTLS service confirmation");
}

asio::awaitable<void> DtlsChannel::exchange_service(Socket &socket)
{
    const auto expected = producer_ ? Bytes(request_) : Bytes(confirmation);
    for (;;)
    {
        auto until = Clock::time_point::max();
        if (!producer_)
        {
            co_await write_record(socket, request_, control_);
            until = Clock::now() + 250ms;
        }
        Bytes record;
        do
        {
            const auto buffer = co_await read(socket, ReadMode::Service, until);
            record = Bytes(static_cast<const std::uint8_t *>(buffer.data()), buffer.size());
        } while (!producer_ && record.size() >= UdpLimits::header &&
                 !std::ranges::equal(record.first(confirmation.size()), confirmation));

        if (record.empty())
        {
            continue;
        }
        if (!std::ranges::equal(record, expected))
        {
            throw std::runtime_error("DTLS service mismatch");
        }
        co_return;
    }
}

asio::awaitable<void> DtlsChannel::confirm(Socket &socket, Clock::time_point deadline)
{
    asio::steady_timer timer(socket.get_executor(), deadline);
    auto reply = [this, &socket] { return write_record(socket, confirmation, control_); };
    co_await run_setup(timer, reply, "DTLS service confirmation");
}

asio::awaitable<bool> DtlsChannel::send(Socket &socket, Bytes payload)
{
    if (payload.size() > channel_.limit())
    {
        co_return false;
    }
    if (++sequence_ == 0)
    {
        ++sequence_;
    }
    std::size_t offset = 0;
    do
    {
        const auto size = std::min(UdpLimits::dtls_segment, payload.size() - offset);
        const auto header = DatagramAssembly::encode(sequence_, offset, payload.size());
        std::ranges::copy(header, outgoing_.begin());
        std::ranges::copy(payload.subspan(offset, size), outgoing_.begin() + header.size());
        if (!(co_await write_record(socket, Bytes(outgoing_).first(header.size() + size), outgoing_)))
        {
            co_return false;
        }
        offset += size;
    } while (offset < payload.size());
    co_return true;
}

asio::awaitable<asio::const_buffer> DtlsChannel::receive(Socket &socket)
{
    return read(socket, ReadMode::Datagram);
}
