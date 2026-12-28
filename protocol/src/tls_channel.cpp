#include "tls_channel.h"
#include "xfr_channel.h"
#include "asio/experimental/parallel_group.hpp"
#include <openssl/err.h>
#include <openssl/sslerr.h>

static void configure_tls_socket(TLSStream &stream)
{
    asio::error_code error;
    auto &tcp_stream = stream.lowest_layer();
    tcp_stream.set_option(asio::ip::tcp::no_delay(true), error);
    if (error)
    {
        throw std::runtime_error("TLS configuration failed: operation=set TCP_NODELAY, error=" + error.message() +
                                 ", category=" + error.category().name());
    }

    tcp_stream.set_option(asio::socket_base::keep_alive(true), error);
    if (error)
    {
        throw std::runtime_error("TLS configuration failed: operation=enable TCP keepalive, error=" + error.message() +
                                 ", category=" + error.category().name());
    }
}

void configure_tls_client(TLSStream &stream, const std::string &verify_host, const std::optional<std::string> &sni_name)
{
    configure_tls_socket(stream);
    if (verify_host.empty())
    {
        throw std::runtime_error("TLS configuration failed: role=client, verify_host is empty");
    }

    const std::string sni_value = sni_name.value_or(verify_host);
    if (!sni_value.empty() && SSL_set_tlsext_host_name(stream.native_handle(), sni_value.c_str()) != 1)
    {
        throw std::runtime_error("TLS configuration failed: operation=set SNI, sni=" + sni_value);
    }

    asio::error_code error;
    stream.set_verify_mode(asio::ssl::verify_peer, error);
    if (error)
    {
        throw std::runtime_error("TLS configuration failed: operation=set client verify mode, error=" +
                                 error.message() + ", category=" + error.category().name());
    }
    stream.set_verify_callback(asio::ssl::host_name_verification(verify_host), error);
    if (error)
    {
        throw std::runtime_error("TLS configuration failed: operation=set host-name verification callback, "
                                 "verify_host=" +
                                 verify_host + ", error=" + error.message() + ", category=" + error.category().name());
    }
}

void configure_tls_server(TLSStream &stream)
{
    configure_tls_socket(stream);
    asio::error_code error;
    stream.set_verify_mode(asio::ssl::verify_peer | asio::ssl::verify_fail_if_no_peer_cert, error);
    if (error)
    {
        throw std::runtime_error("TLS configuration failed: operation=set server verify mode, error=" +
                                 error.message() + ", category=" + error.category().name());
    }
}

TLSChannel::TLSChannel(tcp::socket &&socket, asio::ssl::context &ssl_context, TLSChannelRole role,
                       const TLSChannelConfig &config)
    : executor_(socket.get_executor()), stream_(std::move(socket), ssl_context), role_(role),
      config_(config), write_channel_(executor_, config_.max_queued_messages),
      receive_channel_(executor_, config_.max_queued_messages), close_channel_(executor_)
{
    log_context_ = "[" + socket_peer(stream_) + "]";
}

asio::awaitable<void> TLSChannel::start(std::string verify_host, std::optional<std::string> sni_name)
{
    auto self = shared_from_this();
    co_await asio::dispatch(self->executor(), asio::use_awaitable);

    if (self->state_ != State::Created)
    {
        throw std::logic_error("TLS channel start rejected: state=" + std::string(state_name(self->state_)));
    }

    self->state_ = State::Handshaking;
    try
    {
        self->configure_tls(verify_host, sni_name);

        co_await self->stream_.async_handshake(
            self->role_ == TLSChannelRole::S ? asio::ssl::stream_base::server : asio::ssl::stream_base::client,
            asio::cancel_after(self->config_.handshake_timeout, asio::use_awaitable));

        if (self->state_ != State::Handshaking)
        {
            throw asio::system_error(asio::error::operation_aborted, "TLS channel start cancelled");
        }

        PROXY_DEBUG_PRINT("TLS handshake complete role=%s peer=%.*s version=%s cipher=%s",
                          self->role_ == TLSChannelRole::C ? "client" : "server", static_cast<int>(self->peer().size()),
                          self->peer().data(), SSL_get_version(self->stream_.native_handle()),
                          SSL_get_cipher_name(self->stream_.native_handle()));
        self->state_ = State::Connected;
        asio::co_spawn(self->executor(), [self] { return self->run(); }, asio::detached);
    }
    catch (...)
    {
        self->finalize_close();
        // The caller reports the handshake failure with its connection context.
        throw;
    }
}

void TLSChannel::disconnect()
{
    asio::dispatch(executor(), [self = shared_from_this()] { self->request_close(); });
}

asio::awaitable<CtrlMessage> TLSChannel::async_receive(std::chrono::steady_clock::duration timeout)
{
    auto self = shared_from_this();
    co_await asio::dispatch(self->executor(), asio::use_awaitable);

    if (timeout == std::chrono::steady_clock::duration::max())
        co_return co_await self->receive_channel_.async_receive(asio::use_awaitable);
    co_return co_await self->receive_channel_.async_receive(asio::cancel_after(timeout, asio::use_awaitable));
}

void TLSChannel::send(CtrlMessage message)
{
    asio::post(executor(), [self = shared_from_this(), message = std::move(message)]() mutable {
        if (self->state_ != State::Connected)
        {
            PROXY_ERROR_PRINT("TLS send rejected command=%s state=%s %s", message.command.c_str(),
                              state_name(self->state_), self->log_context_.c_str());
            return;
        }
        const auto command = message.command;
        try
        {
            self->enqueue_message(std::make_shared<const BytesBuf>(WireMessage::pack(std::move(message))));
        }
        catch (const std::exception &exception)
        {
            PROXY_ERROR_PRINT("TLS encode failed command=%s reason=%s %s", command.c_str(), exception.what(),
                              self->log_context_.c_str());
            self->request_close();
        }
    });
}

void TLSChannel::send_packed(SharedControlFrame frame)
{
    // Keep the same post ordering as normal sends, including join/identify replies.
    asio::post(executor(), [self = shared_from_this(), frame = std::move(frame)] {
        if (self->state_ == State::Connected)
            self->enqueue_message(frame);
    });
}

asio::any_io_executor TLSChannel::executor() const noexcept
{
    return executor_;
}

std::string_view TLSChannel::peer() const noexcept
{
    return std::string_view(log_context_).substr(1, log_context_.size() - 2);
}

asio::awaitable<void> TLSChannel::run()
{
    try
    {
        time_point deadline = std::chrono::steady_clock::now() + config_.heartbeat_timeout;
        {
            auto [completion_order, read_exception, write_exception, keepalive_exception, close_error] =
                co_await asio::experimental::make_parallel_group(
                    asio::co_spawn(executor(), rloop(deadline), asio::deferred),
                    asio::co_spawn(executor(), wloop(), asio::deferred),
                    asio::co_spawn(executor(), keepalive(deadline), asio::deferred),
                    close_channel_.async_receive(asio::deferred))
                    .async_wait(asio::experimental::wait_for_one(), asio::use_awaitable);

            const std::array<std::exception_ptr, 3> exceptions{read_exception, write_exception, keepalive_exception};
            const auto first = completion_order[0];
            if (first < exceptions.size() && exceptions[first])
            {
                std::rethrow_exception(exceptions[first]);
            }
            if (first == 3 && close_error && close_error != asio::experimental::error::channel_closed)
            {
                throw asio::system_error(close_error);
            }
        }

        if (state_ == State::Closed)
            co_return;
        state_ = State::Closing;
        auto [ec] =
            co_await stream_.async_shutdown(asio::cancel_after(config_.disconnect_timeout, use_nothrow_awaitable));
        if (ec && ec != asio::error::eof)
        {
            PROXY_ERROR_PRINT("TLS close failed reason=%s category=%s %s", ec.message().c_str(), ec.category().name(),
                              log_context_.c_str());
        }
    }
    catch (const asio::system_error &exception)
    {
        if (exception.code() == asio::error::operation_aborted && state_ == State::Closing)
            PROXY_DEBUG_PRINT("TLS cancelled %s", log_context_.c_str());
        else
            PROXY_ERROR_PRINT("TLS failed reason=%s category=%s %s", exception.what(),
                              exception.code().category().name(), log_context_.c_str());
    }
    catch (const std::exception &exception)
    {
        PROXY_ERROR_PRINT("TLS failed reason=%s %s", exception.what(), log_context_.c_str());
    }
    catch (...)
    {
        PROXY_ERROR_PRINT("TLS failed reason=unknown exception %s", log_context_.c_str());
    }

    finalize_close();
}

asio::awaitable<void> TLSChannel::rloop(time_point &deadline)
{
    MessageReceiver receiver;
    for (;;)
    {
        WireMessage::Header header{};
        auto [ec1, n1] = co_await asio::async_read(stream_, asio::buffer(header), use_nothrow_awaitable);
        if (ec1)
        {
            if (ec1 == asio::error::eof)
            {
                state_ = State::Closing;
                PROXY_DEBUG_PRINT("TLS peer closed %s", log_context_.c_str());
                co_return;
            }
            throw asio::system_error(ec1, "TLS channel read failed");
        }

        BytesBuf payload(WireMessage::decode_length(header));
        auto [ec2, n2] = co_await asio::async_read(stream_, asio::buffer(payload), use_nothrow_awaitable);
        if (ec2)
        {
            if (ec2 == asio::error::eof)
            {
                state_ = State::Closing;
                PROXY_DEBUG_PRINT("TLS peer closed mid-frame %s", log_context_.c_str());
                co_return;
            }
            throw asio::system_error(ec2, "TLS channel read failed");
        }

        deadline = std::chrono::steady_clock::now() + config_.heartbeat_timeout;

        auto complete = receiver.receive(payload);
        if (!complete)
            continue;
        auto message = std::move(*complete);
        // Only heartbeats belong to the transport. Let the dispatcher parse other commands.
        static const auto ping = ctrl_command_name(CtrlCommand::Ping);
        static const auto pong = ctrl_command_name(CtrlCommand::Pong);
        if (message.command == ping)
        {
            enqueue_message(std::make_shared<const BytesBuf>(WireMessage::pack(CtrlMessage{CtrlCommand::Pong})));
        }
        else if (message.command == pong)
        {
            continue;
        }
        else if (!receive_channel_.try_send(asio::error_code{}, std::move(message)))
        {
            throw std::runtime_error("TLS channel receive queue is full");
        }
    }
}

asio::awaitable<void> TLSChannel::wloop()
{
    for (;;)
    {
        auto message = co_await write_channel_.async_receive(asio::use_awaitable);
        co_await asio::async_write(stream_, asio::buffer(*message), asio::use_awaitable);
    }
}

asio::awaitable<void> TLSChannel::keepalive(time_point &deadline)
{
    asio::steady_timer timer(executor());
    auto next_ping = std::chrono::steady_clock::now() + config_.heartbeat_interval;
    for (;;)
    {
        timer.expires_at(next_ping < deadline ? next_ping : deadline);
        co_await timer.async_wait(asio::use_awaitable);
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline)
        {
            throw asio::system_error(asio::error::timed_out, "TLS channel heartbeat timed out");
        }
        if (now >= next_ping)
        {
            if (state_ == State::Connected)
            {
                enqueue_message(std::make_shared<const BytesBuf>(WireMessage::pack(CtrlMessage{CtrlCommand::Ping})));
            }
            next_ping = now + config_.heartbeat_interval;
        }
    }
}

void TLSChannel::configure_tls(const std::string &verify_host, const std::optional<std::string> &sni_name)
{
    if (role_ == TLSChannelRole::C)
    {
        configure_tls_client(stream_, verify_host, sni_name);
    }
    else
    {
        configure_tls_server(stream_);
    }
}

void TLSChannel::enqueue_message(SharedControlFrame message)
{
    if (!write_channel_.try_send(asio::error_code{}, std::move(message)))
    {
        PROXY_ERROR_PRINT("TLS queue full capacity=%zu open=%d %s", write_channel_.capacity(), write_channel_.is_open(),
                          log_context_.c_str());
        request_close();
    }
}

void TLSChannel::request_close()
{
    if (state_ == State::Created || state_ == State::Handshaking)
    {
        finalize_close();
    }
    else if (state_ == State::Connected)
    {
        state_ = State::Closing;
        // Wake run() even if the close request arrived before its first wait.
        close_channel_.close();
    }
}

void TLSChannel::finalize_close() noexcept
{
    if (state_ == State::Closed)
        return;

    state_ = State::Closed;
    // Discard queued messages before closing so later receives cannot drain stale frames.
    write_channel_.reset();
    write_channel_.close();
    receive_channel_.reset();
    receive_channel_.close();
    asio::error_code ignored;
    stream_.lowest_layer().close(ignored);
}

const char *TLSChannel::state_name(State state) noexcept
{
    switch (state)
    {
    case State::Created:
        return "created";
    case State::Handshaking:
        return "handshaking";
    case State::Connected:
        return "connected";
    case State::Closing:
        return "closing";
    case State::Closed:
        return "closed";
    }
    return "unknown";
}

TLSChannelConfig parse_channel_config(const njson &root)
{
    using namespace config;
    TLSChannelConfig result;
    const auto iterator = root.find("channel");
    if (iterator == root.end())
    {
        return result;
    }

    const auto &channel = *iterator;
    reject_unknown_fields(channel,
                          {"handshake_timeout_ms", "disconnect_timeout_ms", "heartbeat_interval_ms",
                           "heartbeat_timeout_ms", "max_queued_messages"},
                          "channel");
    result.handshake_timeout = optional_duration(channel, "handshake_timeout_ms", result.handshake_timeout, "channel");
    result.disconnect_timeout =
        optional_duration(channel, "disconnect_timeout_ms", result.disconnect_timeout, "channel");
    result.heartbeat_interval =
        optional_duration(channel, "heartbeat_interval_ms", result.heartbeat_interval, "channel");
    result.heartbeat_timeout = optional_duration(channel, "heartbeat_timeout_ms", result.heartbeat_timeout, "channel");
    result.max_queued_messages = static_cast<std::size_t>(
        optional_unsigned(channel, "max_queued_messages", result.max_queued_messages, 1, max_queue_size, "channel"));

    if (result.heartbeat_interval >= result.heartbeat_timeout)
    {
        throw std::runtime_error("channel.heartbeat_interval_ms must be less than channel.heartbeat_timeout_ms");
    }
    return result;
}

void configure_control_tls(asio::ssl::context &context, const std::filesystem::path &chain,
                           const std::filesystem::path &key, const std::filesystem::path &ca)
{
    context.set_options(asio::ssl::context::default_workarounds | asio::ssl::context::no_sslv2 |
                        asio::ssl::context::no_sslv3 | asio::ssl::context::no_tlsv1 | asio::ssl::context::no_tlsv1_1);
    context.use_certificate_chain_file(chain.string());
    context.set_password_callback([](std::size_t, asio::ssl::context_base::password_purpose) {
        return std::string{};
    });
    context.use_private_key_file(key.string(), asio::ssl::context::pem);
    if (SSL_CTX_check_private_key(context.native_handle()) != 1)
        throw std::runtime_error("Control certificate and private key do not match");
    context.load_verify_file(ca.string());
}

asio::ssl::context make_business_context(asio::ssl::context &identity, const std::filesystem::path &ca,
                                         RelayProtocol protocol)
{
    if (!is_encrypted(protocol))
        throw std::invalid_argument("Business authentication requires TLS or DTLS");
    const bool dtls = protocol == RelayProtocol::Dtls;
    const auto version = dtls ? DTLS1_2_VERSION : TLS1_3_VERSION;
    asio::ssl::context context(SSL_CTX_new(dtls ? DTLS_method() : TLS_method()));
    context.load_verify_file(ca.string());
    auto *ctx = context.native_handle();
    auto *source = identity.native_handle();
    auto *cert = SSL_CTX_get0_certificate(source);
    auto *key = SSL_CTX_get0_privatekey(source);
    STACK_OF(X509) *chain = nullptr;
    if (!cert || !key || !SSL_CTX_get0_chain_certs(source, &chain) ||
        SSL_CTX_use_cert_and_key(ctx, cert, key, chain, 1) != 1 ||
        SSL_CTX_set_min_proto_version(ctx, version) != 1 || SSL_CTX_set_max_proto_version(ctx, version) != 1)
    {
        throw std::runtime_error("Cannot configure mutual X.509 authentication");
    }
    SSL_CTX_set_session_cache_mode(ctx, SSL_SESS_CACHE_OFF);
    SSL_CTX_set_options(ctx, SSL_OP_NO_TICKET);
    SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, nullptr);
    if (dtls)
    {
        if (SSL_CTX_set_cipher_list(ctx, "ECDHE+AESGCM:ECDHE+CHACHA20") != 1)
            throw std::runtime_error("Cannot configure DTLS AEAD cipher suites");
        SSL_CTX_set_options(ctx, SSL_OP_NO_QUERY_MTU | SSL_OP_NO_RENEGOTIATION);
    }
    else if (SSL_CTX_set_num_tickets(ctx, 0) != 1)
    {
        throw std::runtime_error("Cannot disable TLS 1.3 session tickets");
    }
    return context;
}

bool TLSChannel::peer_violation(const asio::error_code &error) noexcept
{
    if (error.category() != asio::error::get_ssl_category() || ERR_GET_LIB(error.value()) != ERR_LIB_SSL)
        return false;

    switch (ERR_GET_REASON(error.value()))
    {
    case SSL_R_CERTIFICATE_VERIFY_FAILED:
    case SSL_R_PEER_DID_NOT_RETURN_A_CERTIFICATE:
    case SSL_R_BAD_SIGNATURE:
    case SSL_R_HTTP_REQUEST:
    case SSL_R_HTTPS_PROXY_REQUEST:
    case SSL_R_WRONG_VERSION_NUMBER:
    case SSL_R_UNKNOWN_PROTOCOL:
    case SSL_R_BAD_RECORD_TYPE:
    case SSL_R_BAD_PACKET_LENGTH:
    case SSL_R_BAD_HANDSHAKE_LENGTH:
    case SSL_R_BAD_EXTENSION:
    case SSL_R_UNEXPECTED_MESSAGE:
        return true;
    default:
        return false;
    }
}

PeerBlacklist::PeerBlacklist(std::string_view listener, Renewal renewal) : listener_(listener), renewal_(renewal)
{
}

void PeerBlacklist::age(Clock::time_point now)
{
    const auto elapsed = (now - round_at_) / round_duration;
    if (elapsed <= 0)
    {
        return;
    }
    for (auto it = entries_.begin(); it != entries_.end();)
    {
        if (it->second.rounds <= elapsed)
        {
            it = entries_.erase(it);
        }
        else
        {
            it->second.rounds -= static_cast<std::uint16_t>(elapsed);
            ++it;
        }
    }
    round_at_ += round_duration * elapsed;
    capacity_reported_ = false;
}

bool PeerBlacklist::blocked(asio::ip::address_v4 address)
{
    if (address.is_loopback())
    {
        return false;
    }
    age(Clock::now());
    const auto found = entries_.find(address.to_uint());
    if (found == entries_.end() || found->second.rounds == 0)
    {
        return false;
    }
    if (renewal_ == Renewal::ExtendOnReject && found->second.rounds < maximum_rounds)
    {
        ++found->second.rounds;
    }
    return true;
}

PeerBlacklist::Result PeerBlacklist::record_failure(asio::ip::address_v4 address, std::string_view reason)
{
    if (address.is_loopback())
    {
        return Result::None;
    }
    age(Clock::now());
    auto found = entries_.find(address.to_uint());
    if (found == entries_.end())
    {
        if (entries_.size() >= capacity)
        {
            if (!capacity_reported_)
            {
                capacity_reported_ = true;
                PROXY_ERROR_PRINT("Blacklist full listener=%s limit=%zu", listener_.c_str(), capacity);
                return Result::Full;
            }
            return Result::None;
        }
        found = entries_.try_emplace(address.to_uint()).first;
    }
    auto &entry = found->second;
    if (entry.rounds != 0 || ++entry.failures < failure_limit)
    {
        return Result::None;
    }
    entry.failures = 0;
    entry.rounds = initial_rounds;
    PROXY_INFO_PRINT("Blacklist ban listener=%s ip=%s failures=%u rounds=%u reason=%.*s", listener_.c_str(),
                     address.to_string().c_str(), static_cast<unsigned int>(failure_limit),
                     static_cast<unsigned int>(initial_rounds), static_cast<int>(reason.size()), reason.data());
    return Result::Banned;
}
