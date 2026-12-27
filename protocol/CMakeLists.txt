add_library(relayweave_protocol
    src/message.cpp
    src/peer_identity.cpp
    src/config_check.cpp
    src/node_journal.cpp
    src/random_id.cpp
    src/icmp.cpp
    src/link_quality.cpp
    src/udp_channel.cpp
    src/dtls_channel.cpp
    src/xfr_channel.cpp
    src/tls_channel.cpp
    src/lnk_channel.cpp
    src/flow_protocol.cpp
)
target_link_libraries(relayweave_protocol PUBLIC
    nlohmann_json::nlohmann_json
    asio
    OpenSSL::SSL
    OpenSSL::Crypto
)
target_include_directories(relayweave_protocol PUBLIC inc)
