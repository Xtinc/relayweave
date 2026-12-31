foreach(name IN ITEMS relay_protocol node_address node_journal tls_x509 fair_queue)
    relayweave_test(${name} ${name}_test.cpp
        LIBRARIES relayweave_protocol LABELS protocol unit)
endforeach()

# These use real loopback sockets or cross-executor channel delivery.
relayweave_test(tcp_relay tcp_relay_test.cpp TIMEOUT 75
    LIBRARIES relayweave_protocol LABELS protocol integration slow)
foreach(name IN ITEMS tls_relay udp_relay dtls_relay lnk_flow_receive lnk_channel_flows)
    relayweave_test(${name} ${name}_test.cpp
        LIBRARIES relayweave_protocol LABELS protocol integration)
endforeach()
relayweave_test(tls_channel tls_channel_test.cpp NAME tls_channel_mtls TIMEOUT 15
    LIBRARIES relayweave_protocol LABELS protocol integration)
relayweave_test(lnk_flow_control lnk_flow_control_test.cpp TIMEOUT 20
    LIBRARIES relayweave_protocol LABELS protocol integration)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    relayweave_test(udp_receive_buffer udp_receive_buffer_test.cpp
        LIBRARIES relayweave_protocol LABELS protocol integration)
endif()
