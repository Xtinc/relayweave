foreach(name IN ITEMS relay_protocol node_address node_journal lnk_frame tls_x509)
    relayweave_test(${name} ${name}_test.cpp
        LIBRARIES relayweave_protocol LABELS protocol unit)
endforeach()
relayweave_test(fair_queue fair_queue_test.cpp TIMEOUT 30
    LIBRARIES relayweave_protocol LABELS protocol unit)

# These use real loopback sockets or cross-executor channel delivery.
relayweave_test(tcp_relay tcp_relay_test.cpp TIMEOUT 75
    LIBRARIES relayweave_protocol LABELS protocol integration)
foreach(name IN ITEMS tls_relay udp_relay dtls_relay lnk_flow_receive)
    relayweave_test(${name} ${name}_test.cpp
        LIBRARIES relayweave_protocol LABELS protocol integration)
endforeach()
relayweave_test(tls_channel tls_channel_test.cpp NAME tls_channel_mtls TIMEOUT 15
    LIBRARIES relayweave_protocol LABELS protocol integration)
relayweave_test(lnk_channel_flows lnk_channel_flows_test.cpp TIMEOUT 45
    LIBRARIES relayweave_protocol LABELS protocol integration)
relayweave_test(lnk_flow_control lnk_flow_control_test.cpp TIMEOUT 20
    LIBRARIES relayweave_protocol LABELS protocol integration)
