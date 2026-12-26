relayweave_test(proxy proxy_test.cpp TIMEOUT 15
    LIBRARIES relayweave_proxy_lib LABELS proxy integration)
relayweave_test(socks5_udp socks5_udp_test.cpp TIMEOUT 30
    LIBRARIES relayweave_proxy_lib LABELS proxy integration)

# Deterministically delay only test names, without changing system DNS.
if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND NOT BUILD_SHARED_LIBS)
    target_compile_definitions(test_socks5_udp PRIVATE SIMULATE_IPV6_ONLY)
    target_link_options(test_socks5_udp PRIVATE "LINKER:--wrap=socket")
    relayweave_test(proxy_dns proxy_dns_test.cpp TIMEOUT 15
        LIBRARIES relayweave_proxy_lib LABELS proxy integration)
    target_link_options(test_proxy_dns PRIVATE "LINKER:--wrap=getaddrinfo")
endif()

relayweave_test(socks5_policy socks5_policy_test.cpp TIMEOUT 15
    LIBRARIES relayweave_proxy_lib LABELS proxy integration)
