relayweave_test(relay_integration relay_integration_test.cpp TIMEOUT 15
    LIBRARIES relayweave_agent_lib relayweave_node_lib LABELS end_to_end integration)
relayweave_test(udp_relay_integration udp_relay_integration_test.cpp TIMEOUT 20
    LIBRARIES relayweave_agent_lib relayweave_node_lib LABELS end_to_end integration)
add_test(NAME dtls_relay_integration COMMAND test_udp_relay_integration dtls)
set_tests_properties(dtls_relay_integration PROPERTIES TIMEOUT 25 LABELS "end_to_end;integration")
relayweave_test(relay_paths relay_paths_test.cpp TIMEOUT 60
    LIBRARIES relayweave_agent_lib relayweave_node_lib LABELS end_to_end cluster integration slow)
relayweave_test(agent_reconnect agent_reconnect_test.cpp TIMEOUT 25
    LIBRARIES relayweave_agent_lib relayweave_node_lib LABELS end_to_end agent integration)
relayweave_test(agent_cluster agent_cluster_test.cpp TIMEOUT 25
    LIBRARIES relayweave_agent_lib relayweave_node_lib LABELS end_to_end agent cluster integration)
relayweave_test(proxy_relay_integration proxy_relay_integration_test.cpp TIMEOUT 25
    LIBRARIES relayweave_proxy_lib relayweave_agent_lib relayweave_node_lib
    LABELS end_to_end proxy integration)
relayweave_test(agent_cluster_control agent_cluster_control_test.cpp TIMEOUT 25
    LIBRARIES relayweave_agent_lib relayweave_node_lib LABELS end_to_end agent cluster integration)

find_package(Python3 QUIET COMPONENTS Interpreter)
if(Python3_Interpreter_FOUND AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    add_test(NAME device_identity COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/device_identity_test.py"
        "$<TARGET_FILE:relayweave_node>" "$<TARGET_FILE:relayweave_agent>")
    set_tests_properties(device_identity PROPERTIES TIMEOUT 55 LABELS "end_to_end;integration;slow")
endif()

if(Python3_Interpreter_FOUND AND UNIX)
    add_test(NAME config_preflight COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/preflight_test.py"
        "$<TARGET_FILE:relayweave_node>" "$<TARGET_FILE:relayweave_agent>" "$<TARGET_FILE:relayweave_proxy>")
    set_tests_properties(config_preflight PROPERTIES TIMEOUT 30 LABELS "deployment;unit")
endif()
