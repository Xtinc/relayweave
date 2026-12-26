foreach(name IN ITEMS node_config node_status relay_pair)
    relayweave_test(${name} ${name}_test.cpp
        LIBRARIES relayweave_node_lib LABELS node unit)
endforeach()
foreach(name IN ITEMS session_transfer node_lifecycle node_shutdown node_metrics node_relay_capacity)
    relayweave_test(${name} ${name}_test.cpp
        LIBRARIES relayweave_node_lib LABELS node integration)
endforeach()
relayweave_test(node_blacklist node_blacklist_test.cpp TIMEOUT 20
    LIBRARIES relayweave_node_lib LABELS node integration)

foreach(name IN ITEMS cluster_integration node_links)
    relayweave_test(${name} ${name}_test.cpp TIMEOUT 90
        LIBRARIES relayweave_node_lib LABELS node cluster integration slow)
endforeach()
relayweave_test(node_flows node_flows_test.cpp TIMEOUT 100
    LIBRARIES relayweave_node_lib LABELS node cluster integration slow)
relayweave_test(node_label_links node_label_links_test.cpp TIMEOUT 45
    LIBRARIES relayweave_node_lib LABELS node cluster integration)
relayweave_test(udp_session_routing udp_session_routing_test.cpp TIMEOUT 15
    LIBRARIES relayweave_node_lib LABELS node integration)
relayweave_test(topology topology_test.cpp
    LIBRARIES relayweave_node_lib LABELS node routing integration)

find_package(Python3 QUIET COMPONENTS Interpreter)
if(Python3_Interpreter_FOUND AND UNIX)
    add_test(NAME node_process COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/node_process_test.py"
        "$<TARGET_FILE:relayweave_node>" "${PROJECT_SOURCE_DIR}/test/data")
    set_tests_properties(node_process PROPERTIES TIMEOUT 15 LABELS "node;integration")
endif()
