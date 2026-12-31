foreach(name IN ITEMS agent_lifecycle agent_session datagram_start forwarder forwarder_messages node_connection)
    relayweave_test(${name} ${name}_test.cpp
        LIBRARIES relayweave_agent_lib LABELS agent integration)
endforeach()
relayweave_test(agent_routing agent_routing_test.cpp
    LIBRARIES relayweave_agent_lib LABELS agent routing unit)

find_package(Python3 QUIET COMPONENTS Interpreter)
if(Python3_Interpreter_FOUND AND UNIX)
    add_test(NAME agent_process COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/agent_process_test.py"
        "$<TARGET_FILE:relayweave_agent>" "${PROJECT_SOURCE_DIR}/test/data")
    set_tests_properties(agent_process PROPERTIES TIMEOUT 20 LABELS "agent;integration")
endif()
