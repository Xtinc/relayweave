find_package(Python3 3.8 QUIET COMPONENTS Interpreter)
if(Python3_Interpreter_FOUND)
    add_test(NAME cloud_summary COMMAND "${Python3_EXECUTABLE}" -B "${CMAKE_CURRENT_SOURCE_DIR}/cloud_summary_test.py")
    set_tests_properties(cloud_summary PROPERTIES TIMEOUT 20 LABELS "benchmark;unit")
endif()

# Interactive diagnostics are not automatic tests.
add_executable(test_tls_channel_peer EXCLUDE_FROM_ALL tls_channel_peer.cpp)
target_link_libraries(test_tls_channel_peer PRIVATE relayweave_protocol)
target_include_directories(test_tls_channel_peer PRIVATE "${PROJECT_SOURCE_DIR}/test/support")

add_executable(test_icmp EXCLUDE_FROM_ALL icmp_test.cpp)
target_link_libraries(test_icmp PRIVATE relayweave_routing_lib)
