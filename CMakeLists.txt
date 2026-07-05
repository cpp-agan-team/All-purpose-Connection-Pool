cmake_minimum_required(VERSION 3.20)

project(universal_connection_pool
    VERSION 0.1.0
    DESCRIPTION "Embeddable generic connection pool for reusable long-lived resources"
    LANGUAGES C CXX)

include(GNUInstallDirs)
include(CMakePackageConfigHelpers)

option(UCP_BUILD_TESTS "Build universal_connection_pool tests" ON)
option(UCP_BUILD_EXAMPLES "Build universal_connection_pool examples" ON)
option(UCP_BUILD_ADAPTERS "Build optional universal_connection_pool adapter examples" ON)
option(UCP_BUILD_BENCHMARKS "Build universal_connection_pool benchmarks" OFF)
option(UCP_ENABLE_ASAN "Enable AddressSanitizer" OFF)
option(UCP_ENABLE_UBSAN "Enable UndefinedBehaviorSanitizer" OFF)
option(UCP_ENABLE_TSAN "Enable ThreadSanitizer" OFF)
option(UCP_TSAN_DISABLE_ASLR_FOR_CTEST "Run TSan tests through setarch -R when available" ON)

find_package(Threads REQUIRED)

if(UCP_ENABLE_TSAN AND UCP_TSAN_DISABLE_ASLR_FOR_CTEST AND CMAKE_SYSTEM_NAME STREQUAL "Linux")
    find_program(UCP_SETARCH_EXECUTABLE setarch)
endif()

add_library(universal_connection_pool
    src/advisor.cpp
    src/c_api.cpp
    src/connection_pool.cpp
    src/endpoint.cpp
    src/health_check.cpp
    src/stats.cpp)

add_library(universal_connection_pool::universal_connection_pool ALIAS universal_connection_pool)

target_compile_features(universal_connection_pool PUBLIC cxx_std_20)
target_include_directories(universal_connection_pool
    PUBLIC
        $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
        $<INSTALL_INTERFACE:${CMAKE_INSTALL_INCLUDEDIR}>)
target_link_libraries(universal_connection_pool PUBLIC Threads::Threads)

if(MSVC)
    target_compile_options(universal_connection_pool PRIVATE /W4)
else()
    target_compile_options(universal_connection_pool PRIVATE -Wall -Wextra -Wpedantic)
endif()

function(ucp_apply_sanitizers target)
    if(UCP_ENABLE_TSAN)
        target_compile_options(${target} PRIVATE -fsanitize=thread -fno-omit-frame-pointer)
        target_link_options(${target} PRIVATE -fsanitize=thread)
    endif()
    if(UCP_ENABLE_ASAN)
        target_compile_options(${target} PRIVATE -fsanitize=address -fno-omit-frame-pointer)
        target_link_options(${target} PRIVATE -fsanitize=address)
    endif()
    if(UCP_ENABLE_UBSAN)
        target_compile_options(${target} PRIVATE -fsanitize=undefined)
        target_link_options(${target} PRIVATE -fsanitize=undefined)
    endif()
endfunction()

ucp_apply_sanitizers(universal_connection_pool)

if(UCP_BUILD_EXAMPLES)
    add_executable(ucp_basic_example examples/basic.cpp)
    target_link_libraries(ucp_basic_example PRIVATE universal_connection_pool::universal_connection_pool)
    ucp_apply_sanitizers(ucp_basic_example)

    add_executable(ucp_database_like_example examples/database_like.cpp)
    target_link_libraries(ucp_database_like_example PRIVATE universal_connection_pool::universal_connection_pool)
    ucp_apply_sanitizers(ucp_database_like_example)

    add_executable(ucp_read_write_split_example examples/read_write_split.cpp)
    target_link_libraries(ucp_read_write_split_example PRIVATE universal_connection_pool::universal_connection_pool)
    ucp_apply_sanitizers(ucp_read_write_split_example)

    add_executable(ucp_async_borrow_example examples/async_borrow.cpp)
    target_link_libraries(ucp_async_borrow_example PRIVATE universal_connection_pool::universal_connection_pool)
    ucp_apply_sanitizers(ucp_async_borrow_example)

    add_executable(ucp_tcp_client_example examples/tcp_client.cpp)
    target_link_libraries(ucp_tcp_client_example PRIVATE universal_connection_pool::universal_connection_pool)
    ucp_apply_sanitizers(ucp_tcp_client_example)

    add_executable(ucp_c_api_example examples/c_api.c)
    target_link_libraries(ucp_c_api_example PRIVATE universal_connection_pool::universal_connection_pool)
    ucp_apply_sanitizers(ucp_c_api_example)

    if(UCP_BUILD_ADAPTERS)
        add_executable(ucp_adapters_example examples/adapters/fake_adapters.cpp)
        target_link_libraries(ucp_adapters_example PRIVATE universal_connection_pool::universal_connection_pool)
        ucp_apply_sanitizers(ucp_adapters_example)
    endif()
endif()

if(UCP_BUILD_BENCHMARKS)
    add_executable(ucp_connection_pool_bench benchmarks/connection_pool_bench.cpp)
    target_link_libraries(ucp_connection_pool_bench PRIVATE universal_connection_pool::universal_connection_pool)
    ucp_apply_sanitizers(ucp_connection_pool_bench)
endif()

if(UCP_BUILD_TESTS)
    enable_testing()
    add_executable(ucp_tests
        tests/adapter_tests.cpp
        tests/async_cancel_tests.cpp
        tests/capacity_advisor_tests.cpp
        tests/c_api_tests.cpp
        tests/concurrency_tests.cpp
        tests/credential_tests.cpp
        tests/heterogeneous_tests.cpp
        tests/health_tests.cpp
        tests/lifecycle_tests.cpp
        tests/locality_tests.cpp
        tests/performance_tests.cpp
        tests/policy_tests.cpp
        tests/policy_template_tests.cpp
        tests/pool_basic_tests.cpp
        tests/protocol_contract_tests.cpp
        tests/resilience_tests.cpp
        tests/routing_tests.cpp
        tests/special_resource_tests.cpp
        tests/stream_tests.cpp
        tests/test_runner.cpp
        tests/waiter_tests.cpp)
    target_link_libraries(ucp_tests PRIVATE universal_connection_pool::universal_connection_pool)
    ucp_apply_sanitizers(ucp_tests)
    if(UCP_ENABLE_TSAN AND UCP_SETARCH_EXECUTABLE)
        add_test(NAME ucp_tests COMMAND ${UCP_SETARCH_EXECUTABLE} ${CMAKE_SYSTEM_PROCESSOR} -R $<TARGET_FILE:ucp_tests>)
    else()
        add_test(NAME ucp_tests COMMAND ucp_tests)
    endif()
endif()

install(TARGETS universal_connection_pool
    EXPORT universal_connection_poolTargets
    ARCHIVE DESTINATION ${CMAKE_INSTALL_LIBDIR}
    LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
    RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR})

install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})

write_basic_package_version_file(
    "${CMAKE_CURRENT_BINARY_DIR}/universal_connection_poolConfigVersion.cmake"
    VERSION ${PROJECT_VERSION}
    COMPATIBILITY SameMajorVersion)

configure_package_config_file(
    cmake/universal_connection_poolConfig.cmake.in
    "${CMAKE_CURRENT_BINARY_DIR}/universal_connection_poolConfig.cmake"
    INSTALL_DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/universal_connection_pool)

install(FILES
    "${CMAKE_CURRENT_BINARY_DIR}/universal_connection_poolConfig.cmake"
    "${CMAKE_CURRENT_BINARY_DIR}/universal_connection_poolConfigVersion.cmake"
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/universal_connection_pool)

install(EXPORT universal_connection_poolTargets
    NAMESPACE universal_connection_pool::
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/universal_connection_pool)
