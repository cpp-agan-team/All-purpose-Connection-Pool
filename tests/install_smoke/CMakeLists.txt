cmake_minimum_required(VERSION 3.20)

project(ucp_install_smoke LANGUAGES CXX)

find_package(universal_connection_pool CONFIG REQUIRED)

add_executable(ucp_install_smoke main.cpp)
target_link_libraries(ucp_install_smoke PRIVATE universal_connection_pool::universal_connection_pool)
