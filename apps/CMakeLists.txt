find_package(argparse 3.2 CONFIG REQUIRED)

set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${PROJECT_BINARY_DIR}/bin")

add_executable(tinyraftkv_server server/main.cpp)
target_link_libraries(tinyraftkv_server PRIVATE argparse::argparse tinyraftkv_node)
