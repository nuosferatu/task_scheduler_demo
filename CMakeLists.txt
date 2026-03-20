cmake_minimum_required(VERSION 3.14)
project(task_scheduler LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# --- Library ---
add_library(scheduler
    src/worker_thread.cpp
    src/scheduler.cpp
)

target_include_directories(scheduler PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

find_package(Threads REQUIRED)
target_link_libraries(scheduler PUBLIC Threads::Threads)

# --- Demo ---
add_executable(perception_demo examples/perception_demo.cpp)
target_link_libraries(perception_demo PRIVATE scheduler)

# copy compile_commands.json to root directory
add_custom_command(TARGET perception_demo POST_BUILD
    COMMAND ${CMAKE_COMMAND} -E copy
    ${CMAKE_CURRENT_SOURCE_DIR}/build/compile_commands.json
    ${CMAKE_CURRENT_SOURCE_DIR}/compile_commands.json
)