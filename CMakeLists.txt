
cmake_minimum_required(VERSION 3.16)

project(TaskFlowBroker LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)
find_package(nlohmann_json REQUIRED)

add_executable(taskflow_broker
    broker/src/server.cpp
    broker/src/Queue.cpp
)

target_include_directories(taskflow_broker PRIVATE
    broker/include
)

target_link_libraries(taskflow_broker PRIVATE
    Threads::Threads
    nlohmann_json::nlohmann_json
)
