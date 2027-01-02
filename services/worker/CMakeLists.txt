cmake_minimum_required(VERSION 3.20)
project(lab_worker LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(PkgConfig REQUIRED)
pkg_check_modules(PQXX REQUIRED libpqxx)

add_executable(lab-worker src/main.cpp)

target_compile_options(lab-worker PRIVATE -Wall -Wextra -Wpedantic -O2)
target_include_directories(lab-worker PRIVATE ${PQXX_INCLUDE_DIRS})
target_link_libraries(lab-worker PRIVATE ${PQXX_LIBRARIES} nats)