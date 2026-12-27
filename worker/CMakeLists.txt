cmake_minimum_required(VERSION 3.16)
project(job-worker LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(PkgConfig REQUIRED)
pkg_check_modules(HIREDIS REQUIRED hiredis)
pkg_check_modules(LIBPQ REQUIRED libpq)

add_executable(job-worker src/main.cpp)

target_include_directories(job-worker PRIVATE
    ${HIREDIS_INCLUDE_DIRS}
    ${LIBPQ_INCLUDE_DIRS}
)
target_link_libraries(job-worker PRIVATE
    ${HIREDIS_LIBRARIES}
    ${LIBPQ_LIBRARIES}
)
target_compile_options(job-worker PRIVATE -Wall -Wextra -O2)