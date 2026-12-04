cmake_minimum_required(VERSION 3.10)
project(DistributedSystem C)

set(CMAKE_C_STANDARD 11)

find_package(PkgConfig REQUIRED)
pkg_check_modules(ZMQ REQUIRED libzmq)

add_executable(manager src/manager.c)
target_include_directories(manager PRIVATE ${ZMQ_INCLUDE_DIRS})
target_link_libraries(manager PRIVATE ${ZMQ_LIBRARIES} pthread)

add_executable(worker src/worker.c)
target_include_directories(worker PRIVATE ${ZMQ_INCLUDE_DIRS})
target_link_libraries(worker PRIVATE ${ZMQ_LIBRARIES} pthread)