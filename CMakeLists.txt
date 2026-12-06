cmake_minimum_required(VERSION 3.16)
project(EdgeLink LANGUAGES CXX)

find_package(SQLite3 REQUIRED)
find_package(Threads REQUIRED)

add_executable(gateway_epoll gateway_epoll.cpp)
target_compile_features(gateway_epoll PRIVATE cxx_std_17)
target_compile_options(gateway_epoll PRIVATE -Wall -Wextra)
target_link_libraries(gateway_epoll PRIVATE SQLite::SQLite3 Threads::Threads)

include(CTest)
if(BUILD_TESTING)
    find_package(Python3 REQUIRED COMPONENTS Interpreter)
    add_executable(gateway_fault_test gateway_epoll.cpp tests/fault.cpp)
    target_compile_features(gateway_fault_test PRIVATE cxx_std_17)
    target_compile_options(gateway_fault_test PRIVATE -Wall -Wextra)
    target_link_libraries(gateway_fault_test PRIVATE SQLite::SQLite3 Threads::Threads)
    target_link_options(gateway_fault_test PRIVATE -Wl,--wrap=sqlite3_step -Wl,--wrap=send)
    add_test(NAME gateway_faults COMMAND ${Python3_EXECUTABLE}
        ${CMAKE_CURRENT_SOURCE_DIR}/tests/verify.py faults
        $<TARGET_FILE:gateway_epoll> $<TARGET_FILE:gateway_fault_test>)
    set_tests_properties(gateway_faults PROPERTIES TIMEOUT 45)
endif()
