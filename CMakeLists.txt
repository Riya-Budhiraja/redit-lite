cmake_minimum_required(VERSION 3.16)
project(kvstore CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Release flags
set(CMAKE_CXX_FLAGS_RELEASE "-O2 -DNDEBUG")
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

include_directories(include)

# ── Main server binary ────────────────────────────────────────────────────────
add_executable(kvstore
    src/main.cpp
    src/store.cpp
)
target_compile_options(kvstore PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(kvstore pthread)

# ── Test binary ───────────────────────────────────────────────────────────────
add_executable(kvstore_tests
    tests/test_store.cpp
    src/store.cpp
)
target_compile_options(kvstore_tests PRIVATE -Wall -Wextra)
target_link_libraries(kvstore_tests pthread)

enable_testing()
add_test(NAME unit_tests COMMAND kvstore_tests)

install(TARGETS kvstore DESTINATION bin)
