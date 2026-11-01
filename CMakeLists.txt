cmake_minimum_required(VERSION 3.20)
project(tinyrelay LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release CACHE STRING "Build type" FORCE)
endif()

option(TINYRELAY_NATIVE "Optimize for the build machine (-march=native)" OFF)
option(TINYRELAY_SANITIZE "Build with AddressSanitizer + UBSan" OFF)

add_compile_options(-Wall -Wextra -Wpedantic -Wshadow -fno-exceptions -fno-rtti)
set(CMAKE_CXX_FLAGS_RELEASE "-O3 -DNDEBUG")

if(TINYRELAY_NATIVE)
  add_compile_options(-march=native)
endif()

if(TINYRELAY_SANITIZE)
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
  add_link_options(-fsanitize=address,undefined)
elseif(CMAKE_BUILD_TYPE STREQUAL "Release")
  include(CheckIPOSupported)
  check_ipo_supported(RESULT ipo_ok OUTPUT ipo_msg)
  if(ipo_ok)
    set(CMAKE_INTERPROCEDURAL_OPTIMIZATION ON)
  endif()
endif()

find_package(Threads REQUIRED)

add_executable(tinyrelay
  src/main.cpp
  src/config.cpp
  src/net.cpp
  src/worker.cpp
  src/session.cpp
)
target_link_libraries(tinyrelay PRIVATE Threads::Threads)

add_executable(tcpbench bench/tcpbench.cpp)
target_link_libraries(tcpbench PRIVATE Threads::Threads)
