# TickToTrade - primary build (DD-05). The Makefile next to this file is the zero-dependency
# fallback and builds the same targets.
#   cmake -S . -B build/cmake -DCMAKE_BUILD_TYPE=Release && cmake --build build/cmake -j && ctest --test-dir build/cmake
# Build types: Release (-O2 -march=native), Debug (-O0 -g), Sanitize (ASan+UBSan), Tsan.
cmake_minimum_required(VERSION 3.16)
project(TickToTrade CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

option(TTT_WERROR "Treat warnings as errors (CI)" OFF)
add_compile_options(-Wall -Wextra -Wpedantic -Wshadow)
if(TTT_WERROR)
  add_compile_options(-Werror)
endif()

set(CMAKE_CXX_FLAGS_RELEASE "-O2 -march=native -DNDEBUG -g")
set(CMAKE_CXX_FLAGS_DEBUG "-O0 -g")
set(CMAKE_CXX_FLAGS_SANITIZE "-O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer -DTTT_SANITIZE")
set(CMAKE_EXE_LINKER_FLAGS_SANITIZE "-fsanitize=address,undefined")
set(CMAKE_CXX_FLAGS_TSAN "-O1 -g -fsanitize=thread -DTTT_SANITIZE -DTTT_TSAN")
set(CMAKE_EXE_LINKER_FLAGS_TSAN "-fsanitize=thread")
set(CMAKE_CXX_FLAGS_ALLOCHECK "-O2 -march=native -DNDEBUG -g -DTTT_ALLOC_CHECK")

find_package(Threads REQUIRED)
include_directories(${CMAKE_SOURCE_DIR})

function(ttt_exe name src)
  add_executable(${name} ${src})
  target_link_libraries(${name} PRIVATE Threads::Threads rt)
endfunction()

# Applications
ttt_exe(exchange exchange/exchange.cpp)
ttt_exe(agent_sim sim/agent_sim.cpp)
ttt_exe(lossy_relay sim/lossy_relay.cpp)
ttt_exe(moldcap sim/moldcap.cpp)
ttt_exe(replayer sim/replayer.cpp)
ttt_exe(gen_capture sim/gen_capture.cpp)
ttt_exe(client client/client.cpp)
ttt_exe(backtest client/backtest.cpp)
ttt_exe(itchdump tools/itchdump.cpp)
ttt_exe(capcompare tools/capcompare.cpp)
ttt_exe(itch_file_reader tools/itch_file_reader.cpp)
ttt_exe(ctl tools/ctl.cpp)
ttt_exe(bench_spsc tools/bench_spsc.cpp)
ttt_exe(bench_components tools/bench_components.cpp)

# Tests (ctest runs every test binary)
enable_testing()
file(GLOB TTT_TESTS ${CMAKE_SOURCE_DIR}/tests/unit/test_*.cpp ${CMAKE_SOURCE_DIR}/tests/component/test_*.cpp)
foreach(t ${TTT_TESTS})
  get_filename_component(tn ${t} NAME_WE)
  ttt_exe(${tn} ${t})
  add_test(NAME ${tn} COMMAND ${tn})
endforeach()
add_test(NAME golden COMMAND ${CMAKE_SOURCE_DIR}/tests/golden/run_golden.sh WORKING_DIRECTORY ${CMAKE_SOURCE_DIR})
set_tests_properties(golden PROPERTIES ENVIRONMENT "BIN_DIR=${CMAKE_BINARY_DIR}")
