# ─────────────────────────────────────────────────────────────────────────────
# raft — a deterministic, production-grade Raft consensus engine in modern C++.
#
# Build system design notes (read this top-to-bottom once, then forget it):
#   * C++20, no compiler extensions — we want portable, standard behaviour.
#   * One INTERFACE target `raft_flags` carries our warning + sanitizer flags so
#     every target opts in by simply linking it. Change flags in ONE place.
#   * Sanitizers are switched on from the command line (-DRAFT_ASAN=ON etc.) so a
#     normal build stays fast and a "paranoid" build catches memory/UB bugs.
#   * compile_commands.json is exported for clangd / editor intelligence.
# ─────────────────────────────────────────────────────────────────────────────
cmake_minimum_required(VERSION 3.20)
project(raft LANGUAGES CXX VERSION 0.1.0)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Default to a Debug build (with assertions + symbols) unless told otherwise.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type" FORCE)
endif()

# ── Options ──────────────────────────────────────────────────────────────────
option(RAFT_WERROR "Treat warnings as errors"            ON)   # strict by default; -DRAFT_WERROR=OFF to triage
option(RAFT_ASAN   "Enable AddressSanitizer"             OFF)
option(RAFT_UBSAN  "Enable UndefinedBehaviorSanitizer"   OFF)
option(RAFT_TSAN   "Enable ThreadSanitizer"              OFF)
option(RAFT_BUILD_TESTS "Build the unit + simulation tests" ON)

# ── Shared compile/link flags (warnings) ─────────────────────────────────────
add_library(raft_flags INTERFACE)
target_compile_features(raft_flags INTERFACE cxx_std_20)
target_compile_options(raft_flags INTERFACE
  -Wall -Wextra -Wpedantic
  -Wshadow -Wnon-virtual-dtor
  -Wconversion -Wsign-conversion -Wdouble-promotion
  $<$<BOOL:${RAFT_WERROR}>:-Werror>)

# ── Sanitizers ───────────────────────────────────────────────────────────────
# ASan and TSan instrument memory differently and cannot coexist. UBSan stacks
# cleanly with either. We build a single -fsanitize=a,b list and apply it to BOTH
# compile and link steps (a sanitizer that isn't linked produces link errors).
if(RAFT_ASAN AND RAFT_TSAN)
  message(FATAL_ERROR "RAFT_ASAN and RAFT_TSAN are mutually exclusive.")
endif()

set(_raft_san "")
if(RAFT_ASAN)
  list(APPEND _raft_san address)
endif()
if(RAFT_UBSAN)
  list(APPEND _raft_san undefined)
endif()
if(RAFT_TSAN)
  list(APPEND _raft_san thread)
endif()

if(_raft_san)
  list(JOIN _raft_san "," _raft_san_csv)
  message(STATUS "Sanitizers enabled: ${_raft_san_csv}")
  target_compile_options(raft_flags INTERFACE
    -fsanitize=${_raft_san_csv} -fno-omit-frame-pointer -g)
  target_link_options(raft_flags INTERFACE -fsanitize=${_raft_san_csv})
endif()

# ── Targets ──────────────────────────────────────────────────────────────────
add_subdirectory(src)

if(RAFT_BUILD_TESTS)
  enable_testing()
  add_subdirectory(tests)
endif()
