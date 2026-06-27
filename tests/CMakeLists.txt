# Test build.
#
# We use doctest: a single-header C++ test framework that compiles fast and has
# very readable output. We fetch its sources but deliberately DO NOT run its own
# CMakeLists.txt:
#   * doctest 2.4.11 declares a pre-3.5 cmake_minimum_required, which CMake 4.x
#     rejects outright, and
#   * we only need the single header anyway.
# SOURCE_SUBDIR points at a directory that has no CMakeLists.txt, so
# FetchContent_MakeAvailable populates the sources but skips add_subdirectory().
# (First configure needs network + git to clone; it is cached afterwards.)
include(FetchContent)
FetchContent_Declare(
  doctest
  GIT_REPOSITORY https://github.com/doctest/doctest.git
  GIT_TAG        v2.4.11
  GIT_SHALLOW    TRUE
  SOURCE_SUBDIR  _skip_doctest_cmake_
)
FetchContent_MakeAvailable(doctest)

# Our own target wrapping the fetched header. SYSTEM include => doctest's macros
# never trip our -Wconversion/-Wshadow/etc. warnings.
add_library(doctest INTERFACE)
add_library(doctest::doctest ALIAS doctest)
target_include_directories(doctest SYSTEM INTERFACE ${doctest_SOURCE_DIR})
# doctest 2.4.11 includes <ciso646>, for which libstdc++ emits a C++20 deprecation
# #warning. It is benign but would break -Werror, so we disable that one warning
# group for translation units that pull in doctest. Scoped to the dependency.
target_compile_options(doctest INTERFACE "-Wno-#warnings")

# One test executable for now. test_main.cpp provides doctest's main(); every
# other test_*.cpp just registers TEST_CASEs.
add_executable(raft_tests
  test_main.cpp
  test_types.cpp
  test_log.cpp
  test_election.cpp
  test_replication.cpp
  test_persistence.cpp
)
target_link_libraries(raft_tests PRIVATE raft_core raft_flags doctest::doctest)

# Register with CTest so `ctest` runs the whole suite and reports pass/fail.
add_test(NAME unit COMMAND raft_tests)
