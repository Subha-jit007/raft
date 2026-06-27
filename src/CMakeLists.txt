# The Raft core library.
#
# It is a STATIC library from day one (even though it is mostly headers right
# now) so the target's identity never changes as we add .cpp files — consumers
# always just `target_link_libraries(... raft_core)`.
#
# CRITICAL ARCHITECTURAL CONSTRAINT: raft_core must NEVER link against anything
# that does real I/O, threading, time, or randomness. It is a pure, deterministic
# state machine. If you ever feel the urge to #include <thread>, <chrono::now>,
# <random>, or a socket header in here — stop. That dependency belongs in the
# runtime or simulator layer, which *drives* this core from the outside.
add_library(raft_core STATIC
  version.cpp
  log.cpp
  node.cpp
  storage.cpp
)

target_include_directories(raft_core PUBLIC ${PROJECT_SOURCE_DIR}/include)
target_link_libraries(raft_core PUBLIC raft_flags)
