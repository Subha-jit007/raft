#pragma once

#include <cstdio>
#include <cstdlib>

// ─────────────────────────────────────────────────────────────────────────────
// RAFT_ASSERT — an ALWAYS-ON invariant check.
//
// This is deliberately NOT std::assert: it is never compiled out, not even in
// release builds. The reasoning is the TigerBeetle / FoundationDB philosophy:
// in a consensus engine, a violated internal invariant means we are about to
// lose or corrupt committed data. Continuing past that point is far more
// dangerous than crashing. So we fail fast, loudly, with context — and let the
// deterministic simulator (which controls the whole process) catch the abort and
// report the exact seed that produced it.
// ─────────────────────────────────────────────────────────────────────────────

namespace raft::detail {

[[noreturn]] inline void assert_fail(const char* expr, const char* file, int line,
                                     const char* msg) noexcept {
  std::fprintf(stderr,
               "\nRAFT_ASSERT failed\n  condition : %s\n  at        : %s:%d\n  message   : %s\n",
               expr, file, line, msg);
  std::fflush(stderr);
  std::abort();
}

}  // namespace raft::detail

#define RAFT_ASSERT(cond, msg)                                                   \
  do {                                                                           \
    if (!(cond)) {                                                               \
      ::raft::detail::assert_fail(#cond, __FILE__, __LINE__, (msg));             \
    }                                                                            \
  } while (0)
