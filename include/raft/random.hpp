#pragma once

#include <cstdint>

#include "raft/assert.hpp"

namespace raft {

// ─────────────────────────────────────────────────────────────────────────────
// Prng — a deterministic pseudo-random number generator (SplitMix64).
//
// This is the ONLY source of "randomness" anywhere in the engine, and it is
// fully deterministic: the same seed always produces the same sequence. That is
// the whole point — Raft needs randomized election timeouts for liveness (§5.2),
// but our test harness needs perfect reproducibility. A seeded PRNG gives us
// both. The simulator derives each node's seed from one master seed, so an entire
// multi-node run replays identically from that single number.
//
// SplitMix64 is tiny, fast, and has good statistical quality for this use.
// ─────────────────────────────────────────────────────────────────────────────
class Prng {
 public:
  explicit Prng(std::uint64_t seed) noexcept : state_(seed) {}

  // Next 64-bit value, advancing the state.
  std::uint64_t next() noexcept {
    state_ += 0x9E3779B97F4A7C15ULL;
    std::uint64_t z = state_;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
  }

  // Uniform integer in the inclusive range [lo, hi].
  std::uint32_t between(std::uint32_t lo, std::uint32_t hi) noexcept {
    RAFT_ASSERT(lo <= hi, "Prng::between requires lo <= hi");
    const std::uint32_t span = hi - lo + 1;  // safe for our small timeout ranges
    return lo + static_cast<std::uint32_t>(next() % span);
  }

 private:
  std::uint64_t state_;
};

}  // namespace raft
