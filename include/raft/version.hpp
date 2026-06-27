#pragma once

#include <string_view>

namespace raft {

// Returns the engine's semantic version string (e.g. "0.1.0").
// Trivial on purpose: it exists so the raft_core static library has at least one
// real translation unit, which keeps the library target stable as we grow.
[[nodiscard]] std::string_view version() noexcept;

}  // namespace raft
