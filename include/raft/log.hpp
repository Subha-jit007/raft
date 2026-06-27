#pragma once

// ─────────────────────────────────────────────────────────────────────────────
// raft::Log — the replicated log.
//
// A pure, in-memory data structure (no I/O, no persistence — that wraps this
// later in Rung 5). It enforces the mechanics behind Raft's Log Matching
// Property (§5.3) and, crucially, the conflict-resolution rules that make
// AppendEntries safe under duplication, reordering, and delay.
//
// Indexing convention:
//   * Log indices are 1-based. Index 0 (kNoIndex) is the "empty prefix" sentinel,
//     used as prevLogIndex when replicating the very first entry, and as the
//     term/index of an empty log.
//   * Internally, log index `i` is stored at vector slot `i - 1`. All translation
//     goes through slot_of() so a snapshot base offset can be added later.
// ─────────────────────────────────────────────────────────────────────────────

#include <cstddef>
#include <string>
#include <vector>

#include "raft/types.hpp"

namespace raft {

class Log {
 public:
  // ── Observers ──────────────────────────────────────────────────────────────

  // Index of the last entry, or kNoIndex (0) if the log is empty.
  [[nodiscard]] Index last_index() const noexcept;

  // Term of the last entry, or kNoTerm (0) if the log is empty.
  [[nodiscard]] Term last_term() const noexcept;

  [[nodiscard]] std::size_t size() const noexcept { return entries_.size(); }
  [[nodiscard]] bool empty() const noexcept { return entries_.empty(); }

  // Term of the entry at `index`. term_at(0) == kNoTerm (empty-prefix sentinel).
  // Precondition: index <= last_index().
  [[nodiscard]] Term term_at(Index index) const;

  // The entry at `index`. Precondition: 1 <= index <= last_index().
  [[nodiscard]] const LogEntry& at(Index index) const;

  // The AppendEntries consistency check (§5.3): does this log contain an entry at
  // `prev_index` whose term equals `prev_term`? prev_index == 0 is the empty
  // prefix and always matches. A true result implies (by induction over the Log
  // Matching Property) that every entry up to prev_index agrees with the leader.
  [[nodiscard]] bool matches(Index prev_index, Term prev_term) const;

  // Copy of all entries strictly after `after_index` (i.e. indices
  // after_index+1 .. last_index()). Used by a leader to build AppendEntries.
  // Precondition: after_index <= last_index().
  [[nodiscard]] std::vector<LogEntry> entries_after(Index after_index) const;

  // ── Mutators ─────────────────────────────────────────────────────────────────

  // Leader-side append: create one entry holding `command` in `term`, placing it
  // at the next index. Returns the index assigned.
  Index append(Term term, std::string command);

  // Follower-side reconciliation of entries from an AppendEntries RPC that has
  // ALREADY passed matches(prev_index, prev_term). Implements receiver rules 3-4
  // of Raft Figure 2 / §5.3:
  //   * walk the incoming entries; skip any that already match an existing entry
  //     (idempotent — safe for duplicates),
  //   * at the FIRST index whose term differs, delete that entry and all after
  //     it, then append the remaining incoming entries,
  //   * if the incoming entries are entirely a prefix we already hold, do nothing.
  //
  // That final rule is the safety-critical one: a delayed or duplicated
  // AppendEntries must NEVER truncate log entries it simply doesn't mention,
  // because those entries may already be committed. `entries` must be contiguous
  // starting at prev_index + 1.
  // Precondition: prev_index <= last_index() (caller verified matches() first).
  void append_from_leader(Index prev_index, const std::vector<LogEntry>& entries);

  // Delete every entry after `last_to_keep` (keep indices 1..last_to_keep).
  // last_to_keep == 0 clears the log. A no-op if last_to_keep >= last_index().
  void truncate_suffix(Index last_to_keep);

  // Replace the entire log with `entries` (used to rebuild from persisted state on
  // crash recovery). Validates that indices are contiguous from 1 and terms are
  // non-decreasing — a corrupt or out-of-order persisted log is a hard error.
  void restore(std::vector<LogEntry> entries);

 private:
  [[nodiscard]] std::size_t slot_of(Index index) const;

  std::vector<LogEntry> entries_;  // entries_[i] holds log index i + 1
};

}  // namespace raft
