#include "raft/log.hpp"

#include "raft/assert.hpp"

namespace raft {

std::size_t Log::slot_of(Index index) const {
  RAFT_ASSERT(index >= 1, "slot_of requires a 1-based index >= 1");
  RAFT_ASSERT(index <= last_index(), "slot_of index past end of log");
  return static_cast<std::size_t>(index - 1);
}

Index Log::last_index() const noexcept {
  return static_cast<Index>(entries_.size());  // 0 when empty
}

Term Log::last_term() const noexcept {
  if (entries_.empty()) {
    return kNoTerm;
  }
  return entries_.back().term;
}

Term Log::term_at(Index index) const {
  if (index == kNoIndex) {
    return kNoTerm;  // the empty-prefix sentinel
  }
  RAFT_ASSERT(index <= last_index(), "term_at index past end of log");
  return entries_[slot_of(index)].term;
}

const LogEntry& Log::at(Index index) const {
  RAFT_ASSERT(index >= 1 && index <= last_index(), "at() index out of range");
  return entries_[slot_of(index)];
}

bool Log::matches(Index prev_index, Term prev_term) const {
  if (prev_index == kNoIndex) {
    return true;  // empty prefix matches everything
  }
  if (prev_index > last_index()) {
    return false;  // we don't have an entry there yet
  }
  return term_at(prev_index) == prev_term;
}

std::vector<LogEntry> Log::entries_after(Index after_index) const {
  RAFT_ASSERT(after_index <= last_index(), "entries_after start past end of log");
  std::vector<LogEntry> out;
  for (Index i = after_index + 1; i <= last_index(); ++i) {
    out.push_back(entries_[slot_of(i)]);
  }
  return out;
}

Index Log::append(Term term, std::string command) {
  const Index index = last_index() + 1;
  entries_.push_back(LogEntry{term, index, std::move(command)});
  return index;
}

void Log::append_from_leader(Index prev_index,
                             const std::vector<LogEntry>& entries) {
  RAFT_ASSERT(prev_index <= last_index(),
              "append_from_leader: prev_index past end — caller must verify matches() first");

  for (std::size_t k = 0; k < entries.size(); ++k) {
    const Index idx = prev_index + 1 + static_cast<Index>(k);
    RAFT_ASSERT(entries[k].index == idx,
                "append_from_leader: entries must be contiguous from prev_index+1");

    if (idx > last_index()) {
      // No existing entry here: append this one and all that follow, then stop.
      for (std::size_t j = k; j < entries.size(); ++j) {
        entries_.push_back(entries[j]);
      }
      return;
    }

    if (term_at(idx) != entries[k].term) {
      // Genuine conflict at idx: drop the conflicting tail, then append from here.
      truncate_suffix(idx - 1);
      for (std::size_t j = k; j < entries.size(); ++j) {
        entries_.push_back(entries[j]);
      }
      return;
    }

    // Existing entry already matches (same index AND term) -> skip. Idempotent.
  }

  // Every incoming entry was already present and matching. Do NOT truncate
  // anything beyond — those later entries may be committed. This is the rule
  // that makes a stale / duplicated / reordered AppendEntries harmless.
}

void Log::truncate_suffix(Index last_to_keep) {
  if (last_to_keep >= last_index()) {
    return;  // nothing after it to remove
  }
  entries_.resize(static_cast<std::size_t>(last_to_keep));
}

void Log::restore(std::vector<LogEntry> entries) {
  for (std::size_t i = 0; i < entries.size(); ++i) {
    RAFT_ASSERT(entries[i].index == static_cast<Index>(i + 1),
                "restored log indices must be contiguous starting at 1");
    if (i > 0) {
      RAFT_ASSERT(entries[i].term >= entries[i - 1].term,
                  "restored log terms must be non-decreasing");
    }
  }
  entries_ = std::move(entries);
}

}  // namespace raft
