#include <doctest/doctest.h>

#include <string>
#include <vector>

#include "raft/log.hpp"

using namespace raft;

namespace {

// Build a LogEntry with an explicit (term, index). Command defaults to a
// readable marker so equality failures are easy to read in test output.
LogEntry E(Term term, Index index, std::string cmd = {}) {
  if (cmd.empty()) {
    cmd = "t" + std::to_string(term) + "@" + std::to_string(index);
  }
  return LogEntry{term, index, std::move(cmd)};
}

}  // namespace

TEST_CASE("empty log observers") {
  Log log;
  CHECK(log.empty());
  CHECK(log.size() == 0);
  CHECK(log.last_index() == kNoIndex);
  CHECK(log.last_term() == kNoTerm);
  CHECK(log.term_at(kNoIndex) == kNoTerm);

  // The empty prefix always matches; anything else does not.
  CHECK(log.matches(kNoIndex, kNoTerm));
  CHECK_FALSE(log.matches(1, 1));
}

TEST_CASE("leader append assigns sequential indices and exposes terms") {
  Log log;
  CHECK(log.append(/*term=*/1, "a") == 1);
  CHECK(log.append(/*term=*/1, "b") == 2);
  CHECK(log.append(/*term=*/2, "c") == 3);

  CHECK(log.last_index() == 3);
  CHECK(log.last_term() == 2);
  CHECK(log.term_at(1) == 1);
  CHECK(log.term_at(2) == 1);
  CHECK(log.term_at(3) == 2);
  CHECK(log.at(2).command == "b");
}

TEST_CASE("matches implements the AppendEntries consistency check (§5.3)") {
  Log log;
  log.append(1, "a");  // index 1, term 1
  log.append(2, "b");  // index 2, term 2

  CHECK(log.matches(kNoIndex, kNoTerm));  // empty prefix
  CHECK(log.matches(1, 1));               // correct term at index 1
  CHECK(log.matches(2, 2));               // correct term at index 2
  CHECK_FALSE(log.matches(1, 2));         // wrong term at index 1
  CHECK_FALSE(log.matches(2, 1));         // wrong term at index 2
  CHECK_FALSE(log.matches(3, 2));         // no entry at index 3 yet
}

TEST_CASE("truncate_suffix removes the tail") {
  Log log;
  for (int i = 0; i < 4; ++i) log.append(1, "x");
  REQUIRE(log.last_index() == 4);

  log.truncate_suffix(4);  // no-op
  CHECK(log.last_index() == 4);

  log.truncate_suffix(2);  // keep 1..2
  CHECK(log.last_index() == 2);

  log.truncate_suffix(0);  // clear
  CHECK(log.empty());
}

TEST_CASE("append_from_leader extends an empty log") {
  Log log;
  const std::vector<LogEntry> entries{E(1, 1), E(1, 2), E(2, 3)};
  log.append_from_leader(/*prev_index=*/0, entries);

  REQUIRE(log.last_index() == 3);
  CHECK(log.term_at(1) == 1);
  CHECK(log.term_at(2) == 1);
  CHECK(log.term_at(3) == 2);
}

TEST_CASE("append_from_leader is idempotent for a duplicated RPC") {
  Log log;
  const std::vector<LogEntry> entries{E(1, 1), E(1, 2), E(2, 3)};
  log.append_from_leader(0, entries);
  REQUIRE(log.last_index() == 3);

  // Deliver the exact same RPC again (the network duplicated it).
  log.append_from_leader(0, entries);
  CHECK(log.last_index() == 3);  // no growth, no change
  CHECK(log.term_at(3) == 2);
}

TEST_CASE("append_from_leader truncates at the first genuine term conflict") {
  Log log;
  log.append(1, "a");  // 1: t1
  log.append(1, "b");  // 2: t1
  log.append(1, "c");  // 3: t1
  REQUIRE(log.last_index() == 3);

  // A new leader (term 2) overwrites from index 2 onward.
  // prev_index=1 (term 1) matches; index 2 now has term 2 -> conflict at 2.
  const std::vector<LogEntry> entries{E(2, 2), E(2, 3)};
  log.append_from_leader(/*prev_index=*/1, entries);

  REQUIRE(log.last_index() == 3);
  CHECK(log.term_at(1) == 1);  // untouched
  CHECK(log.term_at(2) == 2);  // overwritten
  CHECK(log.term_at(3) == 2);  // overwritten
}

TEST_CASE("append_from_leader keeps matching prefix and only appends the new tail") {
  Log log;
  log.append(1, "a");  // 1: t1
  log.append(1, "b");  // 2: t1
  REQUIRE(log.last_index() == 2);

  // Leader re-sends index 2 (already matching) plus a new index 3.
  const std::vector<LogEntry> entries{E(1, 2), E(1, 3)};
  log.append_from_leader(/*prev_index=*/1, entries);

  REQUIRE(log.last_index() == 3);
  CHECK(log.at(2).command == "b");  // existing entry NOT replaced
  CHECK(log.term_at(3) == 1);       // new entry appended
}

// THE safety-critical case: a stale / out-of-order AppendEntries that only
// covers entries we already have must NOT truncate the entries it doesn't
// mention — those may already be committed. This is the classic Raft data-loss
// bug, and we assert it can't happen.
TEST_CASE("append_from_leader never truncates on a stale prefix-only RPC") {
  Log log;
  log.append(1, "a");  // 1: t1
  log.append(2, "b");  // 2: t2
  log.append(2, "c");  // 3: t2  (imagine this is already committed)
  REQUIRE(log.last_index() == 3);

  // A delayed AppendEntries from an earlier point arrives: prev_index=0,
  // entries=[t1@1] — entirely a prefix we already hold.
  log.append_from_leader(/*prev_index=*/0, {E(1, 1)});

  // The log must be untouched; indices 2 and 3 survive.
  REQUIRE(log.last_index() == 3);
  CHECK(log.term_at(2) == 2);
  CHECK(log.term_at(3) == 2);
  CHECK(log.at(3).command == "c");  // entry survived intact
}

TEST_CASE("entries_after returns the suffix used to build AppendEntries") {
  Log log;
  log.append(1, "a");
  log.append(1, "b");
  log.append(2, "c");

  const auto all = log.entries_after(0);
  REQUIRE(all.size() == 3);
  CHECK(all.front().index == 1);

  const auto tail = log.entries_after(2);
  REQUIRE(tail.size() == 1);
  CHECK(tail.front().index == 3);
  CHECK(tail.front().term == 2);

  CHECK(log.entries_after(3).empty());  // nothing after the end
}
