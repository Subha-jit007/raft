#include <doctest/doctest.h>

#include "raft/types.hpp"

using namespace raft;

TEST_CASE("LogEntry equality is value-based") {
  const LogEntry a{1, 1, "set x=1"};
  const LogEntry b{1, 1, "set x=1"};
  const LogEntry c{2, 1, "set x=1"};  // different term
  const LogEntry d{1, 1, "set x=2"};  // different command

  CHECK(a == b);
  CHECK(a != c);
  CHECK(a != d);
}

TEST_CASE("candidate_log_is_up_to_date implements the §5.4.1 election restriction") {
  // A strictly later last-term beats any index.
  CHECK(candidate_log_is_up_to_date(/*cand*/ 2, 1, /*voter*/ 1, 5));
  CHECK_FALSE(candidate_log_is_up_to_date(/*cand*/ 1, 5, /*voter*/ 2, 1));

  // Same last-term: the longer (>=) log is at least as up-to-date.
  CHECK(candidate_log_is_up_to_date(3, 7, 3, 7));   // equal logs -> up to date
  CHECK(candidate_log_is_up_to_date(3, 8, 3, 7));   // candidate longer
  CHECK_FALSE(candidate_log_is_up_to_date(3, 6, 3, 7));  // candidate shorter

  // Two empty logs (term 0, index 0) are equal, hence "up to date".
  CHECK(candidate_log_is_up_to_date(kNoTerm, kNoIndex, kNoTerm, kNoIndex));
}
