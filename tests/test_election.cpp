#include <doctest/doctest.h>

#include <optional>
#include <vector>

#include "cluster_harness.hpp"
#include "raft/node.hpp"

using namespace raft;
using namespace raft::test;

TEST_CASE("a fresh node starts as a follower in term 0") {
  Node n(1, {2, 3}, Config{}, /*seed=*/42);
  CHECK(n.role() == Role::Follower);
  CHECK(n.current_term() == kNoTerm);
  CHECK_FALSE(n.voted_for().has_value());
}

TEST_CASE("election timeout turns a follower into a campaigning candidate") {
  Node n(1, {2, 3}, Config{}, /*seed=*/7);
  tick_until_candidate(n);

  CHECK(n.current_term() == 1);
  CHECK(n.voted_for() == std::optional<NodeId>{NodeId{1}});

  const auto votes = payloads_of<RequestVoteArgs>(n.take_outbox());
  REQUIRE(votes.size() == 2);  // one RequestVote per peer
  CHECK(votes[0].term == 1);
  CHECK(votes[0].candidate_id == 1);
}

TEST_CASE("a node grants at most one vote per term (Election Safety building block)") {
  Node n(1, {2, 3}, Config{}, /*seed=*/7);

  // Candidate 2 asks first, advertising an empty but adequate log.
  n.receive(Message{.from = 2, .to = 1,
                    .payload = RequestVoteArgs{.term = 1, .candidate_id = 2,
                                               .last_log_index = 0, .last_log_term = 0}});
  {
    const auto replies = payloads_of<RequestVoteReply>(n.take_outbox());
    REQUIRE(replies.size() == 1);
    CHECK(replies[0].vote_granted);
    CHECK(n.voted_for() == std::optional<NodeId>{NodeId{2}});
  }

  // Candidate 3 asks in the SAME term => must be refused.
  n.receive(Message{.from = 3, .to = 1,
                    .payload = RequestVoteArgs{.term = 1, .candidate_id = 3,
                                               .last_log_index = 0, .last_log_term = 0}});
  {
    const auto replies = payloads_of<RequestVoteReply>(n.take_outbox());
    REQUIRE(replies.size() == 1);
    CHECK_FALSE(replies[0].vote_granted);
    CHECK(n.voted_for() == std::optional<NodeId>{NodeId{2}});  // unchanged
  }
}

TEST_CASE("a node rejects a candidate whose log is less up-to-date (§5.4.1)") {
  Node n(1, {2, 3}, Config{}, /*seed=*/7);

  // A term-2 leader replicates one entry, so node 1's log becomes [t2@1].
  n.receive(Message{.from = 2, .to = 1,
                    .payload = AppendEntriesArgs{.term = 2, .leader_id = 2,
                                                 .prev_log_index = 0, .prev_log_term = 0,
                                                 .entries = {LogEntry{2, 1, "x"}},
                                                 .leader_commit = 0}});
  (void)n.take_outbox();
  REQUIRE(n.current_term() == 2);
  REQUIRE(n.log().last_index() == 1);

  // Candidate 3 (term 3) campaigns with an empty log => not up-to-date.
  n.receive(Message{.from = 3, .to = 1,
                    .payload = RequestVoteArgs{.term = 3, .candidate_id = 3,
                                               .last_log_index = 0, .last_log_term = 0}});
  const auto replies = payloads_of<RequestVoteReply>(n.take_outbox());
  REQUIRE(replies.size() == 1);
  CHECK(replies[0].term == 3);           // adopted the higher term
  CHECK_FALSE(replies[0].vote_granted);  // but refused the stale-log candidate
}

TEST_CASE("seeing a higher term forces an immediate step-down to follower") {
  Node n(1, {2, 3}, Config{}, /*seed=*/7);
  tick_until_candidate(n);
  REQUIRE(n.current_term() == 1);

  n.receive(Message{.from = 2, .to = 1,
                    .payload = RequestVoteReply{.term = 9, .vote_granted = false}});
  CHECK(n.role() == Role::Follower);
  CHECK(n.current_term() == 9);
  CHECK_FALSE(n.voted_for().has_value());
}

TEST_CASE("a candidate steps down when it hears from a current-term leader") {
  Node n(1, {2, 3}, Config{}, /*seed=*/7);
  tick_until_candidate(n);
  const Term t = n.current_term();

  n.receive(Message{.from = 2, .to = 1,
                    .payload = AppendEntriesArgs{.term = t, .leader_id = 2,
                                                 .prev_log_index = 0, .prev_log_term = 0,
                                                 .entries = {}, .leader_commit = 0}});
  CHECK(n.role() == Role::Follower);
}

TEST_CASE("a single-node cluster elects itself") {
  Cluster c(1);
  CHECK(run_until_leader(c) == 1);
  CHECK(c.leader_count() == 1);
}

TEST_CASE("a three-node cluster elects exactly one leader with no faults") {
  Cluster c(3);
  const NodeId leader = run_until_leader(c);
  REQUIRE(leader != 0);
  CHECK(c.leader_count() == 1);

  // Election Safety + agreement: every node ends up in the leader's term.
  const Term lt = c.by_id(leader).current_term();
  for (const auto& n : c.nodes) CHECK(n->current_term() == lt);
}

TEST_CASE("a five-node cluster elects exactly one leader with no faults") {
  Cluster c(5);
  REQUIRE(run_until_leader(c) != 0);
  CHECK(c.leader_count() == 1);
}
