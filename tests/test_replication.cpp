#include <doctest/doctest.h>

#include <optional>
#include <vector>

#include "cluster_harness.hpp"
#include "raft/node.hpp"

using namespace raft;
using namespace raft::test;

namespace {

// Drive a node (assumed in a 3-node cluster, peers {2,3}) to leadership: make it
// a candidate, then grant it one peer vote (self + 1 = a majority of 3).
void elevate_to_leader(Node& n) {
  tick_until_candidate(n);
  (void)n.take_outbox();  // discard the RequestVote burst
  n.receive(Message{.from = 2, .to = n.id(),
                    .payload = RequestVoteReply{.term = n.current_term(), .vote_granted = true}});
  RAFT_ASSERT(n.is_leader(), "elevate_to_leader: node did not become leader");
  (void)n.take_outbox();  // discard the initial replication burst
}

}  // namespace

TEST_CASE("propose is rejected by a non-leader") {
  Node n(1, {2, 3}, Config{}, /*seed=*/7);
  CHECK_FALSE(n.propose("x").has_value());
}

TEST_CASE("a single-node leader commits a proposal immediately") {
  Cluster c(1);
  REQUIRE(run_until_leader(c) == 1);

  const auto idx = c.by_id(1).propose("set x=1");
  REQUIRE(idx == std::optional<Index>{Index{1}});
  CHECK(c.by_id(1).commit_index() == 1);

  const auto applied = c.by_id(1).take_applied();
  REQUIRE(applied.size() == 1);
  CHECK(applied[0].command == "set x=1");
}

TEST_CASE("a leader replicates and commits a proposal across a 3-node cluster") {
  Cluster c(3);
  const NodeId leader = run_until_leader(c);
  REQUIRE(leader != 0);

  const auto idx = c.by_id(leader).propose("set x=1");
  REQUIRE(idx.has_value());
  c.settle();

  for (const auto& n : c.nodes) {
    REQUIRE(n->log().last_index() >= idx.value());
    CHECK(n->log().at(idx.value()).command == "set x=1");
    CHECK(n->commit_index() >= idx.value());  // commit propagated to followers
  }
}

TEST_CASE("proposals replicate and apply in the same order on every node") {
  Cluster c(3);
  const NodeId leader = run_until_leader(c);
  REQUIRE(leader != 0);

  c.by_id(leader).propose("a");
  c.by_id(leader).propose("b");
  c.by_id(leader).propose("c");
  c.settle();

  // State Machine Safety: every node applies exactly [a, b, c] in order.
  for (const auto& n : c.nodes) {
    REQUIRE(n->commit_index() == 3);
    const auto applied = n->take_applied();
    REQUIRE(applied.size() == 3);
    CHECK(applied[0].command == "a");
    CHECK(applied[1].command == "b");
    CHECK(applied[2].command == "c");
  }
}

TEST_CASE("a follower that missed entries catches up after the partition heals") {
  Cluster c(3);
  const NodeId leader = run_until_leader(c);
  REQUIRE(leader != 0);
  const NodeId isolated = (leader == 1) ? 2 : 1;  // some follower

  // Cut the follower off, then commit two entries with the remaining majority.
  c.partition(isolated);
  c.by_id(leader).propose("a");
  c.by_id(leader).propose("b");
  c.settle();
  REQUIRE(c.by_id(leader).commit_index() == 2);
  CHECK(c.by_id(isolated).log().last_index() == 0);  // it missed everything

  // Heal the partition and let heartbeats drive the catch-up.
  c.heal(isolated);
  for (int i = 0; i < 50; ++i) {
    c.tick_all();
    c.settle();
  }
  CHECK(c.by_id(isolated).log().last_index() == 2);
  CHECK(c.by_id(isolated).commit_index() == 2);
}

TEST_CASE("a rejected AppendEntries backs off nextIndex and retries earlier") {
  Node leader(1, {2, 3}, Config{}, /*seed=*/7);
  elevate_to_leader(leader);
  const Term t = leader.current_term();

  leader.propose("a");
  leader.propose("b");
  leader.propose("c");
  (void)leader.take_outbox();

  // Peer 2 acknowledges everything: matchIndex => 3, nextIndex => 4.
  leader.receive(Message{.from = 2, .to = 1,
                         .payload = AppendEntriesReply{.term = t, .success = true, .match_index = 3}});
  (void)leader.take_outbox();  // discard the resulting commit broadcast

  // Now peer 2 rejects a probe: the leader must back off and retry from earlier.
  leader.receive(Message{.from = 2, .to = 1,
                         .payload = AppendEntriesReply{.term = t, .success = false}});
  const auto retries = payloads_of<AppendEntriesArgs>(leader.take_outbox());
  REQUIRE(retries.size() == 1);
  CHECK(retries[0].prev_log_index == 2);  // was 3, decremented by one
}

TEST_CASE("a leader commits an inherited older-term entry only indirectly (§5.4.2)") {
  Node n(1, {2, 3}, Config{}, /*seed=*/7);

  // Inherit one entry from a term-1 leader. n becomes follower, term 1, log [t1@1].
  n.receive(Message{.from = 2, .to = 1,
                    .payload = AppendEntriesArgs{.term = 1, .leader_id = 2,
                                                 .prev_log_index = 0, .prev_log_term = 0,
                                                 .entries = {LogEntry{1, 1, "old"}},
                                                 .leader_commit = 0}});
  (void)n.take_outbox();
  REQUIRE(n.log().last_index() == 1);

  // n wins a later election and becomes leader (term >= 2), still holding [t1@1].
  elevate_to_leader(n);
  const Term t = n.current_term();
  REQUIRE(t >= 2);
  REQUIRE(n.commit_index() == 0);

  // Peer 2 reports it also holds the inherited entry. Even though [t1@1] is now on
  // a majority, the leader must NOT commit it — its term != the leader's term.
  n.receive(Message{.from = 2, .to = 1,
                    .payload = AppendEntriesReply{.term = t, .success = true, .match_index = 1}});
  CHECK(n.commit_index() == 0);  // the §5.4.2 Figure-8 guard holds
  (void)n.take_outbox();

  // Now the leader proposes a CURRENT-term entry and gets it onto a majority.
  const auto idx = n.propose("new");
  REQUIRE(idx == std::optional<Index>{Index{2}});
  (void)n.take_outbox();
  n.receive(Message{.from = 2, .to = 1,
                    .payload = AppendEntriesReply{.term = t, .success = true, .match_index = 2}});

  // Committing the current-term entry at index 2 also commits the inherited
  // index-1 entry beneath it.
  CHECK(n.commit_index() == 2);
}
