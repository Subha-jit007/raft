#include <doctest/doctest.h>

#include <filesystem>
#include <optional>
#include <vector>

#include "cluster_harness.hpp"
#include "raft/node.hpp"
#include "raft/storage.hpp"

using namespace raft;
using namespace raft::test;

TEST_CASE("PersistentState round-trips through InMemoryStorage after sync") {
  InMemoryStorage s;
  PersistentState st{.current_term = 5,
                     .voted_for = NodeId{3},
                     .log = {LogEntry{1, 1, "a"}, LogEntry{5, 2, "b"}}};
  s.save(st);
  s.sync();

  const PersistentState loaded = s.load();
  CHECK(loaded.current_term == 5);
  CHECK(loaded.voted_for == std::optional<NodeId>{NodeId{3}});
  REQUIRE(loaded.log.size() == 2);
  CHECK(loaded.log[1].command == "b");
}

TEST_CASE("an un-synced write is the thing lost on crash") {
  InMemoryStorage s;
  s.save(PersistentState{.current_term = 1});
  s.sync();  // term 1 is now durable

  s.save(PersistentState{.current_term = 2});  // staged, but NOT synced
  s.crash();

  CHECK(s.load().current_term == 1);  // term 2 vanished; term 1 survived
}

TEST_CASE("a node recovers its term, vote, and log from storage") {
  Node n(1, {2, 3}, Config{}, /*seed=*/7);

  // Make the node do durable work: adopt term 4 and vote for candidate 2.
  n.receive(Message{.from = 2, .to = 1,
                    .payload = RequestVoteArgs{.term = 4, .candidate_id = 2,
                                               .last_log_index = 0, .last_log_term = 0}});
  REQUIRE(n.current_term() == 4);
  REQUIRE(n.voted_for() == std::optional<NodeId>{NodeId{2}});
  REQUIRE(n.persist_pending());

  // The driver persists (save + sync) before it would release any reply.
  InMemoryStorage s;
  s.save(n.persistent_state());
  s.sync();
  n.clear_persist_pending();

  // Crash and recover from durable storage.
  Node recovered(1, {2, 3}, Config{}, /*seed=*/7, s.load());
  CHECK(recovered.current_term() == 4);
  CHECK(recovered.voted_for() == std::optional<NodeId>{NodeId{2}});
  CHECK(recovered.role() == Role::Follower);
  CHECK_FALSE(recovered.persist_pending());
}

TEST_CASE("a node that persisted its vote will not double-vote after recovery") {
  Node n(1, {2, 3}, Config{}, /*seed=*/7);
  n.receive(Message{.from = 2, .to = 1,
                    .payload = RequestVoteArgs{.term = 4, .candidate_id = 2,
                                               .last_log_index = 0, .last_log_term = 0}});
  (void)n.take_outbox();

  InMemoryStorage s;
  s.save(n.persistent_state());
  s.sync();  // vote durably recorded BEFORE the grant would be released

  Node recovered(1, {2, 3}, Config{}, /*seed=*/7, s.load());

  // A different candidate now asks in the SAME term. The recovered node remembers
  // it already voted for 2, so it must refuse — no split-brain.
  recovered.receive(Message{.from = 3, .to = 1,
                            .payload = RequestVoteArgs{.term = 4, .candidate_id = 3,
                                                       .last_log_index = 0, .last_log_term = 0}});
  const auto replies = payloads_of<RequestVoteReply>(recovered.take_outbox());
  REQUIRE(replies.size() == 1);
  CHECK_FALSE(replies[0].vote_granted);
}

TEST_CASE("losing the un-synced vote is exactly what risks a double-vote") {
  // The mirror image of the previous test: if the vote was NOT synced before the
  // crash, the recovered node has forgotten it — and would now vote again. This
  // is *why* the driver must save+sync before releasing a vote-granting reply.
  Node n(1, {2, 3}, Config{}, /*seed=*/7);
  n.receive(Message{.from = 2, .to = 1,
                    .payload = RequestVoteArgs{.term = 4, .candidate_id = 2,
                                               .last_log_index = 0, .last_log_term = 0}});
  (void)n.take_outbox();

  InMemoryStorage s;        // the vote was never saved+synced...
  s.save(n.persistent_state());
  s.crash();                // ...and the crash discards it

  Node recovered(1, {2, 3}, Config{}, /*seed=*/7, s.load());
  CHECK(recovered.current_term() == 0);  // forgot everything

  recovered.receive(Message{.from = 3, .to = 1,
                            .payload = RequestVoteArgs{.term = 4, .candidate_id = 3,
                                                       .last_log_index = 0, .last_log_term = 0}});
  const auto replies = payloads_of<RequestVoteReply>(recovered.take_outbox());
  REQUIRE(replies.size() == 1);
  CHECK(replies[0].vote_granted);  // double-vote — the danger the rule prevents
}

TEST_CASE("FileStorage persists and reloads from disk with fsync + atomic rename") {
  const std::filesystem::path path =
      std::filesystem::temp_directory_path() / "raft_filestorage_test.bin";
  std::filesystem::remove(path);  // start clean

  {
    FileStorage fs(path);
    CHECK(fs.load().current_term == 0);  // nothing persisted yet
    CHECK(fs.load().log.empty());

    fs.save(PersistentState{.current_term = 7,
                            .voted_for = NodeId{2},
                            .log = {LogEntry{3, 1, "x"}, LogEntry{7, 2, "yy"}}});
    fs.sync();
  }

  // A fresh handle (as if the process restarted) reads back the durable state.
  FileStorage reopened(path);
  const PersistentState loaded = reopened.load();
  CHECK(loaded.current_term == 7);
  CHECK(loaded.voted_for == std::optional<NodeId>{NodeId{2}});
  REQUIRE(loaded.log.size() == 2);
  CHECK(loaded.log[0].command == "x");
  CHECK(loaded.log[1].command == "yy");

  std::filesystem::remove(path);
}

TEST_CASE("a node fully recovers from FileStorage and resumes consistently") {
  const std::filesystem::path path =
      std::filesystem::temp_directory_path() / "raft_node_recovery_test.bin";
  std::filesystem::remove(path);

  // A leader commits two entries to its own log, persisted to disk.
  {
    Node leader(1, {2, 3}, Config{}, /*seed=*/7);
    // Elevate to leader (3-node: self + one granted vote = majority).
    tick_until_candidate(leader);
    (void)leader.take_outbox();
    leader.receive(Message{.from = 2, .to = 1,
                           .payload = RequestVoteReply{.term = leader.current_term(),
                                                       .vote_granted = true}});
    REQUIRE(leader.is_leader());
    leader.propose("a");
    leader.propose("b");

    FileStorage fs(path);
    fs.save(leader.persistent_state());
    fs.sync();
  }

  // After a crash, the recovered node still holds both log entries and its term.
  FileStorage fs(path);
  Node recovered(1, {2, 3}, Config{}, /*seed=*/7, fs.load());
  CHECK(recovered.log().last_index() == 2);
  CHECK(recovered.log().at(1).command == "a");
  CHECK(recovered.log().at(2).command == "b");
  CHECK(recovered.role() == Role::Follower);  // leadership is volatile; re-earned

  std::filesystem::remove(path);
}
