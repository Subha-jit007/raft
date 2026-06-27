#pragma once

// ─────────────────────────────────────────────────────────────────────────────
// raft::Node — the Raft consensus state machine for a single server.
//
// PURE and DETERMINISTIC: it performs no I/O, spawns no threads, reads no clock,
// and uses only its injected seeded PRNG. You drive it by feeding inputs
// (tick / receive / propose) and draining its outputs (take_outbox / take_applied).
// Durability is also the driver's job: the Node merely exposes persistent_state()
// and a persist_pending() flag; the driver writes it through a Storage and, on
// restart, hands it back via the restoring constructor.
//
// Covered so far: leader election (§5.2, §5.4.1), log replication with commit
// (§5.3, §5.4.2), and crash recovery (§5.1). Snapshotting is Rung 8; membership
// changes Rung 9.
// ─────────────────────────────────────────────────────────────────────────────

#include <cstdint>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "raft/log.hpp"
#include "raft/random.hpp"
#include "raft/types.hpp"

namespace raft {

// Timing is measured in abstract "ticks", not seconds. The driver decides how
// long a tick represents. The election timeout MUST be safely larger than the
// heartbeat interval, or a healthy leader's heartbeats won't reach followers in
// time and the cluster will hold needless elections.
struct Config {
  std::uint32_t election_timeout_min = 10;  // ticks; randomized per election
  std::uint32_t election_timeout_max = 20;
  std::uint32_t heartbeat_interval = 3;     // ticks between leader heartbeats
};

class Node {
 public:
  // Fresh node (empty log, term 0). `peers` is the set of OTHER node ids;
  // `seed` makes this node's randomized election timeouts deterministic.
  Node(NodeId id, std::vector<NodeId> peers, Config cfg, std::uint64_t seed);

  // Restore a node after a crash from previously persisted state (§5.1). Volatile
  // state (role, commitIndex, lastApplied) resets; the durable term/vote/log come
  // from `restored`.
  Node(NodeId id, std::vector<NodeId> peers, Config cfg, std::uint64_t seed,
       const PersistentState& restored);

  // ── Inputs ───────────────────────────────────────────────────────────────────
  void tick();                     // one logical time step has elapsed
  void receive(const Message& m);  // an RPC (or reply) arrived

  // Client entry point: if this node is the leader, append `command` to the log
  // and begin replicating it; returns the assigned index. Returns nullopt if this
  // node is not the leader (the client should find and retry on the leader).
  std::optional<Index> propose(std::string command);

  // ── Outputs (drained by the driver) ──────────────────────────────────────────
  std::vector<Message> take_outbox();   // outgoing messages to route
  std::vector<LogEntry> take_applied();  // entries committed+applied, in order

  // ── Durability (§5.1): the driver persists this before releasing the outbox ───
  [[nodiscard]] PersistentState persistent_state() const;
  [[nodiscard]] bool persist_pending() const noexcept { return persist_pending_; }
  void clear_persist_pending() noexcept { persist_pending_ = false; }

  // ── Observers (for the driver, tests, and the safety checker) ────────────────
  [[nodiscard]] NodeId id() const noexcept { return id_; }
  [[nodiscard]] Role role() const noexcept { return role_; }
  [[nodiscard]] bool is_leader() const noexcept { return role_ == Role::Leader; }
  [[nodiscard]] Term current_term() const noexcept { return current_term_; }
  [[nodiscard]] std::optional<NodeId> voted_for() const noexcept { return voted_for_; }
  [[nodiscard]] Index commit_index() const noexcept { return commit_index_; }
  [[nodiscard]] const Log& log() const noexcept { return log_; }

 private:
  // ── State transitions ────────────────────────────────────────────────────────
  void become_follower(Term term);
  void become_candidate();
  void become_leader();
  void start_election();
  void reset_election_timer();

  // ── Replication (leader side) ────────────────────────────────────────────────
  void replicate_to_all();              // send AppendEntries to every peer
  void send_append_entries(NodeId peer);
  bool maybe_advance_commit();          // returns true if commit_index_ advanced
  void apply_committed();               // move last_applied_ up to commit_index_

  // ── Message handlers ─────────────────────────────────────────────────────────
  void handle_request_vote(const Message& m, const RequestVoteArgs& a);
  void handle_request_vote_reply(const Message& m, const RequestVoteReply& r);
  void handle_append_entries(const Message& m, const AppendEntriesArgs& a);
  void handle_append_entries_reply(const Message& m, const AppendEntriesReply& r);

  // ── Helpers ──────────────────────────────────────────────────────────────────
  void send(NodeId to, MessagePayload payload);
  // If `term` is newer than ours, adopt it and revert to follower (§5.1).
  bool step_down_if_higher_term(Term term);
  [[nodiscard]] std::size_t cluster_size() const noexcept { return peers_.size() + 1; }
  [[nodiscard]] std::size_t majority() const noexcept { return cluster_size() / 2 + 1; }

  // ── Identity & configuration ─────────────────────────────────────────────────
  NodeId id_;
  std::vector<NodeId> peers_;
  Config cfg_;
  Prng rng_;

  // ── Persistent state (§5.1): persisted before responding; recovered on restart ─
  Term current_term_ = kNoTerm;
  std::optional<NodeId> voted_for_;
  Log log_;
  bool persist_pending_ = false;  // set when any of the above changed since last persist

  // ── Volatile state (reset on restart) ─────────────────────────────────────────
  Role role_ = Role::Follower;
  Index commit_index_ = kNoIndex;   // highest log entry known committed
  Index last_applied_ = kNoIndex;   // highest log entry handed to the state machine
  std::vector<LogEntry> applied_;   // applied entries awaiting the driver

  // Leader-only volatile state, per peer (§5.3):
  //   next_index_  — the next log index to send that peer (optimistic).
  //   match_index_ — the highest index known to be replicated on that peer.
  std::unordered_map<NodeId, Index> next_index_;
  std::unordered_map<NodeId, Index> match_index_;

  // Candidate-only: which nodes have granted us a vote this term (includes self).
  std::unordered_set<NodeId> votes_granted_;

  // ── Timing (in ticks) ────────────────────────────────────────────────────────
  std::uint32_t election_elapsed_ = 0;
  std::uint32_t election_timeout_ = 0;  // randomized target each election cycle
  std::uint32_t heartbeat_elapsed_ = 0;

  // Outgoing messages awaiting the driver.
  std::vector<Message> outbox_;
};

}  // namespace raft
