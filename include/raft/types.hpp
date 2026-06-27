#pragma once

// ─────────────────────────────────────────────────────────────────────────────
// Core Raft value types.
//
// These are the vocabulary of the whole system: terms, log indices, node ids,
// log entries, the four RPC message shapes (Raft paper, Figure 2), the message
// envelope, and the durable per-node state. Everything here is plain data — no
// behaviour, no I/O — so it can be copied, compared, serialized, and reasoned
// about freely.
//
// Reference: Ongaro & Ousterhout, "In Search of an Understandable Consensus
// Algorithm" (the Raft paper). Section numbers below (§) point into that paper.
// ─────────────────────────────────────────────────────────────────────────────

#include <cstdint>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace raft {

// ── Fundamental scalar types ─────────────────────────────────────────────────
//
// Term: a logical clock that increases monotonically across the whole cluster.
//   Each election starts a new term. Terms let nodes detect stale leaders and
//   reject out-of-date information. Term 0 means "before any election happened".
using Term = std::uint64_t;

// Index: a 1-based position in the replicated log. Index 0 is the sentinel
//   "empty / before the first entry" position (used as prevLogIndex when a
//   leader replicates the very first entry).
using Index = std::uint64_t;

// NodeId: a stable identifier for a cluster member. Small integers are plenty;
//   the simulator and runtime map these to addresses.
using NodeId = std::uint32_t;

inline constexpr Term  kNoTerm  = 0;  // no term yet
inline constexpr Index kNoIndex = 0;  // empty-log sentinel

// A server is always in exactly one of these three roles (§5.1, Figure 4).
enum class Role : std::uint8_t {
  Follower,   // passive: responds to leaders and candidates
  Candidate,  // actively campaigning to become leader
  Leader,     // handles all client requests, replicates to followers
};

// ── Log entry ────────────────────────────────────────────────────────────────
//
// Each entry carries the term in which the leader created it (used by the log
// matching property, §5.3) plus the opaque client command. Raft itself NEVER
// interprets `command`; it is just bytes handed to the application's state
// machine once the entry is committed. We store the index too for ergonomics and
// debuggability — the log layer asserts it stays consistent with position.
struct LogEntry {
  Term        term  = kNoTerm;
  Index       index = kNoIndex;
  std::string command;  // opaque bytes; meaningful only to the state machine

  friend bool operator==(const LogEntry&, const LogEntry&) = default;
};

// ── RPC messages (Raft paper, Figure 2) ──────────────────────────────────────
//
// RequestVote: sent by candidates to gather votes (§5.2).
struct RequestVoteArgs {
  Term   term;            // candidate's term
  NodeId candidate_id;    // candidate requesting the vote
  Index  last_log_index;  // index of candidate's last log entry (§5.4.1)
  Term   last_log_term;   // term  of candidate's last log entry (§5.4.1)
};

struct RequestVoteReply {
  Term term;          // voter's currentTerm, so a stale candidate can step down
  bool vote_granted;  // true if the candidate received this vote
};

// AppendEntries: leader replicates log entries; also used as the heartbeat
// (with an empty `entries`) to assert leadership (§5.3).
struct AppendEntriesArgs {
  Term                  term;           // leader's term
  NodeId                leader_id;      // so followers can redirect clients
  Index                 prev_log_index; // index of entry immediately before the new ones
  Term                  prev_log_term;  // term of prev_log_index entry
  std::vector<LogEntry> entries;        // entries to store (empty = heartbeat)
  Index                 leader_commit;  // leader's commitIndex
};

struct AppendEntriesReply {
  Term term;     // follower's currentTerm
  bool success;  // true if follower contained an entry matching prev_log_{index,term}

  // Fast-backtracking hints (§5.3, "optimization"): when `success` is false,
  // these let the leader skip an entire conflicting term in one round trip
  // instead of decrementing nextIndex one entry at a time.
  Index conflict_index = kNoIndex;
  Term  conflict_term  = kNoTerm;

  // Convenience: on success, the highest log index now known to be replicated on
  // the follower. Lets the leader advance matchIndex without recomputation.
  Index match_index = kNoIndex;
};

// ── Message envelope ──────────────────────────────────────────────────────────
//
// Every RPC and reply travels in a Message that records who sent it and who it is
// for. The `payload` is one of the four shapes above. The transport (real network
// or simulator) routes by {from, to}; the protocol logic inspects the payload.
// Note `from`/`to` are transport-level addressing — distinct from protocol fields
// like RequestVoteArgs::candidate_id, even though they coincide for vote requests.
using MessagePayload =
    std::variant<RequestVoteArgs, RequestVoteReply, AppendEntriesArgs, AppendEntriesReply>;

struct Message {
  NodeId         from;
  NodeId         to;
  MessagePayload payload;
};

// ── Persistent state (§5.1) ───────────────────────────────────────────────────
//
// The three pieces of state a node MUST hold on stable storage and recover after
// a crash: its current term, who it voted for in that term, and its log. Commit
// index and last-applied are deliberately NOT here — they are volatile and are
// rebuilt after a restart (committed entries live safely in the persisted log).
struct PersistentState {
  Term                  current_term = kNoTerm;
  std::optional<NodeId> voted_for = std::nullopt;
  std::vector<LogEntry> log = {};
};

// ── Election restriction (§5.4.1) ─────────────────────────────────────────────
//
// A voter only grants its vote if the candidate's log is "at least as up-to-date"
// as the voter's own. This is the safety rule that guarantees a new leader holds
// every committed entry (the Leader Completeness property).
//
// "Up-to-date" is defined by the (term, index) of the LAST log entry, compared
// lexicographically: a later last-term wins outright; on a tie, the longer log
// (greater-or-equal last-index) wins.
[[nodiscard]] constexpr bool candidate_log_is_up_to_date(
    Term candidate_last_term, Index candidate_last_index,
    Term voter_last_term,     Index voter_last_index) noexcept {
  if (candidate_last_term != voter_last_term) {
    return candidate_last_term > voter_last_term;
  }
  return candidate_last_index >= voter_last_index;
}

}  // namespace raft
