#pragma once

// ─────────────────────────────────────────────────────────────────────────────
// Deterministic simulator — the FoundationDB / TigerBeetle-style harness.
//
// The entire run is a pure function of one 64-bit seed: a single Prng drives every
// nondeterministic choice (per-node election seeds now; message delay / drop / dup
// / reorder, partitions, and crashes in later layers). Replaying a seed reproduces
// a run byte-for-byte, so any failure the harness finds is perfectly debuggable.
//
// The event loop runs in LOGICAL time (ticks). Each step it: delivers messages due
// now, ticks every node, then for each node persists-before-sending (the §5.1
// durability rule) and harvests applied entries, then asserts all safety
// invariants. No threads, no wall clock — determinism by construction.
//
// LAYER (a): no faults yet. Fixed unit network latency, no crashes, no partitions.
// ─────────────────────────────────────────────────────────────────────────────

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "raft/node.hpp"
#include "raft/random.hpp"
#include "raft/storage.hpp"
#include "raft/types.hpp"

namespace raft::sim {

using Time = std::uint64_t;  // logical ticks

// ── Virtual network ──────────────────────────────────────────────────────────
// Holds in-flight messages, each tagged with the logical time it should be
// delivered. Deterministic: a std::multimap orders by delivery time, and for equal
// times preserves insertion order (which is itself deterministic).
class Network {
 public:
  void send(Message msg, Time deliver_at) { queue_.emplace(deliver_at, std::move(msg)); }

  std::vector<Message> pop_due(Time now) {
    std::vector<Message> due;
    const auto end = queue_.upper_bound(now);
    for (auto it = queue_.begin(); it != end; ++it) due.push_back(std::move(it->second));
    queue_.erase(queue_.begin(), end);
    return due;
  }

  [[nodiscard]] bool empty() const { return queue_.empty(); }
  [[nodiscard]] std::size_t size() const { return queue_.size(); }

 private:
  std::multimap<Time, Message> queue_;
};

// ── Safety checker ───────────────────────────────────────────────────────────
// Runs after every step. Any violation aborts via RAFT_ASSERT with the seed in
// scope, making the failing scenario reproducible. These are the Raft safety
// guarantees turned into executable invariants.
class Checker {
 public:
  // Record an entry a node applied to its state machine (State Machine Safety).
  void record_applied(NodeId who, const LogEntry& entry);

  // Per-step structural checks across all nodes (Election Safety, Log Matching).
  void check(const std::vector<std::unique_ptr<Node>>& nodes);

  [[nodiscard]] Index highest_committed() const { return highest_committed_; }

 private:
  // index -> the command applied there. A second, different command at the same
  // index is State Machine Safety violation (a committed entry changed/diverged).
  std::map<Index, std::string> committed_command_;
  // (index, term) -> command. Two logs sharing (index,term) must share the command
  // (the Log Matching Property, §5.3).
  std::map<std::pair<Index, Term>, std::string> by_index_term_;
  Index highest_committed_ = kNoIndex;
};

// ── Simulator ────────────────────────────────────────────────────────────────
struct SimConfig {
  std::size_t   num_nodes = 3;
  Config        raft = {};
  std::uint64_t seed = 1;
};

class Simulator {
 public:
  explicit Simulator(const SimConfig& cfg);

  // Advance the loop by `ticks` logical steps, checking invariants every step.
  void run(Time ticks);

  // Propose a command on the current leader; returns false if there is no leader.
  bool propose(const std::string& command);

  // ── Observers ────────────────────────────────────────────────────────────────
  [[nodiscard]] std::size_t leader_count() const;
  [[nodiscard]] NodeId leader_id() const;  // 0 if none
  [[nodiscard]] Node& node(NodeId id);
  [[nodiscard]] Time now() const noexcept { return now_; }
  [[nodiscard]] Index highest_committed() const { return checker_.highest_committed(); }

 private:
  void deliver_due();
  void flush_node(std::size_t i);

  SimConfig cfg_;
  Prng rng_;
  Time now_ = 0;
  std::vector<std::unique_ptr<Node>> nodes_;
  std::vector<std::unique_ptr<InMemoryStorage>> storages_;
  Network network_;
  Checker checker_;
};

}  // namespace raft::sim
