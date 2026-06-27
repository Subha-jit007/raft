#pragma once

// A perfect-ish in-test network connecting N nodes, used by the unit tests as a
// deliberately tiny preview of the deterministic simulator (Rung 6). It delivers
// messages losslessly and in order, EXCEPT to/from nodes marked "down", which lets
// tests model a clean partition. The real simulator (drop / dup / reorder / delay
// driven by a seed) replaces this later.

#include <algorithm>
#include <cstdint>
#include <memory>
#include <unordered_set>
#include <variant>
#include <vector>

#include "raft/assert.hpp"
#include "raft/node.hpp"

namespace raft::test {

// Collect every payload of a given RPC type from a batch of messages.
template <class T>
std::vector<T> payloads_of(const std::vector<Message>& msgs) {
  std::vector<T> out;
  for (const auto& m : msgs) {
    if (const auto* p = std::get_if<T>(&m.payload)) out.push_back(*p);
  }
  return out;
}

// Tick a node until it becomes a candidate (or give up). Stopping as soon as it
// campaigns guarantees exactly ONE election has occurred, so its term is 1.
inline void tick_until_candidate(Node& n) {
  for (int i = 0; i < 1000 && n.role() != Role::Candidate; ++i) n.tick();
  RAFT_ASSERT(n.role() == Role::Candidate, "node failed to become a candidate");
}

struct Cluster {
  std::vector<std::unique_ptr<Node>> nodes;
  std::unordered_set<NodeId> down_;  // partitioned nodes (no traffic in or out)

  explicit Cluster(std::size_t n, Config cfg = {}, std::uint64_t seed = 1) {
    std::vector<NodeId> ids;
    for (std::size_t i = 1; i <= n; ++i) ids.push_back(static_cast<NodeId>(i));
    for (NodeId id : ids) {
      std::vector<NodeId> peers;
      for (NodeId other : ids) {
        if (other != id) peers.push_back(other);
      }
      // Distinct per-node seed => distinct randomized timeouts => no perpetual tie.
      nodes.push_back(std::make_unique<Node>(id, peers, cfg, seed + id));
    }
  }

  Node& by_id(NodeId id) {
    for (auto& n : nodes) {
      if (n->id() == id) return *n;
    }
    RAFT_ASSERT(false, "unknown node id");
    return *nodes.front();  // unreachable
  }

  [[nodiscard]] bool is_down(NodeId id) const { return down_.find(id) != down_.end(); }
  void partition(NodeId id) { down_.insert(id); }
  void heal(NodeId id) { down_.erase(id); }

  void tick_all() {
    for (auto& n : nodes) {
      if (!is_down(n->id())) n->tick();
    }
  }

  // Deliver every queued, deliverable message, repeating until the network falls
  // silent. Messages to/from a down node are dropped.
  void settle(int max_rounds = 1000) {
    for (int r = 0; r < max_rounds; ++r) {
      std::vector<Message> deliverable;
      for (auto& n : nodes) {
        for (auto& msg : n->take_outbox()) {
          if (!is_down(msg.from) && !is_down(msg.to)) {
            deliverable.push_back(std::move(msg));
          }
        }
      }
      if (deliverable.empty()) return;
      for (const auto& msg : deliverable) by_id(msg.to).receive(msg);
    }
    RAFT_ASSERT(false, "network failed to settle");
  }

  [[nodiscard]] std::size_t leader_count() const {
    return static_cast<std::size_t>(std::count_if(
        nodes.begin(), nodes.end(), [](const auto& n) { return n->is_leader(); }));
  }

  [[nodiscard]] NodeId leader_id() const {
    for (const auto& n : nodes) {
      if (n->is_leader()) return n->id();
    }
    return 0;
  }
};

// Tick + settle until a leader exists, or give up. Returns the leader id (or 0).
inline NodeId run_until_leader(Cluster& c, int max_ticks = 1000) {
  for (int t = 0; t < max_ticks; ++t) {
    c.tick_all();
    c.settle();
    if (c.leader_count() >= 1) return c.leader_id();
  }
  return 0;
}

}  // namespace raft::test
