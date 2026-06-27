#include "raft/node.hpp"

#include <algorithm>
#include <type_traits>
#include <utility>
#include <variant>

#include "raft/assert.hpp"

namespace raft {

Node::Node(NodeId id, std::vector<NodeId> peers, Config cfg, std::uint64_t seed)
    : id_(id), peers_(std::move(peers)), cfg_(cfg), rng_(seed) {
  RAFT_ASSERT(cfg_.election_timeout_min <= cfg_.election_timeout_max,
              "election_timeout_min must be <= election_timeout_max");
  RAFT_ASSERT(cfg_.heartbeat_interval < cfg_.election_timeout_min,
              "heartbeat_interval must be < election_timeout_min for stable leadership");
  reset_election_timer();
}

Node::Node(NodeId id, std::vector<NodeId> peers, Config cfg, std::uint64_t seed,
           const PersistentState& restored)
    : Node(id, std::move(peers), cfg, seed) {  // delegate: set up config + timer
  // Then load the durable state. Volatile state (role, commit, applied) stays at
  // its just-constructed defaults — exactly Raft's restart behaviour (§5.1).
  current_term_ = restored.current_term;
  voted_for_ = restored.voted_for;
  log_.restore(restored.log);
  persist_pending_ = false;  // freshly loaded == already durable
}

// ── Time ──────────────────────────────────────────────────────────────────────

void Node::tick() {
  if (role_ == Role::Leader) {
    // Leaders periodically broadcast AppendEntries (heartbeats that also carry any
    // outstanding entries) to keep authority and drive replication forward.
    if (++heartbeat_elapsed_ >= cfg_.heartbeat_interval) {
      heartbeat_elapsed_ = 0;
      replicate_to_all();
    }
  } else {
    // Followers and candidates run a randomized election timer. If it fires, a
    // new election begins.
    if (++election_elapsed_ >= election_timeout_) {
      start_election();
    }
  }
  apply_committed();
}

void Node::reset_election_timer() {
  election_elapsed_ = 0;
  election_timeout_ = rng_.between(cfg_.election_timeout_min, cfg_.election_timeout_max);
}

// ── Transitions ─────────────────────────────────────────────────────────────

void Node::become_follower(Term term) {
  role_ = Role::Follower;
  current_term_ = term;
  voted_for_.reset();
  votes_granted_.clear();
  persist_pending_ = true;  // term and vote are durable state
  // We deliberately do NOT reset the election timer here. The timer only resets
  // when we actually hear from a valid leader or grant a vote — otherwise a node
  // that merely learned of a higher term could never time out and campaign.
}

void Node::become_candidate() {
  // §5.2: increment term, vote for self, become candidate, reset the timer.
  role_ = Role::Candidate;
  ++current_term_;
  voted_for_ = id_;
  votes_granted_.clear();
  votes_granted_.insert(id_);
  persist_pending_ = true;  // term and vote are durable state
  reset_election_timer();
}

void Node::become_leader() {
  RAFT_ASSERT(role_ == Role::Candidate, "only a candidate can become leader");
  role_ = Role::Leader;

  // Initialize per-peer replication state (§5.3): optimistically assume each peer
  // is caught up to our last index, with nothing yet confirmed replicated.
  const Index next = log_.last_index() + 1;
  for (NodeId p : peers_) {
    next_index_[p] = next;
    match_index_[p] = kNoIndex;
  }

  // Immediately assert leadership and start replicating.
  heartbeat_elapsed_ = 0;
  replicate_to_all();
}

void Node::start_election() {
  become_candidate();

  // Ask every peer for a vote, advertising our log's last (index, term) so they
  // can apply the §5.4.1 up-to-date restriction.
  const Index last_index = log_.last_index();
  const Term last_term = log_.last_term();
  for (NodeId p : peers_) {
    send(p, RequestVoteArgs{.term = current_term_,
                            .candidate_id = id_,
                            .last_log_index = last_index,
                            .last_log_term = last_term});
  }

  // A single-node cluster (or any cluster where self is already a majority) wins
  // immediately.
  if (votes_granted_.size() >= majority()) {
    become_leader();
  }
}

// ── Replication (leader side) ─────────────────────────────────────────────────

void Node::replicate_to_all() {
  RAFT_ASSERT(role_ == Role::Leader, "only a leader replicates");
  for (NodeId p : peers_) {
    send_append_entries(p);
  }
}

void Node::send_append_entries(NodeId peer) {
  // Send everything the peer is missing, starting at next_index_[peer]. The entry
  // just before it (prev) is the consistency anchor the follower checks (§5.3).
  const Index next = next_index_[peer];
  const Index prev_index = next - 1;
  const Term prev_term = log_.term_at(prev_index);  // term_at(0) == kNoTerm
  std::vector<LogEntry> entries = log_.entries_after(prev_index);
  send(peer, AppendEntriesArgs{.term = current_term_,
                               .leader_id = id_,
                               .prev_log_index = prev_index,
                               .prev_log_term = prev_term,
                               .entries = std::move(entries),
                               .leader_commit = commit_index_});
}

bool Node::maybe_advance_commit() {
  RAFT_ASSERT(role_ == Role::Leader, "only a leader advances commit by majority");

  // Find the highest index N > commit_index_ that a majority has replicated AND
  // that belongs to OUR current term. The current-term condition (§5.4.2) is the
  // safety rule preventing the Figure-8 data-loss scenario: a leader must never
  // declare an inherited older-term entry committed on the basis of replica count
  // alone. Older entries commit indirectly, once an N above them commits.
  for (Index n = log_.last_index(); n > commit_index_; --n) {
    if (log_.term_at(n) != current_term_) {
      continue;
    }
    std::size_t replicas = 1;  // self always holds entry n (n <= last_index)
    for (NodeId p : peers_) {
      if (match_index_[p] >= n) {
        ++replicas;
      }
    }
    if (replicas >= majority()) {
      commit_index_ = n;
      return true;
    }
  }
  return false;
}

void Node::apply_committed() {
  // Hand newly committed entries to the state machine, in order. Idempotent and
  // cheap — safe to call after every input.
  while (last_applied_ < commit_index_) {
    ++last_applied_;
    applied_.push_back(log_.at(last_applied_));
  }
}

// ── Client proposals ──────────────────────────────────────────────────────────

std::optional<Index> Node::propose(std::string command) {
  if (role_ != Role::Leader) {
    return std::nullopt;  // only the leader accepts writes
  }
  const Index index = log_.append(current_term_, std::move(command));
  persist_pending_ = true;       // the log changed
  replicate_to_all();            // eagerly push to followers
  (void)maybe_advance_commit();  // commits immediately in a single-node cluster
  apply_committed();
  return index;
}

// ── Receiving messages ────────────────────────────────────────────────────────

bool Node::step_down_if_higher_term(Term term) {
  if (term > current_term_) {
    become_follower(term);
    return true;
  }
  return false;
}

void Node::receive(const Message& m) {
  // §5.1, applies to EVERY incoming RPC and reply: if the sender's term exceeds
  // ours, we are stale — adopt the term and revert to follower before doing
  // anything else. Every payload type carries a `.term`, so this is uniform.
  std::visit(
      [&](const auto& body) {
        using T = std::decay_t<decltype(body)>;
        step_down_if_higher_term(body.term);

        if constexpr (std::is_same_v<T, RequestVoteArgs>) {
          handle_request_vote(m, body);
        } else if constexpr (std::is_same_v<T, RequestVoteReply>) {
          handle_request_vote_reply(m, body);
        } else if constexpr (std::is_same_v<T, AppendEntriesArgs>) {
          handle_append_entries(m, body);
        } else if constexpr (std::is_same_v<T, AppendEntriesReply>) {
          handle_append_entries_reply(m, body);
        }
      },
      m.payload);

  apply_committed();
}

void Node::handle_request_vote(const Message& m, const RequestVoteArgs& a) {
  bool grant = false;

  // a.term < current_term_ falls through as a rejection (stale candidate). When
  // a.term == current_term_, we may grant if we haven't voted for someone else
  // and the candidate's log is at least as up-to-date as ours (§5.4.1).
  if (a.term == current_term_) {
    const bool can_vote =
        !voted_for_.has_value() || voted_for_.value() == a.candidate_id;
    const bool log_ok = candidate_log_is_up_to_date(
        a.last_log_term, a.last_log_index, log_.last_term(), log_.last_index());
    if (can_vote && log_ok) {
      grant = true;
      voted_for_ = a.candidate_id;
      persist_pending_ = true;  // the vote is durable — persist before replying
      reset_election_timer();   // we acknowledged a viable candidate this term
    }
  }

  send(m.from, RequestVoteReply{.term = current_term_, .vote_granted = grant});
}

void Node::handle_request_vote_reply(const Message& m, const RequestVoteReply& r) {
  // Ignore stale replies and replies that arrive when we're no longer canvassing.
  if (role_ != Role::Candidate || r.term != current_term_) {
    return;
  }
  if (r.vote_granted) {
    votes_granted_.insert(m.from);  // a set => duplicates can't inflate the count
    if (votes_granted_.size() >= majority()) {
      become_leader();
    }
  }
}

void Node::handle_append_entries(const Message& m, const AppendEntriesArgs& a) {
  // Reject a leader from an older term; tell it our term so it steps down.
  if (a.term < current_term_) {
    send(m.from, AppendEntriesReply{.term = current_term_, .success = false});
    return;
  }

  // Here a.term == current_term_ (a higher term was already adopted in receive()).
  // Two leaders in the same term is an Election Safety violation — assert it
  // rather than silently coping.
  RAFT_ASSERT(role_ != Role::Leader,
              "Election Safety violated: another leader in our own term");

  // A legitimate current-term leader exists: (re)become follower and treat this
  // as hearing from the leader, so we don't start a rival election.
  role_ = Role::Follower;
  reset_election_timer();

  // Log consistency check (§5.3): we must already hold prev_log_{index,term}.
  if (!log_.matches(a.prev_log_index, a.prev_log_term)) {
    send(m.from, AppendEntriesReply{.term = current_term_, .success = false});
    return;
  }

  // Reconcile the entries (safe against duplication / reordering — see Log).
  if (!a.entries.empty()) {
    log_.append_from_leader(a.prev_log_index, a.entries);
    persist_pending_ = true;  // the log changed — persist before acking
  }

  // Advance our commit index toward the leader's, but never past what we hold.
  if (a.leader_commit > commit_index_) {
    commit_index_ = std::min(a.leader_commit, log_.last_index());
  }

  const Index match = a.prev_log_index + static_cast<Index>(a.entries.size());
  send(m.from, AppendEntriesReply{.term = current_term_, .success = true, .match_index = match});
}

void Node::handle_append_entries_reply(const Message& m, const AppendEntriesReply& r) {
  // Only the current leader acts on these. (A higher-term reply already made us a
  // follower in receive(); a lower-term reply is stale.)
  if (role_ != Role::Leader || r.term != current_term_) {
    return;
  }
  const NodeId peer = m.from;

  if (r.success) {
    // Advance match/next. Use max so a duplicated or reordered older reply can
    // never pull matchIndex backwards.
    match_index_[peer] = std::max(match_index_[peer], r.match_index);
    next_index_[peer] = match_index_[peer] + 1;
    if (maybe_advance_commit()) {
      // Tell followers about the new commit point promptly (don't wait for the
      // next heartbeat tick).
      replicate_to_all();
    }
  } else {
    // Consistency check failed: back off one step and retry from earlier. (A
    // smarter conflict-hint backoff can use the reply's conflict_* fields later.)
    if (next_index_[peer] > 1) {
      --next_index_[peer];
    }
    send_append_entries(peer);
  }
}

// ── Plumbing ──────────────────────────────────────────────────────────────────

void Node::send(NodeId to, MessagePayload payload) {
  outbox_.push_back(Message{.from = id_, .to = to, .payload = std::move(payload)});
}

std::vector<Message> Node::take_outbox() {
  return std::exchange(outbox_, {});
}

std::vector<LogEntry> Node::take_applied() {
  return std::exchange(applied_, {});
}

PersistentState Node::persistent_state() const {
  return PersistentState{.current_term = current_term_,
                         .voted_for = voted_for_,
                         .log = log_.entries_after(kNoIndex)};
}

}  // namespace raft
