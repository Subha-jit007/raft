#pragma once

// ─────────────────────────────────────────────────────────────────────────────
// Durable storage for a node's persistent state (§5.1).
//
// The Node never touches a file — it just exposes its PersistentState and a
// "dirty" flag. The DRIVER persists through this interface, obeying the rule:
//   after a step that changed durable state, save() + sync() BEFORE releasing
//   any outgoing message that depends on it.
//
// The save/sync split mirrors write()/fsync(): save() makes the data visible to a
// clean shutdown, but only sync() makes it survive a crash. That distinction is
// the whole game in crash safety, and the simulator exploits it.
// ─────────────────────────────────────────────────────────────────────────────

#include <filesystem>

#include "raft/types.hpp"

namespace raft {

class Storage {
 public:
  virtual ~Storage() = default;

  // Buffer the durable state (like write() into the page cache).
  virtual void save(const PersistentState& state) = 0;
  // Flush buffered state to stable media (like fsync). After this returns, the
  // most recently saved state will survive a crash.
  virtual void sync() = 0;
  // Load the last durably-synced state — exactly what survives a crash.
  [[nodiscard]] virtual PersistentState load() const = 0;
};

// In-memory storage with explicit crash semantics — the workhorse for the
// deterministic simulator. save() stages a copy; sync() promotes the stage to the
// durable copy; crash() throws away any staged-but-unsynced write (modeling data
// that was written but never fsync'd, and is therefore lost on power failure).
class InMemoryStorage final : public Storage {
 public:
  void save(const PersistentState& state) override {
    staged_ = state;
    staged_dirty_ = true;
  }
  void sync() override {
    if (staged_dirty_) {
      durable_ = staged_;
      staged_dirty_ = false;
    }
  }
  [[nodiscard]] PersistentState load() const override { return durable_; }

  // Simulate a crash: lose any un-synced write; keep the last synced state.
  void crash() {
    staged_ = PersistentState{};
    staged_dirty_ = false;
  }

 private:
  PersistentState durable_{};
  PersistentState staged_{};
  bool staged_dirty_ = false;
};

// Durable file-backed storage. sync() writes the whole state to a temp file,
// fsyncs it, then atomically renames it over the live file — so a crash mid-write
// can never leave a torn/corrupt file (you either see the old state or the new
// one). Simple full-rewrite format: correctness over efficiency.
class FileStorage final : public Storage {
 public:
  explicit FileStorage(std::filesystem::path path);

  void save(const PersistentState& state) override;
  void sync() override;
  [[nodiscard]] PersistentState load() const override;

 private:
  std::filesystem::path path_;
  std::filesystem::path tmp_path_;
  PersistentState staged_{};
  bool staged_dirty_ = false;
};

}  // namespace raft
