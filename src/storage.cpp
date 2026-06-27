#include "raft/storage.hpp"

#include <unistd.h>  // ::fsync, ::fileno

#include <cstdint>
#include <cstdio>

#include "raft/assert.hpp"

namespace raft {

namespace {

// Minimal fixed-layout (native-endian) serialization helpers. Native endianness
// is fine: the file is only ever read back on the same machine that wrote it.
template <class T>
void write_pod(std::FILE* f, const T& value) {
  RAFT_ASSERT(std::fwrite(&value, sizeof(T), 1, f) == 1, "FileStorage: write failed");
}

template <class T>
T read_pod(std::FILE* f) {
  T value{};
  RAFT_ASSERT(std::fread(&value, sizeof(T), 1, f) == 1, "FileStorage: short read");
  return value;
}

}  // namespace

FileStorage::FileStorage(std::filesystem::path path)
    : path_(std::move(path)), tmp_path_(path_) {
  tmp_path_ += ".tmp";
}

void FileStorage::save(const PersistentState& state) {
  staged_ = state;
  staged_dirty_ = true;
}

void FileStorage::sync() {
  if (!staged_dirty_) {
    return;
  }

  // Write the full state to the temp file.
  std::FILE* f = std::fopen(tmp_path_.string().c_str(), "wb");
  RAFT_ASSERT(f != nullptr, "FileStorage: cannot open temp file for writing");

  write_pod<std::uint64_t>(f, staged_.current_term);
  const std::uint8_t has_vote = staged_.voted_for.has_value() ? 1U : 0U;
  write_pod<std::uint8_t>(f, has_vote);
  write_pod<std::uint32_t>(f, has_vote ? staged_.voted_for.value() : 0U);

  write_pod<std::uint64_t>(f, static_cast<std::uint64_t>(staged_.log.size()));
  for (const auto& e : staged_.log) {
    write_pod<std::uint64_t>(f, e.term);
    write_pod<std::uint64_t>(f, e.index);
    write_pod<std::uint64_t>(f, static_cast<std::uint64_t>(e.command.size()));
    if (!e.command.empty()) {
      RAFT_ASSERT(std::fwrite(e.command.data(), 1, e.command.size(), f) == e.command.size(),
                  "FileStorage: command write failed");
    }
  }

  // Durability: flush libc buffers, then fsync the file descriptor, THEN swap it
  // into place atomically. The rename is the commit point.
  RAFT_ASSERT(std::fflush(f) == 0, "FileStorage: fflush failed");
  RAFT_ASSERT(::fsync(::fileno(f)) == 0, "FileStorage: fsync failed");
  RAFT_ASSERT(std::fclose(f) == 0, "FileStorage: fclose failed");
  std::filesystem::rename(tmp_path_, path_);

  staged_dirty_ = false;
}

PersistentState FileStorage::load() const {
  if (!std::filesystem::exists(path_)) {
    return PersistentState{};  // nothing persisted yet
  }

  std::FILE* f = std::fopen(path_.string().c_str(), "rb");
  RAFT_ASSERT(f != nullptr, "FileStorage: cannot open file for reading");

  PersistentState s;
  s.current_term = read_pod<std::uint64_t>(f);
  const auto has_vote = read_pod<std::uint8_t>(f);
  const auto vote = read_pod<std::uint32_t>(f);
  if (has_vote != 0U) {
    s.voted_for = vote;
  }

  const auto count = read_pod<std::uint64_t>(f);
  s.log.reserve(count);
  for (std::uint64_t i = 0; i < count; ++i) {
    LogEntry e;
    e.term = read_pod<std::uint64_t>(f);
    e.index = read_pod<std::uint64_t>(f);
    const auto len = read_pod<std::uint64_t>(f);
    e.command.resize(len);
    if (len > 0) {
      RAFT_ASSERT(std::fread(e.command.data(), 1, len, f) == len,
                  "FileStorage: command short read");
    }
    s.log.push_back(std::move(e));
  }

  std::fclose(f);
  return s;
}

}  // namespace raft
