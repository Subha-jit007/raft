# raft — a deterministic, production-grade Raft consensus engine in C++20

A correct Raft implementation built around a **pure, deterministic core** (no I/O,
threads, clocks, or randomness inside the algorithm), plus a **deterministic
fault-injection simulator** that replays any failure scenario from a single RNG
seed — in the style of FoundationDB and TigerBeetle.

## Layout

```
include/raft/      public headers for the pure Raft core
src/               raft_core implementation (the algorithm — deterministic)
tests/             unit tests (doctest) + (later) the simulation suite
CMakeLists.txt     build: C++20, sanitizers, warnings
```

## Building (inside WSL2 / Ubuntu)

The source lives on the Windows drive (`/mnt/e/Projects/raft` from WSL) so you can
edit it with Windows tools. **The build directory, however, must live on the native
Linux filesystem** (e.g. `~/raft-build`): CMake performs permission/metadata
operations that the `/mnt/e` (DrvFs) mount rejects with `EPERM`. Source on
`/mnt/e`, build on `~` — best of both.

```bash
# Configure (first run clones the doctest test framework -> needs network + git).
# We force clang explicitly and treat warnings as errors.
CC=clang CXX=clang++ cmake -S /mnt/e/Projects/raft -B ~/raft-build -G Ninja

# Build everything
cmake --build ~/raft-build

# Run the test suite
ctest --test-dir ~/raft-build --output-on-failure
```

### Paranoid build (sanitizers on)

Catches memory errors (ASan) and undefined behaviour (UBSan). We do **not** need
ThreadSanitizer because the core and simulator are single-threaded by design.

```bash
CC=clang CXX=clang++ cmake -S /mnt/e/Projects/raft -B ~/raft-build-san -G Ninja \
    -DRAFT_ASAN=ON -DRAFT_UBSAN=ON
cmake --build ~/raft-build-san
ctest --test-dir ~/raft-build-san --output-on-failure
```

## Status

- [x] Rung 1 — walking skeleton: build system, core types, election-restriction
      rule (§5.4.1), first passing tests.
- [x] Rung 2 — the replicated log: append, log-matching consistency check,
      conflict truncation, and the stale/duplicate/out-of-order safety guard.
- [x] Rung 3 — leader election: terms, roles, votedFor, randomized (seeded)
      election timeouts, RequestVote with the §5.4.1 restriction, vote counting,
      step-down on higher term, and the inputs-in/effects-out Node design.
- [x] Rung 4 — log replication + commit: propose, per-peer nextIndex/matchIndex,
      nextIndex backoff on rejection, majority commit with the §5.4.2 current-term
      guard (Figure-8), and applying committed entries in order.
- [x] Rung 5 — persistence + crash recovery: durable PersistentState exposed by
      the Node, Storage interface (InMemoryStorage with crash semantics +
      FileStorage with fsync/atomic-rename), restoring constructor, and the
      persist-before-reply ordering rule (tested both ways).
- [ ] Rung 6 — deterministic simulator (network faults, crashes, partitions).
- [ ] Rung 7 — linearizability + safety-invariant checking under chaos.
- [ ] Rung 8 — snapshotting / log compaction.
- [ ] Rung 9 — cluster membership changes.
```
