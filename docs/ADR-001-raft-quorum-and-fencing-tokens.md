# ADR-001: Raft Quorum Replication & Monotonic Fencing Tokens

- **Status:** Accepted
- **Date:** 2026-12-19

## Context
Distributed leases alone cannot guarantee mutual exclusion against stop-the-world GC pauses or asymmetric network partitions: a former lease holder may pause, lose its lease, wake up, and issue a stale write that overwrites the new leader's committed state (the classic zombie-writer bug described by Martin Kleppmann).

## Decision
1. **Raft Majority Quorum + CRC32 WAL:** Leader elections and log replication enforce term monotonicity, log-matching checks, and majority-quorum commits. Minority partitions cannot advance `commitIndex`.
2. **Torn-Tail WAL Recovery:** Every WAL record stores `[length][CRC32-IEEE][index][term][payload]`. On crash restart, `Replay()` detects partial writes or single-bit flips, truncates to the last valid offset, and returns `ErrCorruptTail`.
3. **Monotonic Fencing Tokens on Storage Writes:** Every lease acquisition issues a strictly increasing `fence_token`. The KV layer rejects any write where `fence_token < highWatermark[key]` with `409 Conflict` (`ErrStaleFenceToken`).

## Consequences
- **Pros:** Strong linearizable safety against split-brain leaders and paused clients; deterministic partition simulation validates safety invariants in CI.
- **Cons:** Storage layer must participate in fence-token validation. `SimulatedNetwork` is used for single-process demos and deterministic chaos tests; a production multi-host deployment plugs a gRPC/mTLS `Transport` behind the same interface.
