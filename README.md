# raft-kv-lease-coordinator

[![CI](https://github.com/alabahri/raft-kv-lease-coordinator/actions/workflows/ci.yml/badge.svg)](https://github.com/alabahri/raft-kv-lease-coordinator/actions/workflows/ci.yml)
![Go 1.23](https://img.shields.io/badge/Go-1.23-00ADD8?style=flat-square&logo=go&logoColor=white)
![Zero Dependencies](https://img.shields.io/badge/dependencies-zero%20external-2E7D32?style=flat-square)
![License MIT](https://img.shields.io/badge/license-MIT-blue?style=flat-square)

Zero-dependency **Go 1.23** distributed coordination service implementing a **Raft majority-quorum consensus core**, **CRC32-checksummed Write-Ahead Log (WAL)** with torn-tail crash recovery, **distributed leases with monotonic fencing tokens** (preventing zombie-leader stale writes), **SSE watch streams**, and deterministic **network-partition split-brain chaos tests**.

---

## Architecture

```mermaid
flowchart LR
    C[Client / Service] -->|Acquire / Renew / Release| API[HTTP + SSE API]
    C -->|PUT /v1/kv/key + X-Fence-Token| API
    API --> LM[Lease Manager & Fenced KV]
    LM -->|Emit lease.* / kv.put| WH[WatchHub SSE Stream]
    LM --> RAFT[Raft Consensus Core]
    RAFT <-->|RequestVote / AppendEntries| TR[Partitionable Transport]
    RAFT --> WAL[(CRC32-IEEE Binary WAL)]
    WAL -.->|Torn-Tail Recovery & Compaction| RAFT
```

## Key Engineering Highlights

- **Split-Brain & Partition Safety:** 5-node chaos test isolates the old leader + minority (`2/5`), asserts `ErrNoQuorum`, elects a new leader in the majority (`3/5`) with a higher term, commits new entries, heals the partition, and verifies the stale leader steps down and all 5 state machines converge identically.
- **Zombie-Writer Protection (Fencing Tokens):** Every lease acquisition issues a strictly monotonic `fence_token`. Storage writes (`PUT /v1/kv/{key}`) validate `fence_token >= highWatermark[key]` and reject stale writers with `409 Conflict` (`ErrStaleFenceToken`).
- **Crash-Safe CRC32 WAL:** Length-prefixed binary records (`[len][CRC32-IEEE][index][term][payload]`). `Replay()` detects both torn power-loss tails and single-bit flips, truncating safely back to the last intact offset. Supports atomic snapshot compaction via write-fsync-rename.
- **Zero-Allocation Hot Paths:** `LeaseAcquireRenew` and `PutFenced` execute with **`0 B/op`, `0 allocs/op`**.
- **Real-Time Watch Streams:** Non-blocking SSE fan-out (`GET /v1/watch`) drops slow consumers instead of stalling lease or consensus locks.

---

## Verified Benchmarks

Captured inside `golang:1.23-alpine` (`linux/amd64`, `Intel(R) Core(TM) i7-10750H CPU @ 2.60GHz`):

```text
BenchmarkWALAppend-12          1000000   1154 ns/op    167 B/op   1 allocs/op
BenchmarkLeaseAcquireRenew-12  7662242    162.8 ns/op    0 B/op   0 allocs/op
BenchmarkFencedPut-12         16056402     74.83 ns/op   0 B/op   0 allocs/op
```

Test suite: `go vet ./...` clean, **8/8 tests PASS** across `internal/wal`, `internal/raft`, `internal/lease`, and `internal/api`. Static binary: `7.8 MB`.

---

## HTTP API Reference

| Method & Path | Purpose |
|---|---|
| `POST /v1/leases/acquire` | Acquire exclusive lease; returns monotonically increasing `fence_token` (`409` if held). |
| `POST /v1/leases/renew` | Extend active lease TTL matching holder and token. |
| `POST /v1/leases/release` | Relinquish active lease cleanly. |
| `PUT /v1/kv/{key}` | Fenced KV write (`X-Fence-Token` header or body). Rejects stale tokens with `409 Conflict`. |
| `GET /v1/kv/{key}` | Read current value and highest applied fencing token. |
| `GET /v1/watch` | Server-Sent Events stream of `lease.*` and `kv.put` events. |
| `GET /v1/cluster/status` | Live Raft role, term, commit index, and log length for each node. |
| `GET /metrics` | Prometheus counters (`coordinator_leases_acquired_total`, `coordinator_stale_fence_rejections_total`, `coordinator_kv_puts_total`). |

---

## Quickstart

```bash
go vet ./...
go test -v -count=1 ./...
go test -bench=. -benchmem ./internal/wal ./internal/lease
go run ./cmd/coordinator
```

## Design Decisions

See [ADR-001: Raft Quorum Replication & Monotonic Fencing Tokens](docs/ADR-001-raft-quorum-and-fencing-tokens.md).

## License

MIT — Copyright (c) 2026 Ala Bahri.
