# ADR 0001 — Multi-VSR+ consensus and replication engine for aorta

Status: Accepted (2026-12-27)

## Context

`aorta` is a clean-room, drop-in Redis/Valkey/DragonflyDB replacement written in Blood (`0.0.25+`) that defaults to HA multi-node operation (RF=3) while supporting single-node (RF=1) as a zero-overhead special case.

Because drop-in Redis/Valkey clients (`redis-cli`, `ioredis`, `go-redis`, `valkey-glide`, `lettuce`) speak RESP over a single TCP connection to one server, client-broadcast 1-RTT consensus protocols (CURP, Jetpack, Skyros, EPaxos client fan-out) cannot be used without breaking drop-in compatibility. Any synchronous replicated write behind RESP pays `1 client RTT + 1 intra-cluster RTT`.

Beating classic Raft (2014) therefore depends on five concrete properties:
1. **Pipelined, out-of-order log receipt & NACK repair** (no sequential `AppendEntries` pipeline stall on a single dropped packet).
2. **Deterministic view changes + partial-connectivity liveness** (no randomized split-vote storms; no asymmetric-partition livelock).
3. **Storage-fault resilience (PAR/CTRL)** (bitrot in a committed WAL slot heals from peers instead of truncating committed history).
4. **Non-blocking execution for unrelated keys** (Dirty Key Tracker + 0-RTT monotonic leader-lease reads).
5. **Bounded memory & decoupled multi-group sharding** (fixed ring capacity, `G` consensus groups decoupled from `N` CPU cores over Redis's 16,384 CRC16 hash-slots).

## Decision

Build `aorta-vsr` as a standalone, pure-step, zero-I/O Blood library implementing **Multi-VSR+**:

1. **Core state machine (`Replica`) — TigerBeetle-style Viewstamped Replication:**
   - Monotonic `view: u64` and `op: u64` (1-indexed; `0` = empty).
   - Fixed-size power-of-two `PrepareRing` storing hash-chained entries (`checksum = crc32c(header || parent_checksum || payload)`).
   - 64-bit `prepare_ok_mask` bitmasks for zero-allocation quorum tracking (`popcount(mask) >= n / 2 + 1`).
   - Out-of-order `Prepare` buffering on backups with immediate `RequestPrepare` NACK repair for gaps.
   - Two explicit commit modes:
     - `CommitMode.QuorumRam` (default): counts replica ack once `Prepare` is verified and buffered in replica memory (survives single-node crash with zero lost acked writes; WAL flushes asynchronously).
     - `CommitMode.QuorumDurable`: counts replica ack only after `WalWritten` confirms `SyncMode.Ordered` (`fdatasync`) durability on that replica.
   - Single-node fast path (`cluster_size == 1`): commits immediately with zero network messages.
   - Every proposed entry carries leader-minted `leader_ts_ms: u64` so TTL/expiry and conditional RMW apply deterministically on every replica.

2. **Omni-Paxos quorum-connected view selection (EuroSys '23):**
   - Each replica maintains `peer_alive_mask: u64` from recent peer traffic and exchanges it in `Heartbeat` and `StartViewChange` messages.
   - On view change, `select_next_view` advances from `view + 1` and skips candidate primaries known (by majority observation) to lack quorum connectivity, breaking asymmetric-partition livelocks (`0↔1, 1↔2, 0↮2`) while preserving deterministic primary mapping (`primary(v) = v % n`) and standard 2-phase VSR safety (`StartViewChange` -> `DoViewChange` -> `StartView`).
   - Winning log rule on `DoViewChange`: highest `log_view`, tie-break highest `op`, then highest `commit_op`, preserving every committed entry by quorum intersection.

3. **PAR/CTRL storage-fault healing (FAST '18 / OSDI '20):**
   - `Wal` writes versioned, double-CRC32C (header + payload) hash-chained frames via `std.sys.Fs` (`write_at`, `read_at`, `sync`).
   - Recovery distinguishes an incomplete **torn tail** at EOF (safely truncated to the last valid frame) from a **corrupted committed/interior slot** (marked `SlotState.Corrupted`, never truncated).
   - A replica with a corrupted slot marks itself `Status.Recovering`, refuses to lead or grant lease reads, and requests the missing slot via `RequestPrepare`. Once a peer supplies a frame matching the hash chain, the replica rewrites the slot and resumes.

4. **Non-blocking per-key Dirty Key Tracker (`DirtyKeyTracker`) + Leader Leases:**
   - Bounded open-addressed table mapping `key_hash -> max_dirty_op` for uncommitted in-flight writes.
   - Primary read gate: if `now_ms < lease_valid_until_ms` AND `dkt.dirty_op(key_hash) <= commit_op`, serve in **0 RTT**; if dirty, fence only on that key's `dirty_op`.
   - Safety across failover: on `StartView`, the new primary sets `lease_not_before_ms = now_ms + lease_duration_ms`, guaranteeing no overlap with any deposed primary's lease window.

5. **Single authoritative Redis Cluster 16,384-slot router (`ClusterRouter`):**
   - Exact Redis CRC16-CCITT with `{hashtag}` extraction.
   - Maps `slot (0..16384) -> GroupId (0..G)` and `slot -> CoreId (0..N)` via one pure resolver, decoupling consensus group count `G` from execution core count `N` (`G >= nodes` for leader spread, `G` small enough to preserve deep proposal batching).

6. **Binary wire codec (`wire.blood`):**
   - Little-endian fixed header (`magic = "AVSR"`, `version = 1`, `msg_type`, `group_id`, `payload_len`) + payload.
   - Fail-closed on bad magic, unsupported version, unknown message tag, truncated buffer, or frame exceeding `MAX_FRAME_BYTES`.

## Memory bounds (Never-OOM audit)

Every state-accreting structure has an explicit hard bound:

| Structure | Growth axis | Bound mechanism |
|---|---|---|
| `PrepareRing` | In-flight ops | Fixed power-of-two capacity (`ring_cap`); `propose` fails closed with `ProposeError.RingFull`. |
| `DirtyKeyTracker` | Uncommitted keys | Fixed power-of-two table (`cap`); insert fails closed when load reaches cap (`ProposeError.DirtyTableFull`). |
| `ViewChangeTracker` | Peer votes / DVC entries | Fixed arrays/vecs capped by `cluster_size <= 64` and `ring_cap`. |
| `wire` decoder | Untrusted network frames | Hard `MAX_FRAME_BYTES` (4 MiB) + `MAX_BATCH_ENTRIES` checked before any allocation. |
| `Wal` recovery | Disk log size | Streaming bounded frame decode rejecting any frame > `MAX_FRAME_BYTES`. |
| `MultiVsr` groups | Configured topology | Fixed `num_groups` set at init; zero dynamic group creation on request path. |

## Verification strategy

- **VOPR deterministic simulator (`sim.blood` + `sim_tests.blood`):** seeded simulation over 1, 3, and 5 replicas with packet loss, reordering, duplication, symmetric partitions, asymmetric partitions (`0↔1, 1↔2, 0↮2`), primary crashes mid-write, leader-lease linearizability checks, and committed-slot bitrot repair.
- **`std.sim.Disk` crash-cut sweep (`wal_tests.blood`):** runs `std.sim.sim_fs_cut_sweep` over `Wal` appends and recovery to verify every crash cut recovers cleanly without corruption.
- **Hot-path benchmarks (`bench.blood`):** `blood bench` covers CRC16 routing, DKT lookup/mark, wire encode/decode, and single/multi-group VSR+ propose-to-commit throughput.
