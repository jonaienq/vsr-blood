# ADR 0001 — Multi-VSR+ consensus and replication engine (`vsr-blood`)

Status: Accepted

## Context

`vsr-blood` (Blood package `vsr`) provides a high-availability multi-node (RF=3 default, RF=1 zero-overhead fast path) consensus and replication substrate in Blood (`0.0.25+`) for single-connection client-server systems such as drop-in Redis/Valkey/DragonflyDB engines (for example `aorta`).

Drop-in Redis/Valkey clients (`redis-cli`, `ioredis`, `go-redis`, `valkey-glide`, `lettuce`) speak RESP over a single TCP connection to one server, so every synchronous replicated write pays `1 client RTT + 1 intra-cluster RTT`. Performance and resilience therefore hinge on:

1. **Pipelined out-of-order log receipt and NACK repair** — a dropped packet never stalls subsequent entries.
2. **Deterministic view changes, proactive abdication, and partial-connectivity liveness** — zero split-vote storms, clean failover under asymmetric send-only or partial partitions, and exponential backoff on stalled elections.
3. **Formal VSR safety and crash-reboot recovery** — persisted `disk_view` floors, state transfer (`GetState`/`NewState`), checkpoint compaction and sync without premature view jumps, and at-most-once client sessions across view changes.
4. **Storage-fault resilience (PAR/CTRL)** — bitrot in a committed WAL slot heals from healthy peers instead of truncating committed history.
5. **Non-blocking execution for unrelated keys** — Dirty Key Tracker plus 0-RTT monotonic leader-lease reads.
6. **Bounded memory and decoupled multi-group sharding** — fixed-capacity structures and `G` consensus groups decoupled from `N` CPU cores over Redis's 16,384 CRC16 hash-slots.

## Decision

Implement `vsr-blood` (Blood package `vsr`) as a standalone, pure-step, zero-I/O Blood library providing **Multi-VSR+**:

1. **Core state machine (`Replica`) — Viewstamped Replication with formal safety guards:**
   - Monotonic `view: u64`, `disk_view: u64`, `log_view: u64`, `op: u64`, `commit_op: u64`, and `checkpoint_op: u64`.
   - Fixed-size power-of-two `PrepareRing` storing hash-chained `LogEntry` records (`compute_entry_checksum` combines CRC32C and WyHash over header fields, `parent_checksum`, `client_id`, `client_req_id`, and `payload`).
   - 64-bit `prepare_ok_mask` bitmasks for zero-allocation quorum counting (`std.u64.popcount(mask) >= quorum_size(cluster_size)`), ensuring duplicate `PrepareOk` messages from the same replica never double-count.
   - Out-of-order `Prepare` buffering on backups with immediate `RequestPrepare` NACK repair and contiguous prefix commit.
   - Dual commit modes:
     - `CommitMode.QuorumRam` (default): counts a replica's ack once the verified `Prepare` is buffered in RAM while WAL flushes asynchronously.
     - `CommitMode.QuorumDurable`: counts a replica's ack only after `on_wal_written` confirms `SyncMode.Ordered` durability.
   - Single-node fast path (`cluster_size == 1`): commits in 0 network messages.
   - Deterministic `leader_ts_ms: u64` on every entry so TTL expiry and conditional RMW apply identically on all replicas.
   - Proactive primary abdication: a primary without quorum contact (`PrepareOk`/`HeartbeatOk`) for `2 * election_timeout_ms` stops sending `Commit` heartbeats and enters `ViewChange`, enabling failover under asymmetric send-only primary partitions without churning on transient packet loss.
   - PreVote disruption guard and runaway-view rejoin (`voted_view` + `maybe_rejoin_live_view`): isolated minority replicas cannot disrupt a healthy primary with live quorum contact and cleanly rejoin on partition heal.
   - Exponential view-change backoff (`election_timeout_ms << vc_backoff_shift`, capped at `MAX_VC_BACKOFF_SHIFT = 3`), reset to `0` on entering `Normal`.

2. **Formal VSR safety guarantees (Vanlightly TLA+ v2 invariants):**
   - `GetState` never truncates local uncommitted entries or advances `view`/`log_view`; `NewState` applies suffixes atomically and requires strict `(op, commit_op)` progress in the same view.
   - `StartView` never rolls back a `Normal` replica in the same view and always emits `PrepareOk` for `(msg.commit_op + 1)..=r.op` using the message's `commit_op` so already-committed backup entries still unblock a lagging new primary.
   - `Effect.PersistView` is emitted before sending `DoViewChange` or `StartView`; VSR §4.3 volatile crash-reboot recovery (`Replica.recover` -> `Recovery`/`RecoveryResponse`) enforces `view >= disk_view`.
   - `take_checkpoint` anchors `checkpoint_checksum` to the committed entry's chain checksum and compacts `PrepareRing` through `checkpoint_op`; `install_checkpoint` transfers state without jumping `view`/`log_view` and rejects `StartView`/`NewState` below `checkpoint_view`.

3. **Bounded VSR §4.1 client session table (`ClientTable`):**
   - Tracks `(client_id, last_req_id, op, state, reply)` across `propose_client`, `Prepare`, `Commit`, `StartView`, `NewState`, and `RecoveryResponse`.
   - Deduplicates in-flight retries (`ProposeOutcome.InFlight`), serves cached replies for committed retries (`ProposeOutcome.CachedReply`), rejects stale request IDs (`ProposeError.StaleRequest`), and preserves at-most-once semantics across view changes.
   - Evicts only the oldest idle committed session when full (never evicts an in-flight session while an empty or committed slot exists).

4. **Omni-Paxos quorum-connected view selection (EuroSys '23):**
   - Replicas exchange live connectivity bitmasks (`alive_mask`) via `Commit`, `HeartbeatOk`, and `StartViewChange`.
   - `select_quorum_connected_view` skips candidate primaries known to be unreachable or lacking quorum connectivity while keeping deterministic `primary_for_view(group_id, view, cluster_size)` mapping.

5. **PAR/CTRL storage-fault healing (FAST '18 / OSDI '20):**
   - `Wal` writes 72-byte header-CRC32C + chained-checksum frames over `std.sys.Fs` (`write_at`, `read_at`, `SyncMode.Ordered`).
   - `Wal.recover` truncates incomplete torn tails at EOF while preserving interior bitrot frames in `corrupted_ops` without truncating subsequent committed entries.
   - `Replica.on_storage_corrupt` marks the slot `SlotState.Corrupted`, transitions to `ReplicaStatus.Recovering` (ignoring `StartView`/`NewState` and refusing writes/leases), and heals in place from healthy peers via `RequestPrepare` + `Effect.RepairPersist`.

6. **Dirty Key Tracker (`DirtyKeyTracker`) and monotonic leader leases:**
   - Bounded open-addressed table mapping `key_hash -> max_dirty_op` for uncommitted writes.
   - `Replica.check_read` returns `ReadGate.Allowed` in 0 RTT when the leader lease is active and the key is clean, or `ReadGate.FenceOnOp { op }` when dirty.
   - On `StartView`, a new primary enforces `lease_not_before_ms = now_ms + lease_ms` to prevent any lease overlap with a deposed primary.

7. **Single authoritative Redis 16,384-slot router (`ClusterRouter` + `MultiVsr`):**
   - Exact Redis CRC16-CCITT with `{hashtag}` extraction mapping `slot -> group_id (0..G)` and `slot -> core_id (0..N)`.
   - `MultiVsr` hosts `G` independent `Replica` groups per node with leaders spread across nodes at view 0.

8. **Binary wire codec (`wire.blood`):**
   - Little-endian 12-byte frame header (`WIRE_MAGIC = "VSRB"`, `WIRE_VERSION = 1`, tag `1..=12`, `group_id`, `payload_len`) covering all 12 `Message` variants (`Prepare`, `PrepareOk`, `Commit`, `HeartbeatOk`, `RequestPrepare`, `StartViewChange`, `DoViewChange`, `StartView`, `GetState`, `NewState`, `Recovery`, `RecoveryResponse`).
   - Fail-closed on bad magic, unsupported version, unknown tag, truncated payload, or frame length exceeding `MAX_FRAME_BYTES`.

## Memory bounds (Never-OOM audit)

Every state-accreting structure enforces a fixed cap:

| Structure | Growth axis | Bound mechanism |
|---|---|---|
| `PrepareRing` | In-flight ops | Fixed power-of-two `ring_cap`; `propose_client` fails closed with `ProposeError.RingFull`. |
| `DirtyKeyTracker` | Uncommitted keys | Fixed power-of-two `dkt_cap` (75% max load); fails closed with `ProposeError.DirtyTableFull`. |
| `ClientTable` | Client sessions | Fixed power-of-two `client_table_cap`; evicts oldest committed session when full. |
| View-change & state transfer | Peer masks & tails | 64-bit peer masks (`MAX_CLUSTER_SIZE = 64`) and `MAX_VIEW_CHANGE_TAIL = 256` entries per message. |
| `wire` decoder | Network frames | `MAX_FRAME_BYTES = 4 MiB` and `MAX_VIEW_CHANGE_TAIL` validated before allocation. |
| `Wal` recovery | Disk frames | Streaming frame decode rejecting any frame above `MAX_FRAME_BYTES`. |
| `MultiVsr` groups | Topology | Fixed `num_groups` allocated at init; zero dynamic group allocation on request paths. |

## Verification

- **Unit & WAL suites (`unit_tests.blood`, `wal_tests.blood`):** CRC16 vectors, 16,384-slot routing, ring bounds, DKT backshift, `ClientTable` eviction, 12-tag wire round-trip and fail-closed rejects, PAR bitrot repair, and exhaustive `std.sim.Disk` crash-cut sweep (`sim_fs_cut_sweep`).
- **Consolidated protocol suite (`protocol_tests.blood`):** 17 targeted regression tests distilled from TigerBeetle `replica_test.zig`, `penberg/vsr-rs`, all 8 `Vanlightly/vsr-tlaplus` paper defects, and `open-rsm/vr` (asymmetric send-only/receive-only partitions, duplicate `PrepareOk`, prefix commit, client dedup across failover, state-transfer guards, `disk_view` recovery floor, checkpoint sync without view jump, `StartView` `PrepareOk` for committed ops, reordered `Prepare` during state transfer, VC exponential backoff, 3/3 corrupt halt, isolated higher-view lockout guard, consecutive failovers).
- **VOPR simulator (`sim.blood`, `sim_tests.blood`):** 9 seeded fault-injection suites continuously verifying `SingleActiveLease`, `CommitNumberMonotonic`, `CommittedPrefixAgreement`, `NoDuplicateClientOps`, `Durability` quorum intersection, `HashChainIntegrity`, and `Convergence` across 1, 3, and 5 replicas.
- **Hot-path benchmarks (`bench.blood`):** 6 `-O3` benchmarks (`bench_dkt_cycle`, `bench_redis_hash_slot`, `bench_client_table_dedup`, `bench_wire_prepare_roundtrip`, `bench_rf1_propose_commit`, `bench_rf3_quorum_ram_commit`).
