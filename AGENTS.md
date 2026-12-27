# aorta-vsr — agent & contributor guide

`CLAUDE.md` points to this file.

`aorta-vsr` is the standalone **Multi-VSR+** consensus and replication substrate for **aorta** (a high-performance, drop-in Redis/Valkey/DragonflyDB replacement written in Blood `0.0.25+`).

## Design architecture

See [docs/adr/0001-multi-vsr-plus.md](docs/adr/0001-multi-vsr-plus.md).

Core components under `src/`:
- `types.blood` — IDs, message types, effects, commit modes (`QuorumRam`, `QuorumDurable`), and errors.
- `ring.blood` — fixed-size power-of-two bounded prepare ring buffer (Never-OOM, fail-closed on full).
- `dkt.blood` — bounded Dirty Key Tracker for non-blocking reads/writes on non-dirty keys while batches are in flight.
- `router.blood` — single authoritative Redis 16,384 CRC16 hash-slot resolver (`{hashtag}` aware), mapping slots to `G` consensus groups decoupled from `N` execution cores.
- `replica.blood` — pure deterministic Multi-VSR+ state machine (pipelined out-of-order `Prepare`, NACK repair, Omni-Paxos quorum-connected view selection, PAR/CTRL corruption healing, monotonic leader leases, RF=1 zero-network fast path).
- `multi.blood` — `MultiVsr` multi-group coordinator routing 16,384 slots across `G` independent VSR+ groups.
- `wire.blood` — compact little-endian binary wire codec (version-gated, length-capped, fail-closed on unknown tags).
- `wal.blood` — checksummed hash-chained WAL over `std.sys.Fs` (`write_at`/`read_at`/`SyncMode.Ordered`), distinguishing torn tails from committed-slot bitrot (PAR).
- `sim.blood` — VOPR-style deterministic cluster simulator (packet drop/reorder/duplicate, clean & asymmetric partitions, leader kills, disk bitrot injection, linearizability & convergence oracle).

## Non-negotiable invariants

1. **Cluster-mode (RF>1) by default, RF=1 as zero-overhead fast path.** Every consensus feature is verified at RF=3 and RF=5 (never RF=1 only).
2. **Never OOM — bounded by design.** Ring buffers, DKT tables, view-change tables, and wire frames carry explicit fixed caps and fail closed rather than growing without bound.
3. **Zero I/O in the consensus core.** `Replica` and `MultiVsr` are pure deterministic state machines (`step(event) -> effects`) so production (`io_uring`/`Poll` + `Fs`) and VOPR simulation execute the exact same code.
4. **One shared routing authority.** `router.blood` is the single resolver for `key -> slot -> group -> preferred primary` and `slot -> core`. Never re-derive slot/group mapping elsewhere.
5. **PAR/CTRL storage-fault discipline.** Never truncate committed slots on checksum mismatch; mark `Corrupted`, stop leading/serving stale leases, and heal from healthy quorum peers.
6. **Leader-lease linearizability.** A newly elected primary never serves 0-RTT lease reads until the previous view's maximum lease window has elapsed, and steps down/refuses reads immediately on view-change or partition silence.
7. **Deterministic replica execution.** Every replicated op carries leader-minted `leader_ts_ms` so TTL/expiry and conditional RMW evaluate identically across all replicas.

## Workflow (Blood 0.0.25+)

- **Inner loop:** `blood test` (or `blood test -k <name>` / `blood test --seeds 0:32`).
- **Finish gate:** `blood check && blood lint && blood test --seeds 0:16` (and `blood bench` for hot-path changes).
- **Commits:** Conventional Commits (`feat(vsr): ...`, `fix(wal): ...`, `test(sim): ...`), no emoji, no AI co-author trailers.
