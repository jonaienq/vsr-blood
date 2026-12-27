# aorta-vsr — agent & contributor guide

`CLAUDE.md` points to this file.

`aorta-vsr` is the standalone **Multi-VSR+** consensus and replication library for **aorta** (a drop-in Redis/Valkey/DragonflyDB replacement written in Blood `0.0.25+`).

## Architecture

See [docs/adr/0001-multi-vsr-plus.md](docs/adr/0001-multi-vsr-plus.md).

Source layout under `src/`:
- `types.blood` — config, `LogEntry`, 12 protocol `Message` variants, `Effect`s, commit modes (`QuorumRam`, `QuorumDurable`), and errors.
- `client_table.blood` — bounded VSR §4.1 `ClientTable` for at-most-once deduplication and reply caching across retries and view changes.
- `ring.blood` — fixed-size power-of-two `PrepareRing` with compaction and tail/range collection (Never-OOM, fail-closed on full).
- `dkt.blood` — bounded `DirtyKeyTracker` enabling 0-RTT reads on clean keys while writes replicate in flight.
- `router.blood` — single authoritative Redis 16,384 CRC16 hash-slot resolver (`{hashtag}` aware), decoupling `G` consensus groups from `N` execution cores.
- `replica.blood` — pure deterministic Multi-VSR+ state machine (pipelined out-of-order `Prepare`, NACK repair, state transfer, checkpoint compaction/sync, §4.3 volatile crash-reboot recovery with `disk_view` floor, proactive primary abdication, Omni-Paxos quorum-connected view selection, exponential VC backoff, PAR/CTRL corruption healing, monotonic leader leases, RF=1 zero-network fast path).
- `multi.blood` — `MultiVsr` multi-group coordinator routing 16,384 slots across `G` independent `Replica` groups.
- `wire.blood` — little-endian binary wire codec covering all 12 message tags (version-gated, length-capped, fail-closed).
- `wal.blood` — 72-byte-header checksummed hash-chained WAL over `std.sys.Fs` (`write_at`/`read_at`/`SyncMode.Ordered`), separating torn tails from PAR bitrot.
- `sim.blood` — VOPR deterministic cluster simulator with continuous property checks (`SingleActiveLease`, `CommitNumberMonotonic`, `CommittedPrefixAgreement`, `NoDuplicateClientOps`, `Durability`, `HashChainIntegrity`, `Convergence`).
- `unit_tests.blood`, `wal_tests.blood`, `protocol_tests.blood`, `sim_tests.blood`, `bench.blood` — unit tests, `std.sim.Disk` crash-cut sweep, 17 consolidated VSR protocol regression tests, 9 seeded VOPR suites, and 6 benchmarks.

## Non-negotiable invariants

1. **HA multi-node (RF>1) by default, RF=1 as zero-overhead fast path.** Verify every consensus change at RF=3 and RF=5.
2. **Never OOM — bounded by design.** Ring buffers, DKT tables, client tables, view-change tails, and wire frames enforce explicit fixed caps and fail closed.
3. **Zero I/O in the consensus core.** `Replica` and `MultiVsr` are pure deterministic state machines so production I/O loops and VOPR simulation run the same code.
4. **One shared routing authority.** `router.blood` is the sole resolver for `key -> slot -> group -> preferred primary` and `slot -> core`.
5. **Formal VSR safety invariants.** Persist `disk_view` before `DoViewChange`/`StartView`; never truncate log or jump view on `GetState` or `install_checkpoint`; reject stale same-view `NewState` and `StartView` rollbacks; emit `PrepareOk` for `(msg.commit_op + 1)..=r.op` on `StartView`.
6. **PAR/CTRL storage-fault discipline.** Never truncate committed slots on checksum mismatch; mark `Corrupted`, enter `Recovering`, and heal from healthy quorum peers.
7. **Leader-lease linearizability.** Guard new primaries with `lease_not_before_ms = now_ms + lease_ms` and abdicate after `2 * election_timeout_ms` without quorum contact.
8. **Deterministic replica execution.** Carry leader-minted `leader_ts_ms` on every entry so TTL expiry and conditional RMW evaluate identically across replicas.

## Workflow (Blood 0.0.25+)

- **Inner loop:** `blood test` (or `blood test -k <name>` / `blood test --seeds 0:32`).
- **Finish gate:** `blood check --all-errors && blood lint && blood test --guard && blood test --release --seeds 0:256` (plus `blood bench` for hot-path changes).
- **Commits:** Conventional Commits (`feat(vsr): ...`, `fix(wal): ...`, `test(sim): ...`), no emoji, no AI co-author trailers.
