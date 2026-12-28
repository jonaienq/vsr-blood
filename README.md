# vsr-blood

A clean-room, bounded-memory **Multi-VSR+** consensus and replication engine written in [Blood](https://blood-lang.org/) (`0.0.25+`), exporting package `vsr` for high-availability distributed storage and KV engines (including [Aorta](https://github.com/jonaienq/aorta)).

Docs: [vsr.bloodpkgs.org](https://vsr.bloodpkgs.org/)

## Core capabilities

- **Viewstamped Replication with formal safety guards**: fixed-size bounded `PrepareRing` (Never-OOM, fail-closed backpressure), deterministic view changes with exponential backoff, out-of-order `Prepare` buffering + NACK repair, `GetState`/`NewState` state transfer, checkpoint compaction and sync without premature view jumps, VSR §4.3 volatile crash-reboot recovery with persisted `disk_view` floors, and 1-RTT `voted_view > live_view` livelock recovery.
- **Epoch-fenced dynamic membership & leadership transfer**: Ongaro §4.1 single-server reconfiguration (`|new Δ old| == 1`, e.g. `3 → 4 → 3` zero-quorum-drop swaps), `VSRE` epoch-fenced wire envelopes with legacy `VSRB` fallback, 1-RTT voluntary leadership transfer (`transfer_leadership_to_node`), and `restore_from_disk` cold WAL replay.
- **VSR §4.1 bounded client sessions (`ClientTable`)**: at-most-once deduplication and reply caching across network retries and view changes.
- **Proactive primary abdication & Omni-Paxos quorum-connected view selection**: detects asymmetric send-only primary partitions (abdicates after `2 * election_timeout_ms` without quorum acks) and skips unreachable primary candidates under partial partitions (`0↔1, 1↔2, 0↮2`).
- **PAR/CTRL storage-fault healing**: hash-chained CRC32C/WyHash WAL distinguishes power-loss torn tails from committed-slot bitrot, repairing corrupted interior slots from healthy quorum peers instead of truncating committed history.
- **Dirty Key Tracker (DKT) + monotonic leader leases**: bounded per-shard dirty-key table lets reads to clean keys execute in **0 RTT** under a valid leader lease while unrelated writes replicate in flight.
- **Multi-group Redis 16,384 CRC16 hash-slots**: 256-entry `CRC16_LUT` `{hashtag}`-aware `ClusterRouter` decoupling consensus group count `G` from execution core count `N`.
- **Dual commit modes + RF=1 fast path**: supports `CommitMode.QuorumRam` and `CommitMode.QuorumDurable`, plus zero-network-RTT single-node RF=1 and `reset_liveness(now_ms)` for Unix-epoch clocks.
- **VOPR deterministic simulation & crash-cut testing**: zero I/O inside `Replica`/`MultiVsr`, verifying 6 safety invariants across 54 guarded tests (protocol regression tests, reconfig/fencing/transfer/restore tests, 9 seeded VOPR suites, and `std.sim.Disk` WAL crash-cut sweeps).

## Install

```blood
Package {
    name: "my_app"
    version: "0.1.0"
    deps: [
        Dep {
            name: "vsr"
            source: .Git {
                url: "https://github.com/jonaienq/vsr-blood"
                rev: "7521637465bfe0a03872943e64b06984f88b6366"
            }
            caps: [.Fs]
        }
    ]
}
```

## Benchmarks (`blood bench`, `-O3`, Apple Silicon)

| Benchmark | Median | p95 |
|---|---:|---:|
| `bench_dkt_cycle` (mark + lookup + release) | 8.87 ns/op | 10.28 ns/op |
| `bench_redis_hash_slot` (`{hashtag}` CRC16) | 9.62 ns/op | 10.52 ns/op |
| `bench_client_table_dedup` (check + inflight + commit) | 64.03 ns/op | 75.42 ns/op |
| `bench_wire_prepare_roundtrip` (encode + decode 64B payload) | 70.67 ns/op | 72.93 ns/op |
| `bench_rf1_propose_commit` (single-node 0-RTT) | 112.9 ns/op | 134.2 ns/op |
| `bench_rf3_quorum_ram_commit` (full in-memory quorum round-trip) | 316.6 ns/op | 339.2 ns/op |

## Quick start

Requires Blood `0.0.25+` (`https://blood-lang.org`).

```sh
blood check --all-errors
blood lint
blood test --guard
blood test --release --seeds 0:256
blood bench
```

## Architecture

See [docs/adr/0001-multi-vsr-plus.md](docs/adr/0001-multi-vsr-plus.md).

## License

[MIT](LICENSE)
