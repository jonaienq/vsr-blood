# aorta-vsr

A clean-room, zero-allocation **Multi-VSR+** consensus and replication engine written in [Blood](https://blood-lang.org/) (`0.0.25+`), built as the high-availability core for **aorta** (a drop-in Redis/Valkey/DragonflyDB replacement).

## Why Multi-VSR+ instead of vanilla Raft?

A drop-in Redis/Valkey server receives RESP commands over a single client TCP connection, so beating classic Raft means attacking Raft's real systems bottlenecks rather than requiring custom client-side broadcast SDKs:

- **TigerBeetle-style Viewstamped Replication (VSR)**: fixed-size bounded ring buffer (Never-OOM, fail-closed backpressure), deterministic view changes (no randomized split-vote storms), and **out-of-order `Prepare` buffering + NACK repair** (one dropped packet never stalls the pipeline like Raft's `prevLogIndex` rejections).
- **Omni-Paxos quorum-connected view selection** (EuroSys '23): peers exchange live connectivity bitmasks and skip known-isolated primary candidates during view changes, staying live under asymmetric/partial partitions (`0↔1, 1↔2, 0↮2`) where Raft livelocks.
- **PAR/CTRL storage-fault healing** (FAST '18 / OSDI '20): hash-chained CRC32C WAL distinguishes power-loss torn tails from committed-slot bitrot — a corrupted replica marks the slot `Corrupted`, stops leading, and repairs the exact slot from healthy peers instead of truncating committed history.
- **Dirty Key Tracker (DKT)** (Valkey '25/'26 + Mako OSDI '25): bounded per-shard dirty-key table lets reads to non-dirty keys execute in **0 RTT** under a valid leader lease while unrelated write batches replicate in flight.
- **Multi-group Redis 16,384 CRC16 hash-slots**: decouples consensus group count `G` from execution core count `N` behind one authoritative resolver (`{hashtag}` aware), spreading leaders evenly across nodes with zero cluster-wide bottleneck.
- **Dual commit modes + RF=1 fast path**: supports both **Quorum-RAM** (zero data loss on single-node crash, no `fdatasync` stall on the hot path) and **Quorum-Durable** (`fdatasync` majority before ack), plus zero-network-RTT single-node RF=1.
- **Pure-step architecture + VOPR deterministic simulation**: zero I/O inside the consensus core, tested under seeded fault injection (packet drop/reorder/duplicate, symmetric & asymmetric partitions, mid-write primary kills, disk bitrot repair, and `std.sim.Disk` crash-cut sweeps).

## Quick start

Requires Blood `0.0.25+` (`https://blood-lang.org`).

```sh
blood check
blood lint
blood test
blood test --seeds 0:32
blood bench
```

## Architecture

See [docs/adr/0001-multi-vsr-plus.md](docs/adr/0001-multi-vsr-plus.md).

## License

[MIT](LICENSE)
