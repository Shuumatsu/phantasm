# Phantasm

**Phantasm** is a shared-nothing, thread-per-core in-memory key-value store for Linux, written in Rust on top of `io_uring` and Very Lightweight Locking (VLL), with strict per-connection command ordering and serializable multi-shard transactions over RESP3.

## Highlights

- **Shared-nothing thread-per-core runtime** — Each core owns a dedicated shard, an `io_uring` event loop, and a NUMA-local heap, coordinating across cores strictly through lock-free message passing.
- **Serializable multi-key transactions** — Uncontended local operations execute synchronously in place; cross-shard commands and `MULTI` / `EXEC` transactions coordinate atomically through VLL without global locks.
- **Predictable tail latency** — Shards use an extendible hash table with inline small-string storage, bounding table growth to single-segment splits instead of full-table rehashes.
- **Deterministic simulation testing** — The storage, transaction, and protocol engine is a platform-independent deterministic state machine, verified under property-based multi-core simulation.
- **Zero-interference telemetry** — Lock-free shared-memory metrics enable live and post-mortem per-core inspection via `phantasm-stat`.

## Quick Start

Requires **Linux 6.1+** (for modern `io_uring` features) and **Rust 1.98+**.

```bash
# Build release binaries
cargo build --release

# Start Phantasm (defaults to all available cores on 0.0.0.0:6380)
./target/release/phantasm --cores 4 --listen 0.0.0.0:6380 --metrics-path /dev/shm/phantasm.metrics
```

Connect with any **RESP3** client:

```bash
redis-cli -3 -p 6380
127.0.0.1:6380> SET greeting "hello"
OK
127.0.0.1:6380> GET greeting
"hello"
```

Inspect live or post-mortem per-core metrics:

```bash
./target/release/phantasm-stat /dev/shm/phantasm.metrics
```

## Protocol & Commands

Phantasm speaks **RESP3** exclusively (`HELLO` / `HELLO 3`) and supports Redis Cluster `{...}` hash tags for co-locating related keys on the same shard.

- **Strings & Keys**: `GET`, `SET`, `MGET`, `MSET`, `DEL`
- **Lists**: `RPUSH`, `LPOP`, `BLPOP`
- **Transactions**: `MULTI`, `EXEC`, `DISCARD`
- **Connection**: `PING`, `HELLO`
