# Changelog

Notable changes per release. The project is 0.x: breaking changes can happen,
are avoided where they can be, and get a minor bump and a migration note here
when they cannot. See the README's stability section.

## 0.3.0 — 2026-12-14

### Added

- **KIP-848 next-generation consumer group protocol**, **KIP-932 Share Groups / Queues** (APIs 76/78/79), **KIP-714 client telemetry metrics** (APIs 71/72 + OTLP protobuf), **KIP-345 static membership**, and produce record headers.
- **Enterprise authentication via standalone `slipstreamhq` cores:** `SASL/OAUTHBEARER`, AWS MSK IAM (`cloud-auth-sigv4 = "0.1.0"`), and opt-in pure-Rust Kerberos 5 `SASL/GSSAPI` (`kerberos-gss = "0.1.0"`, zero C FFI).

### Breaking & Migration

- **Upstream `glommio` (`main`, `0.13.0` `#4accf2a5`) replaces `glommio-ng 0.11.1`**
  in `barnabas-glommio` and `barnabas-bench`. As noted in `0.2.0`,
  `barnabas-glommio` exposes `glommio::net::TcpStream` publicly, so your
  application must share the same single `glommio` copy to avoid duplicate
  reactors/executor thread-locals. `barnabas-glommio` now enables `glommio`'s
  `bytes` feature for zero-fill-free `Glommio::read_into` (`TcpStream::read_buf`),
  switches `Glommio::connect` to glommio's native `TcpConnector` (non-blocking
  `io_uring` DNS, Happy Eyeballs multi-address failover, pre-connect
  `TCP_NODELAY` and `TcpKeepalive`), and drops its direct `socket2` dependency.
- **`Producer::set_max_in_flight` is clamped to `1..=5`.** Kafka's idempotent
  broker deduplication cache holds at most 5 batches per partition; allowing
  `> 5` in flight risks evicting an unretired batch across an ambiguous
  transport drop and falsely fencing the producer (proven in
  `spec/ProducerWindow.tla`).
- **Pre-socket `SASL/PLAIN` plaintext guard.** `Transport::is_encrypted()`
  defaults to `false`, and connecting with `SASL/PLAIN` over an unencrypted
  transport now fails before opening a socket instead of sending cleartext
  credentials on the wire. Use TLS with `SASL/PLAIN`, or switch to
  `SCRAM-SHA-256` / `SCRAM-SHA-512`.
- **Defaulted assignor generics on `Consumer<T, L, A>` and `ClassicProtocol<A>`.**
  Removes the `!Send` boxed assignor requirement so `barnabas-tokio` public
  types and futures are `Send` (enforced by `barnabas-tokio/tests/send_bounds.rs`).
- **Additional `barnabas_core::producer::ProducerError` variants** for batch
  size and sequence validation.

### Safety, Protocol & Correctness

- **Idempotent & transactional producer protocol hardening:**
  - Modular sequence wraparound modulo `2^31` (`barnabas_core::producer::next_seq`)
    across batch encoding, sequence allocation, and retry recovery.
  - `commit_transaction` drains both `staged` and `pending` before `EndTxn(true)`;
    `abort_transaction` clears both buffers, rewinds un-attempted sequences, and
    bumps the producer epoch (KIP-360) via resumable `needs_epoch_bump` when any
    batch was put on the wire.
  - **Unestablished-partition 1-in-flight gate:** Apache Kafka 3.9+ accepts any
    initial `baseSequence` onto an empty `ProducerStateEntry`, so pipelining onto
    a freshly created partition can append batch 2 out of order when batch 1 hits
    a transient error. Unestablished partitions are now gated to 1 in-flight batch
    until the first ack establishes broker state, and non-append gap fencing
    requires `first_attempt`. Verified in `spec/ProducerWindow.tla` with TLC 2.19
    (77,541 states generated / 31,293 distinct / depth 28, 5 safety invariants +
    liveness + 6 mutation counterexamples).
  - Fixed `Producer::flush_pending` retry backoff so healthy multi-window flushes
    do not sleep between windows or fail past 200 batches with spurious `NoLeader`.
- **KRaft multi-broker metadata-propagation resilience:**
  - `Producer` coordinator calls (`AddPartitionsToTxn`, `AddOffsetsToTxn`,
    `EndTxn`, `TxnOffsetCommit`) and `ClassicProtocol` (`assign_and_sync`,
    `commit_offsets`, `fetch_offsets`) retry transient follower metadata-lag codes
    (`UNKNOWN_TOPIC_OR_PARTITION` 3, `LEADER_NOT_AVAILABLE` 5,
    `NOT_LEADER_OR_FOLLOWER` 6) and coordinator warmup/re-discovery (`14`/`15`/`16`)
    with bounded exponential backoff without fencing or masking rebalance/fatal
    errors.
- **Connection pool, consumer & security hardening:**
  - Cancel-safe connection pooling (evicting sockets left mid-call on drop),
    KIP-227 fetch session fallback resetting epoch to 1, cooperative rebalance
    revocation and retained-offset fixes, partial-error position preservation,
    and Redpanda compatibility (`DeleteTopics` v5 `topic_names` vs v6 `topics`,
    `LeaveGroup` v3).
  - Wire-frame and decompressed-batch size caps against oversized-frame /
    decompression-bomb inputs.
  - SCRAM hardening: OS CSPRNG 192-bit client nonces, constant-time server
    signature verification, strict base64/mechanism validation, bounded iteration
    counts, and secret zeroization on drop.

### Performance & Parity

- **Lean `BatchEncoder` and 12.6× faster LZ4 encode & decode:** replaced
  `kafka-protocol`'s `RecordBatchEncoder` on the producer hot path (`1.65×`
  faster plain 128 B encode: `65 ns → 39–41 ns/rec`) and eliminated
  `kafka-protocol`'s hardcoded LZ4-HC level 4, redundant XXH32 checksums, and
  8 KiB `io::copy` chunking — taking offline 1 KiB LZ4 encode from `~1.2 µs` to
  `95–98 ns/rec` (`10.5–10.7 GB/s`), offline decode from `~455 ns` to
  `35.8–36.0 ns/rec` (`28.4–28.6 GB/s`), and live Kafka LZ4 produce from
  `~670k` to `2.73–5.03 M rec/s` (glommio) / `1.60–2.83 M rec/s` (tokio).
- **Zero-copy I/O, borrowed record access & runtime hot paths:** added
  `Transport::read_into`, stack-pinned lazy timeouts (zero timer setup on
  immediately ready calls), stack-allocated small-arity `join_all`, table-driven
  CRC-32, zero-alloc `filter_batches`, borrowed zero-refcount
  `RecordRef::{key_bytes, value_bytes}` (`19.6–21.9 M rec/s` live consume reading
  every value), and tunable consumer fetch budgets (`set_fetch_max_bytes`,
  `set_max_partition_bytes`).
- **Full `barnabas-tokio` & harness parity:** `barnabas-tokio` now shares full
  API and test parity with `barnabas-glommio` (168/168 live broker tests passing
  across 3-broker Apache Kafka 3.9.0 and 3-broker Redpanda v24.2.7, plus 253
  default / 267 `--all-features` offline tests), and `barnabas-bench` runs every
  cell head-to-head on both runtimes (`BARNABAS_RUNTIME=glommio|tokio|both`).

## 0.2.0 — 2026-08-21

### Breaking

- **`glommio-ng` 0.10 → 0.11.1**, which `barnabas-glommio` exposes in its public
  API: `Transport::Stream` is `glommio::net::TcpStream`. Cargo treats a public
  dependency's major version as part of your own surface, and in 0.x the minor
  slot is the major one — hence 0.2.0 rather than 0.1.1.

  **Why it cannot be a patch.** Two copies of glommio in one binary means two
  reactors and two executor thread-locals, and a client built against one
  panics in `scoped-tls` when polled on the other. A patch bump would hand that
  to anyone pinning `barnabas-glommio = "0.1"` alongside `glommio-ng 0.10`
  directly. A minor bump makes cargo refuse the combination instead of
  producing a runtime panic.

  **Migration:** move your own `glommio-ng` dependency to `0.11` in the same
  change. `barnabas-tokio` and `barnabas-core` are unaffected in substance and
  move only to keep the workspace on one version.

### Notes

- No API of barnabas's own changed. The 42 broker tests and 151 offline tests
  pass on 0.11.1, on both bindings.

## 0.1.0 — 2026-08-21

First published release. The client is feature-complete against
`docs/completing-the-client.md`: consumer groups with eager and cooperative
rebalancing, exactly-once across a group, an admin client, a producing
accumulator, and partition-expansion detection.

The four crates — `barnabas-core`, `barnabas-client`, `barnabas-glommio`,
`barnabas-tokio` — were previously reserved at `0.0.0` placeholders.
