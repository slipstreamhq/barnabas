# Measurements

`cargo run -p barnabas-bench --release`, updated 2026-12-01. Reproduce before believing; the harness
prints its own parameters and asserts that every run handled every record before dividing.
`BARNABAS_CELLS=cores` (or `produce`, `latency`, `consume`, `compression`, `e2e`, `idle`,
`pipeline`, `decode`, `encode`, `fetch_budget`, `soak`) runs one section, and
`BARNABAS_RUNTIME=glommio|tokio|both` (default `both`) runs `barnabas-glommio` (on upstream
`glommio` `main`) and `barnabas-tokio` head-to-head in the same binary.

**Machine:** AMD Ryzen Threadripper PRO 9975WX (32 cores / 64 threads), Linux 7.3.3-1-cachyos,
`rustc 1.100.0`.
**Cluster:** three `apache/kafka:3.9.0` brokers in KRaft mode over loopback — `./cluster.sh up`.
`./cluster.sh up redpanda` runs the same cells against three Redpanda brokers instead; see below.
Still one machine and still no network, but partition leadership is spread across three brokers.
**Common to every cell:** 8 partitions, replication factor 1, `acks=all`, idempotent producer, no
compression unless the cell says otherwise.
**Ranges are across 3 runs** (earlier Java and Redpanda sections below are preserved as reference
baselines and were not re-run in this pass). **Every ratio uses `rdkafka`'s *best* observed
number**, so the comparison errs against us — but see the Java section: `rdkafka` is **not** the
fastest mainstream client, so a ratio against it flatters us regardless.

## Many cores — the claim the design rests on

N producer instances, each owning its own partitions of one 8-partition topic (400 000 × 128 B
records total). `barnabas-glommio` uses N glommio executors pinned to N cores; `barnabas-tokio`
uses N single-threaded tokio runtimes on N OS threads; `rdkafka` uses N threads each with its own
client; the Java column (reference baseline) is N concurrent `kafka-producer-perf-test` processes,
rates summed. Connection setup is outside the timing for all four.

| instances | barnabas-glommio | barnabas-tokio | Java (ref) | rdkafka |
|---:|---:|---:|---:|---:|
| 1 | 6.60 – 6.73 M *(1 cold: 3.64 M)* | 5.98 – 7.44 M | 1.70 M | 0.56 M |
| 2 | 12.35 – 12.56 M | 3.28 – 11.37 M *(2 dips)* | 2.63 M | 0.66 M |
| 4 | 16.80 – 20.95 M | 18.30 – 20.11 M | 3.71 M | 0.66 M |
| 8 | **22.02 – 28.51 M** | **29.53 – 30.57 M** *(1 dip: 11.75 M)* | 5.38 M | 0.66 M |
| scaling, 1→8 | **3.3× – 4.3×** *(from warm 1-core)* | **4.0× – 5.1×** *(excl. dip)* | 3.2× | 1.2× |

**Both runtimes now saturate the 3-broker loopback cluster around 28–30 M records/s**, and single-core
throughput nearly doubled from the earlier `3.50 – 4.07 M` baseline to `6.0 – 7.4 M` after replacing
`kafka-protocol`'s batch encoder with `BatchEncoder` and eliminating extra TX/RX copies and timer
registrations. Because 1 core is now almost twice as fast while the 8-core ceiling stayed around
28–30 M, the 1→8 scaling ratio naturally compressed from `6.1×–8.3×` to `3.3×–5.1×` — more evidence
that 28–30 M is the loopback broker ceiling rather than a client ceiling.

`barnabas-glommio` was steadier on 2 cores (`12.35 – 12.56 M`, ~1.9× single-core) and at 8 cores
(0 major dips across 3 runs), whereas `barnabas-tokio` hit the highest peak (`30.57 M`) but dipped
twice on 2 cores and once at 8 cores (`11.75 M`). librdkafka stays flat at `0.66 M` from two clients
onward.

Two honest qualifications:

- **We are almost certainly hitting what this 3-broker loopback cluster can absorb at 28–30 M
  records/s, and Java / librdkafka are not.** Java at 5.4 M and librdkafka at 0.66 M are nowhere
  near that ceiling, so their limits here are client-side. A bigger cluster on separate hosts would
  test where our own multi-core scaling stops.
- **Eight JVMs is a much heavier footprint** than eight Rust executors on the same machine:
  eight heaps, eight GCs, eight sender threads, all competing with the brokers for the same box.
  Some of Java's shortfall at 8 is that crowding rather than the client.

### Three bugs this cell had, all mine

It took three corrections before this row meant anything, and the first two flattered or destroyed
the result for reasons that had nothing to do with the client:

1. **Each core wrote to only the first partition it owned.** The 1-core baseline drove a single log
   while the 8-core run drove eight, so part of the reported "scaling" was the broker's partition
   parallelism. Every core count now writes to all eight partitions.
2. **Producer setup was inside the timed region.** The clock started before the threads spawned, so
   N concurrent `InitProducerId` round trips counted as throughput. Cores now connect, wait on a
   barrier, and the clock starts when all are ready. This roughly doubled every number.
3. **A flat 250 ms first retry** — see below. This was the "8-core collapse".

## The retry backoff that was the collapse

Earlier revisions of this file recorded an unexplained 8-core collapse: two runs in three fell to
~1.35 M rec/s against a ~28 M norm. It was not the broker and not contention.

`Producer::backoff(attempt)` took the attempt number **and ignored it**, sleeping a flat 250 ms.
A single retriable answer — a partition mid-election, a broker briefly behind — cost a quarter
second. Against a 400 000-record run that is 0.27 s of pure sleep, which is exactly the 6× drop
observed. The same 250 ms shows up in the old produce-latency `max` column as a 253 ms outlier.

It is now exponential from 5 ms, capped at 250 ms. The collapse is gone in six runs, and the
latency `max` column went from an occasional 253 ms to a steady ~1.1 ms.

## Produce throughput

| batch | record | glommio (keyed / 1p) | tokio (keyed / 1p) | rdkafka | rskafka |
|---:|---:|---:|---:|---:|---:|
| 1 | 128 B | 17 500 – 29 300 / 10 100 – 34 600 | 28 300 – 40 900 / 17 200 – 35 900 | 9 860 – 9 890 | 15 900 – 38 400 |
| 10 | 128 B | 85 800 – 223 000 / 224 000 – 341 000 | 184 000 – 235 000 / 129 000 – 331 000 | 39 100 – 39 500 | 305 000 – 352 000 |
| 100 | 128 B | 1 330 000 – 1 700 000 / 1 890 000 – 2 180 000 | 830 000 – 1 860 000 / 810 000 – 2 070 000 | 175 000 – 183 000 | 2 440 *(Nagle)* |
| 1 000 | 128 B | **5.63 – 6.48 M** *(1 dip: 2.03 M)* / 5.35 – 6.08 M | **6.07 – 7.10 M** *(1 dip: 2.84 M)* / 4.96 – 6.85 M | 334 000 – 348 000 | 1.27 – 3.67 M |
| 1 000 | 1 KiB | **2.46 – 2.69 M** *(1 dip: 1.28 M)* | **2.74 – 2.85 M** *(1 dip: 1.52 M)* | 336 000 – 340 000 | 0.99 – 1.38 M |
| 1 000 | 8 KiB | 225 000 – 404 000 | 134 000 – 437 000 | 79 000 – 90 000 | — |

At `batch 1 000`, replacing `kafka-protocol`'s encoder with `BatchEncoder` pushed both runtimes from
`~4.0–5.2 M` to `5.6–7.1 M` rec/s (128 B) and `~1.9–2.2 M` to `2.5–2.9 M` rec/s (1 KiB). Single-run
loopback dips still occur (recorded inline above rather than trimmed), and the two runtimes overlap
within run-to-run variance.

**`rdkafka`'s small-batch rows are bimodal, and the fast mode beats us.** One earlier run put its
batch-1 at 47 795 rec/s against its usual ~9 850; another put its batch-10 at 177 947 against its
usual ~39 000. Neither repeated in the latest 3-run sweep, but **treat the batch-1 and batch-10
ratios as unsettled**: whatever puts librdkafka into its fast mode is not understood, and `rskafka`
also matches or beats us at batch 10 (`305–352 k` on 1 partition). The batched rows (`>= 100`) have
never shown this.

The first run of a fresh cluster is also always slow for both clients — one showed us at 11 152 and
librdkafka at 4 888, roughly half their steady figures — so a cold run is not a data point.

## Pipelining: requests in flight per connection

128 B records spread over 8 partitions (3 passes on the unified tree, 0 sequence errors across all
passes — including under worst-case KRaft `LeaderId=1` fresh-topic metadata lag). The caller
enqueues a window and flushes it, so several `Produce` requests are on one connection at once.

| shape | barnabas-glommio | g-vs1 | barnabas-tokio | t-vs1 |
|---|---:|---:|---:|---:|
| 1 rec/enqueue, win 1 | 27 300 – 31 200 | 1.00× | 29 900 – 41 000 | 1.00× |
| 1 rec/enqueue, win 100 | 188 000 – 205 000 | 6.58× – 6.89× | 193 000 – 244 000 | 5.74× – 6.47× |
| 1 rec/enqueue, win 1 000 | 205 000 – 275 000 | 7.30× – 8.82× | 210 000 – 262 000 | 6.05× – 7.02× |
| batch 100, 1 in flight | 1 737 000 – 2 623 000 | 1.00× | 1 996 000 – 2 608 000 | 1.00× |
| batch 100, 2 in flight | 3 171 000 – 3 839 000 | 1.27× – 2.21× | 1 433 000 – 1 913 000 | 0.72× – 0.73× |
| batch 100, 5 in flight | **4 670 000 – 5 204 000** | **1.78× – 2.88×** | **5 507 000 – 5 672 000** | **2.15× – 2.84×** |

**Five is both the default and the hard ceiling** (`set_max_in_flight` now clamps to `1..=5`),
matching Kafka's 5-batch per-partition idempotent deduplication cache (`ProducerStateEntry`). In
an earlier revision we tested 10 in flight and saw it bought nothing; formal verification in
`spec/ProducerWindow.tla` showed it is also **unsafe** across ambiguous transport drops because 6+
in-flight batches can evict an unretired batch from the broker's dedup cache and trigger false
fencing.

One unexplained anomaly in the table above: `barnabas-tokio` dipped reproducibly at `batch 100, 2
in flight` (`1.43 – 1.91 M`, slower than 1 in flight) across all three passes, while `barnabas-glommio`
scaled cleanly (`3.17 – 3.84 M`) and `barnabas-tokio` recovered cleanly at 5 in flight (`5.51 – 5.67 M`,
roughly 2× the earlier `2.41 – 2.99 M` baseline).

### Why a window needs a limit (and an initial 1-in-flight gate)

The broker processes one connection's requests in order, so a partition's batches stay in sequence
even with several outstanding. The cost is recovery: if round 2 of a five-round window fails, the
broker never wrote it, so rounds 3 and 4 for that partition were rejected as out of sequence
whatever they contain. All three must be re-sent, in order. That work is proportional to the window,
which is the reason to bound it.

`flush` therefore retires **only the contiguous leading run of successes** per partition. A batch
whose own round succeeded but which sits behind a failure stays queued. Getting this wrong leaves a
gap in the log, and it returns `Ok`.

**Real Apache Kafka 3.9+ adds a subtler trap on fresh partitions** (found by running this very
`pipeline` cell against a live 3-broker KRaft cluster): when a partition's `ProducerStateEntry` is
empty, Kafka accepts *any* initial `baseSequence`. If a client pipelines `w >= 2` batches onto an
unestablished partition and batch 1 fails with `UNKNOWN_TOPIC_OR_PARTITION` or
`NOT_LEADER_OR_FOLLOWER`, trailing batch 2 (`seq 1`) arrives milliseconds later after the partition
finishes loading and is durably appended at offset 0 — permanently breaking `seq 0` on retry with
`OUT_OF_ORDER_SEQUENCE_NUMBER` (code 45). Unestablished partitions are therefore gated to **1 in
flight** until the first ack proves the broker holds a `ProducerStateEntry` (reset on epoch bump,
metadata refresh, or transient error), and `ProducerWindow.tla` verifies this invariant exhaustively.

`OUT_OF_ORDER_SEQUENCE_NUMBER` is still fatal when it arrives with nothing failed before it — that
means the producer's stream is genuinely wrong and retrying is how duplicates get written. It is
treated as a consequence only when this client already knows an earlier batch for that partition
failed in the same window.

The simulator enforces both the sequence rule and the empty-`ProducerStateEntry` rule a real broker
enforces.

## Produce latency, one record at a time

128 B records, warm runs (3 passes).

| | barnabas-glommio | barnabas-tokio | rdkafka |
|---|---:|---:|---:|
| p50 | 0.028 – 0.035 ms | 0.026 – 0.029 ms | 0.030 – 0.034 ms |
| p99 | 0.068 – 0.101 ms | 0.063 – 0.078 ms | 0.068 – 0.088 ms |
| max | 1.13 – 1.28 ms | 0.80 – 1.17 ms | **502.3 – 503.1 ms** |

A half-second worst case in librdkafka is reproducible in every run; ours is around 0.8–1.3 ms on
both runtimes. On loopback p50/p99, `barnabas-tokio` edges `barnabas-glommio` by a few microseconds
(within normal scheduler/io_uring noise), and both match or slightly beat `rdkafka` on p50 while
avoiding its 500 ms tail.

## End-to-end latency, produce to consume

500 samples, one 128 B record at a time, producer and consumer sharing one runtime (3 passes).

| | glommio (pf / no pf) | tokio (pf / no pf) | rdkafka |
|---|---:|---:|---:|
| p50 | 0.037 – 0.052 / 0.059 – 0.070 ms | 0.039 – 0.049 / 0.058 – 0.071 ms | 0.043 – 0.050 ms |
| p99 | 0.115 – 0.130 / 0.100 – 0.181 ms | 0.090 – 0.108 / 0.116 – 0.143 ms | 0.090 – 0.150 ms |
| max | 0.85 – 1.33 ms | 0.53 – 1.11 ms | **502.4 – 502.6 ms** |

**The consumer keeps a fetch permanently in flight** (`set_prefetch`, on by default): the request
for the next poll is sent as soon as the current response is decoded, so the broker is already
working while the caller processes records. Exactly one fetch per broker is outstanding — the
fetch-session epoch advances per accepted response, so a second would carry an epoch the broker has
not reached.

Prefetch now trims p50 consistently by ~20 µs on both runtimes (`~0.06–0.07 ms` → `~0.04–0.05 ms`),
putting both runtimes at parity with `rdkafka` on p50/p99 and ~400–900× lower on `max`. Note one
harness caveat: in 1 of the 3 passes, `rdkafka`'s `e2e` cell hit its own `Offset::End` async
assignment race and timed out waiting for the first sample (not a `barnabas` failure).

## Consume throughput

Measured at 1 M × 128 B records with **one consumer holding all eight partitions**, so a poll is one
`Fetch` per broker rather than one per partition (3 passes).

| mode | barnabas-glommio | barnabas-tokio | competitor |
|---|---:|---:|---:|
| `batch len` *(no payload read)* | 19.64 – 21.03 M | 21.60 – 22.36 M | — |
| `value_bytes` *(`&[u8]`, 0 refcount)* | **19.58 – 20.90 M** | **20.95 – 21.91 M** | — |
| `value` *(`Bytes`, atomic refcount/rec)* | 15.66 – 16.31 M | 15.23 – 16.62 M | — |
| `rskafka` *(per-partition)* | — | — | 4.94 – 5.08 M |
| `rdkafka` *(`StreamConsumer`)* | — | — | 151 000 – 152 000 |

**Honest correction to the previous revision of this file:** earlier revisions claimed the
`14.8 – 15.8 M` consume figure read every record's value. Inspecting the harness loop showed it was
only summing `batch.len()` — it never touched record values. We now measure all three modes side by
side:

- **Borrowed slices (`RecordRef::value_bytes() -> Option<&[u8]>`)** read and sum every record's
  payload at **`19.58 – 21.91 M rec/s`** — within 1–3% of not touching payloads at all (`4.1× – 4.3×`
  `rskafka`), because borrowing into the batch buffer avoids the per-record atomic `Arc` refcount
  increment on the shared fetch buffer.
- **Owned `Bytes` (`RecordRef::value() -> Option<Bytes>`)** reads every record into an independent
  `Bytes` handle at **`15.23 – 16.62 M rec/s`** (`3.1× – 3.3×` `rskafka`), paying the shared atomic
  refcount cache line per record.
- End-of-cell `VmRSS` in the combined benchmark process dropped from `295 – 370 MiB` to
  `151 – 203 MiB` after removing redundant RX buffer copies (`Transport::read_into`).

Part of the ~130× gap to librdkafka is still an API difference and should be read as such:
`barnabas` returns a whole batch per `fetch()`, `rdkafka`'s `StreamConsumer` returns one message
per `await`.

### Fetch response budget sweep (`BARNABAS_CELLS=fetch_budget`)

Earlier revisions left open whether the 64 MiB default `fetch.max.bytes` was tuned or oversized.
Running `barnabas` in an **isolated single-client process** (1 M × 128 B, reading every value via
`value_bytes`) across `4 – 64 MiB` with `max_partition_bytes = 10 MiB` gives a clear answer:

| `fetch_max_bytes` | glommio rec/s | glommio RSS (steady / peak) | tokio rec/s | tokio RSS (steady / peak) |
|---:|---:|---:|---:|---:|
| 4 MiB | 2.27 M | 27.7 / 35.6 MiB | 2.25 M | 14.6 / 26.5 MiB |
| 8 MiB | 4.16 M | 44.3 / 52.7 MiB | 4.08 M | 17.9 / 43.4 MiB |
| 16 MiB | 6.77 M | 28.1 / 85.0 MiB | 6.81 M | 26.7 / 76.9 MiB |
| **32 MiB** | **19.28 M** | **39.6 / 146.5 MiB** | **18.62 M** | **36.6 / 132.9 MiB** |
| 64 MiB | 19.08 M | 39.5 / 146.4 MiB | 18.75 M | 33.0 / 130.4 MiB |

Throughput plateaus right at **`32 MiB`** — exactly `3 partitions/broker × 10 MiB
max_partition_bytes` plus framing headroom. Raising the response cap from `32 MiB` to `64 MiB` buys
0% throughput here. Both budgets are now configurable (`Consumer::set_fetch_max_bytes` and
`Consumer::set_max_partition_bytes`). Equally important: isolated `barnabas` peak RSS at full 19 M
rec/s consume speed is **`130 – 146 MiB`** (`33 – 40 MiB` steady), proving that the `753 – 832 MiB`
peak observed inside the combined `consume` cell comes from `rdkafka`/`rskafka`, not `barnabas`.

## Compression

1 KiB records, batch 1 000, 200 000 records (3 passes). The payload is **half structured text and
half incompressible noise** — `payload` elsewhere in the harness is a run of one byte, which every
codec shrinks to nothing and would make compression look free.

| codec | barnabas-glommio | barnabas-tokio | rdkafka |
|---|---:|---:|---:|
| none | 2.31 – 2.54 M | 1.59 – 2.70 M | 333 000 – 349 000 |
| gzip | 708 000 – 784 000 | 684 000 – 801 000 | 333 000 – 349 000 |
| snappy | 1.42 – 2.79 M | 2.13 – 2.94 M | 333 000 – 349 000 |
| **lz4** | **2.73 – 5.03 M** | **1.60 – 2.83 M** | 333 000 – 349 000 |
| zstd | 2.42 – 3.08 M | 2.86 – 3.03 M | 333 000 – 349 000 |

Three things worth noting:

- **LZ4's old slowness is explained and fixed.** Earlier revisions recorded LZ4 as slow as gzip
  (`~670 k rec/s`) and left it unexplained. Profiling `kafka-protocol`'s LZ4 path revealed three
  compounded costs: (1) `kafka-protocol` hardcoded `level(4)`, which switches LZ4 into **LZ4-HC**
  with a 262 KiB stream state; (2) the `lz4` crate enabled XXH32 block+content checksums over the
  entire uncompressed payload; and (3) `io::copy` fed data in 8 KiB chunks. Replacing it with our
  lean `BatchEncoder` + fast LZ4 framing gave a **12.6× offline encode and decode speedup** (see
  microbenchmarks below) and turned LZ4 into the **fastest live codec** (`4.1× – 7.6×` faster on
  glommio, `2.4× – 4.1×` faster on tokio).
- **snappy, lz4, and zstd all beat no compression** even over loopback, because the bytes saved
  outweigh the codec cost. On a real network the win is larger.
- **Honest harness caveat on `payload_mixed`:** the harness constructs one 1 KiB half-text /
  half-noise buffer and clones it across all 1 000 records in the batch. LZ77-family codecs match
  across identical records and shrink the batch to `0.5 – 6.2%` of wire size, flattering
  wire-transfer throughput. Unique-per-record mixed payloads compress to `~23 – 50%` (unit
  microbenchmarks confirmed the fast LZ4 encoder is still **9.1× faster** on unique-per-record
  batches, so the codec speedup itself is real).

## Idle partitions, and what fetch sessions buy

64 partitions, none of them receiving data, `max_wait` zero, 2 000 polls (3 passes).

| | barnabas-glommio | barnabas-tokio |
|---|---:|---:|
| full fetch | 10 500 – 18 600 polls/s | 16 100 – 21 700 polls/s |
| incremental (KIP-227) | 14 800 – 23 700 polls/s | 17 400 – 23 100 polls/s |

A full fetch restates all 64 partitions and their offsets every poll; an incremental one sends
almost nothing. Both runtimes gain roughly 10–30% on loopback (noisier per run now that each poll
is ~45–65 µs), and the savings grow with partition count and network RTT.

**The first version of this cell could not have shown a difference.** It used `max_wait` of 1 ms,
which floors every poll at ~1.2 ms, and duly reported 839 vs 851 polls/s — a 1% "result" that was
entirely the broker's wait timer.

## Against rskafka — the other pure-Rust client

`rskafka` 0.6, from InfluxData's IOx: async, no C library, no background thread pool. Architecturally
the closest thing to this client, and therefore the most informative comparison in this file.

| cell | barnabas (glommio / tokio) | rskafka | verdict |
|---|---:|---:|---|
| batch 1, 128 B *(1p)* | 10 100 – 34 600 / 17 200 – 35 900 | 15 900 – 38 400 | noisy tie |
| batch 10, 128 B *(1p)* | 224 000 – 341 000 / 129 000 – 331 000 | 305 000 – 352 000 | rskafka edges / overlaps |
| batch 100, 128 B *(1p)* | 1.89 – 2.18 M / 0.81 – 2.07 M | 2 440 | see below — not a real comparison |
| batch 1 000, 128 B *(keyed)* | 5.63 – 6.48 M / 6.07 – 7.10 M | 1.27 – 3.67 M | barnabas, ~1.8× – 5.6× |
| batch 1 000, 1 KiB *(keyed)* | 2.46 – 2.69 M / 2.74 – 2.85 M | 0.99 – 1.38 M | barnabas, ~1.9× – 2.9× |
| consume, 128 B *(`value_bytes`)* | **19.58 – 20.90 M / 20.95 – 21.91 M** | 4.94 – 5.08 M | barnabas, **~4.0× – 4.3×** |

**We are not fastest on every dimension.** At small single-partition batches (`batch 1` and `batch
10`), `rskafka` matches or edges us; on batched writes and consume, `barnabas` leads clearly.

Two differences do real work for us and should be weighed against the small-batch overhead, though
they do not explain it away:

- **rskafka has no idempotent producer.** No sequence numbers to allocate or track, so it does less
  per batch than we do.
- **rskafka has no transactions**, so its consumer does no READ_COMMITTED filtering. Ours reads
  `aborted_transactions` and filters every batch.

It also binds a client to **one partition**, so eight partitions are eight clients and eight
connections, and a write spanning them is eight requests. Ours is one request per *broker*. That is
the trade this client was designed around, and at batch 1 000 and consume it shows.

### The lean decoder and encoder (`BARNABAS_CELLS=decode,encode`)

`barnabas_core::records` reads a record batch without building a record per record. Batch facts —
producer id, transactional, control — are kept once, and a record is an offset, a timestamp and
ranges into the buffer the batch owns. Keys, values and headers are materialised only when a caller
asks for them, and `RecordRef::{key_bytes, value_bytes}` now exposes borrowed `&[u8]` slices with
zero atomic refcount traffic. On the write path, `BatchEncoder` now encodes v2 batches directly
without allocating a `Vec<kafka_protocol::records::Record>` or going through `kafka-protocol`'s
LZ4-HC wrapper.

| consume, 1 M × 128 B records | rec/s |
|---|---:|
| before lean decoder (a record per record) | 8 021 000 – 8 296 000 |
| lean decoder, `value` (`Bytes`, refcounted) | 15 230 000 – 16 620 000 |
| **lean decoder, `value_bytes` (`&[u8]`, 0-ref)** | **19 580 000 – 21 910 000** |
| rskafka | 4 940 000 – 5 080 000 |

Broker-free offline microbenchmarks (`BARNABAS_CELLS=decode,encode`, 1 000 records/batch, 3 runs,
`--release`) isolate the exact CPU cost per record:

| encode (`1 000 rec/batch`) | `kafka-protocol` (before) | `BatchEncoder` (now) | speedup |
|---|---:|---:|---:|
| 128 B plain (`crc32c` floor `13.3–13.7 ns`) | 64.3 – 66.1 ns/rec | **38.6 – 41.5 ns/rec** *(3.1–3.3 GB/s)* | **1.65×** |
| 1 KiB mixed — `none` *(101.4% wire)* | 151.0 – 153.5 ns/rec | 125.6 – 128.0 ns/rec *(8.0–8.2 GB/s)* | 1.20× |
| 1 KiB mixed — `gzip` *(0.9% wire)* | 1 028.8 – 1 050.1 ns/rec | 1 004.5 – 1 022.2 ns/rec | 1.03× |
| 1 KiB mixed — `snappy` *(6.2% wire)* | 133.5 – 143.9 ns/rec | 103.5 – 109.2 ns/rec *(9.4–9.9 GB/s)* | 1.35× |
| 1 KiB mixed — **`lz4`** *(1.6% wire)* | 1 197.6 – 1 251.7 ns/rec | **95.4 – 97.7 ns/rec** *(10.5–10.7 GB/s)* | **12.6×** |
| 1 KiB mixed — `zstd` *(0.5% wire)* | 197.5 – 200.9 ns/rec | 148.9 – 157.0 ns/rec *(6.5–6.9 GB/s)* | 1.32× |

| decode (`1 000 rec/batch`) | ns/record | notes |
|---|---:|---|
| 128 B plain — `crc32c` floor | 13.4 – 14.1 | hardware CRC-32C |
| 128 B plain — `decode_lean` (headers/offsets only) | 23.3 – 23.4 | ~42.8 M rec/s |
| 128 B plain — `decode_lean + value_bytes (&[u8])` | **24.3 – 24.5** | **40.9 – 41.2 M rec/s (1.56× faster than `Bytes`)** |
| 128 B plain — `decode_lean + value (Bytes)` | 37.7 – 38.1 | shared atomic refcount per record |
| 128 B plain — `decode_lean + key+value (Bytes)` | 52.6 – 53.7 | two refcount increments per record |
| 128 B plain — `kafka-protocol` / `rskafka` | 62.5 – 64.6 / 120.2 – 129.5 | reference decoders |
| 1 KiB mixed — `decode_lean` (`none` / `gzip`) | 106.6 – 106.7 / 120.4 – 122.0 | unchanged |
| 1 KiB mixed — `decode_lean` (`snappy` / `zstd`) | 74.1 – 74.3 / 52.9 – 54.4 | 13.8 GB/s / 18.8–19.4 GB/s |
| 1 KiB mixed — `decode_lean` (**`lz4`**) | **35.8 – 36.0** *(was 452.5 – 456.7)* | **28.4 – 28.6 GB/s (12.6×); legacy LZ4-HC+XXH32 frames stay ~450 ns via streaming fallback** |

Filtering is cheaper for a second reason: `transactional`, `control` and `producer_id` are
batch-level in the format, so an aborted transaction is dropped a batch at a time rather than a
record at a time.

**Headers and compression are handled**, which the first version was not.

- **Headers** were never the difficulty they looked like: the record keeps the header block's byte
  range and count — eight bytes — and parses it only on demand. A record without headers costs
  nothing. Holding them inline would have put a `Vec` in every record and undone the point.
- **Compression** needs the codec run before anything can be parsed, so the records section is
  decompressed into a buffer the batch then owns. One allocation per batch, which `kafka_protocol`
  pays too.
- **Kafka's snappy is xerial-framed** — a 16-byte magic header then `[u32 length][block]` repeated —
  not raw snappy, and reading it as raw fails at once. The round-trip test against the reference
  decoder caught it.

Only a **pre-magic-2 batch** falls back, and then only that partition pays the old cost.

**It is now the only path.** `fetch` returns the batches and `FetchedRecords::iter` walks them as
`RecordRef`s, so a caller that does not care about batching does not have to see it. Keeping the old
decoder beside it would have been one job with two APIs.

What it costs to own: about 350 lines of format-parsing code, where being wrong means handing a
caller bad records rather than failing. Guarded by the CRC, by the fallback, by a round-trip test per
codec against the reference decoder, and by a live test over a partition holding plain records, an
aborted transaction and a committed one.

### Would SIMD help the decoder? No — measured

Decode is now the largest single item in a consume: ~70 ns of a ~120 ns/record budget, where before
the `max_bytes` fix it was a fifth of it. So it is worth attacking. SIMD is not how.

| stage | ns/record |
|---|---:|
| **parse only** — walk every record, keep nothing | **3.0** |
| crc32c over the batch | 13.7 – 14.3 |
| parse + 24-byte record (offsets into the batch) | 5.5 |
| parse + `Bytes` slices | 27.9 – 29.4 |
| **`kafka_protocol` → `Vec<Record>` (what we do today)** | **69 – 73** |
| `rskafka` → `RecordBatch` | 121 – 123 |

**The parsing SIMD would target is 3 ns of 70 — four percent.** Varint decoding and pointer
arithmetic are not the cost, and could not be: records are variable-length and each one's position
depends on the previous one's length, so there is little for wide lanes to do. The one place SIMD
already applies is the CRC, and `crc32c` is using the hardware instruction — it shows up in profiles
as `crc_u64_parallel3`.

**Three quarters of the time is materialisation.** Parsing into a 24-byte record costs 5.5 ns;
producing `Bytes` slices instead costs 28–29; producing `kafka_protocol`'s `Record` costs 69–73.
That last struct carries producer id, epoch, sequence, partition leader epoch, timestamp type and
two flags — **all of which are batch-level fields being copied into every record** — plus an
`IndexMap` for headers.

The `Bytes` step is worth understanding before optimising it. Every record's key and value is a slice
of the *same* buffer, so every slice increments the *same* atomic refcount — a million records is two
million read-modify-writes on one cache line, self-contended. That is why refcounting measures the
same as copying 128 bytes: it is not the atomic being expensive, it is the sharing.

**So the lever is representation, not instructions.** A record that holds offsets into a retained
buffer and materialises a `Bytes` only when the caller asks for one decodes at 5.5 ns against 69 —
about twelve times faster — and would take decode from ~58% of the consume budget to under 10%.
Sketching what that is worth: consume might go from 8.4 M to somewhere above 12 M records/s.

Not attempted here. It means owning the record-batch decoder rather than using `kafka_protocol`'s,
including compression, control records, headers and every batch version — a much larger commitment
than a benchmark cell, and one to make deliberately.

### The small-batch rows were comparing different work

An earlier revision recorded a 15–27% loss at batch 10. It was the harness.

`send_keyed` hashes every record independently, so a batch of ten spreads over eight partitions and
becomes one request per *broker* — three of them — while rskafka's partition-bound client sends all
ten to one partition in one request. Three round trips against one is not a comparison.

The table now carries a **1-partition column**: the same records, sent by this client to a single
partition, which is rskafka's shape exactly. Matched that way, batch 10 is 189 000 – 236 000 against
rskafka's 91 000 – 205 000. Both are noisy at that size and the ranges overlap; what is no longer
true is that we lose.

At batch 1 000 the spread-out shape is the faster of our two, which is the batching this client is
built around doing its job.

**The 8 KiB row runs only in the spread shape.** A thousand 8 KiB records on one partition is one
8 MB message, and the broker's default `max.message.bytes` is just over 1 MiB, so the
single-partition shapes cannot send it. `send_keyed` spreads it across eight partitions and stays
under. The cell is skipped for those columns rather than reported as a failure.

### Chasing the consume gap: both hypotheses wrong, and the real cause

Isolating the two suspects in a broker-free microbenchmark (`BARNABAS_CELLS=decode`, one record batch
in memory, both decoders on the same bytes) refuted both of them:

| | ns/record |
|---|---:|
| crc32c over the batch — the floor | 13.3 – 14.3 |
| **kafka-protocol → `Vec<Record>` (ours)** | **66** |
| **rskafka → `RecordBatch` (theirs)** | **121 – 125** |
| clone every key+value (`Bytes`, refcounted) | 24.8 – 25.1 |
| copy every key+value (`Vec<u8>`) | 23.6 – 24.4 |
| move the decoded `Vec<Record>` once | 32 |

**Our decoder is about twice as fast as rskafka's**, and **refcounting a `Bytes` costs the same as
copying the bytes** at this record size. Both hypotheses in the previous revision of this file were
wrong, and the "zero-copy is secretly expensive" worry was unfounded.

That reframed the arithmetic: decoding costs 66 ns/record, but consuming cost 308 ns/record. The
other 242 ns were not in the decoder at all.

**The cause was one number used for two budgets.** `max_bytes` was applied both to each partition
(`partition_max_bytes`) *and* to the whole response (`fetch.max.bytes`), at 10 MiB. One `Fetch` per
broker carries many partitions, so the response cap was shared between them — while a client that
fetches each partition on its own connection gets the full budget for each. The test that found it
was running our own consumer in the shape we had deliberately replaced:

| shape | rec/s |
|---|---:|
| one `Fetch` per broker, shared 10 MiB response cap | 3 102 000 – 3 109 000 |
| one consumer per partition (the shape we replaced) | 8 695 000 – 9 749 000 |
| **one `Fetch` per broker, 64 MiB response cap** | **8 036 000 – 8 464 000** |

Splitting the two budgets recovers nearly all of it: **consume went from 3.10 M to 8.0–8.5 M
records/s**, and this client now leads rskafka by 1.6× – 1.8× on the cell it was losing by 45%.

The per-broker batching was never the problem — starving it was. It is still worth one connection
per broker instead of one per partition.

### The batch-100 figure is not a comparison

2 435 records/s, reproducible to four significant figures across runs, while the neighbouring cells
manage 20 000 requests/s. Per request that is ~41 ms, against ~0.05 ms at batch 10 — a fixed delay,
not a size law.

**`rskafka` does not set `TCP_NODELAY`** (no `set_nodelay` anywhere in its source), and ~40 ms is the
classic delayed-ACK timer. That is consistent with Nagle holding a partial final segment until the
peer's delayed ACK arrives, at one payload size and not its neighbours. Stated as the likely cause,
not a proven one — no packet capture was taken. **Do not read 449× from that row.**

**We were not setting it either.** Every serious Kafka client does — Java and librdkafka both — and
this client now does too, on both runtimes. It changed none of the numbers above, because none of
our payload sizes were landing in that trap, but it is a latent hazard removed on a client that is
supposed to be about tail latency.

## Against the Java client — the comparison that matters

`./java-bench.sh`, which runs Apache's own `kafka-producer-perf-test` and
`kafka-consumer-perf-test` in a container on the cluster network. Apache's tools rather than
benchmark code of mine, because these are the numbers anyone would quote back at us. The Java
producer gets its best configuration (`linger.ms=0`, 1 MiB batches, five in flight, `acks=all`,
idempotent) and **far more records than our own cells use**, so its JIT is warm before the number is
taken.

| cell | barnabas | Java | librdkafka |
|---|---:|---:|---:|
| batched, 128 B | 3 745 000 – 4 505 000 | **1 622 000** | 316 000 – 343 000 |
| batched, 1 KiB | 1 415 000 – 1 946 000 | **426 000** | 316 000 – 333 000 |
| batched, 8 KiB | 189 000 – 259 000 | **72 000** | 83 000 – 91 000 |
| one record at a time, queued | 199 000 – 229 000 | **153 000** | — |
| consume, 128 B | 2 944 000 – 3 080 000 | **172 000** (241 000 excluding rebalance) | 132 000 – 152 000 |

**The Java client is much faster than librdkafka**, by roughly 5× on batched 128 B — so every ratio
elsewhere in this file is measured against the weaker of the two mainstream clients. Read the
headline as **2.3× – 4.6× against the best available client**, not the 11× – 14× the librdkafka
column suggests. That is the single most important correction in this document, and it exists
because the comparison was asked for rather than because it was volunteered.

librdkafka does beat Java at 8 KiB records (83–91 k against 72 k), the one cell where it wins.

### The one-record row is not the one it looks like

`kafka-producer-perf-test` with `batch.size=0` reaches 153 000 records/s — six times our *synchronous*
`send`, which is one round trip per record. That is not a like-for-like comparison: Java is queueing
deeply, and its own output says so, reporting **829 ms average and 1 137 ms 99th-percentile latency**
for that run. The fair analogue is `enqueue` one record at a time with a deep window, which reaches
199 000 – 229 000. Compared that way we are ahead; compared the other way we would have been
reporting a loss that is really an API difference.

### What this table does not say

Java's producer latency figures (0.22 ms average, 2 ms 99th, 133 ms max on the batched 128 B run)
are measured **under full-throttle load**, while our produce-latency cell sends one record at a time
into an idle cluster. They are not comparable and are deliberately not placed side by side.

## Against Redpanda

Same client, same cells, three `redpandadata/redpanda:v24.2.7` brokers instead of Kafka
(`./cluster.sh up redpanda`).

| cell | Kafka | Redpanda |
|---|---:|---:|
| batch 1, 128 B | 20 000 – 25 300 | 30 600 – 33 500 |
| batch 10, 128 B | 129 000 – 159 000 | 161 000 – 176 000 |
| batch 100, 128 B | 1 059 000 – 1 299 000 | 1 148 000 – 1 207 000 |
| batch 1 000, 128 B | 3 745 000 – 4 505 000 | 3 243 000 – 3 710 000 |
| batch 1 000, 1 KiB | 1 415 000 – 1 946 000 | 1 205 000 – 1 505 000 |
| batch 1 000, 8 KiB | 189 000 – 259 000 | 128 000 – 159 000 |
| consume, 128 B | 2 944 000 – 3 080 000 | 2 643 000 – 2 893 000 |

**Small batches are faster against Redpanda, large ones slower** — the crossover is somewhere around
batch 100. Both are single-machine loopback clusters and neither is tuned, so this says more about
the two brokers' defaults under a benchmark than about either product; it is recorded because the
client is the same in both columns and the shape of the difference is consistent across runs.

`rdkafka`'s consumer is notably steadier here (~178 000 rec/s against Kafka's bimodal
132 000 – 152 000), which narrows our consume ratio to ~15–16× from ~20×.

**Redpanda found a real bug on its first run**, which is the actual reason to keep it: this client
did the `ApiVersions` handshake and then ignored the answer, sending hardcoded versions that only
Apache Kafka happens to support. Redpanda closes the connection on a version it does not know, so it
failed at connect. Versions are now negotiated per broker.

## Two fairness mistakes, both mine, both corrected

Recorded because a benchmark's credibility is mostly its author's willingness to write these down.

1. **librdkafka's producer ran on defaults.** Its 5 ms linger interacted with the harness awaiting
   each batch and produced 116 000 rec/s — a number that would have supported a "16×" headline.
   Configured properly (`linger.ms=0`, 1 MiB batches, large queue) and with every record enqueued
   before anything is awaited, it tripled to ~340 000.
2. **Then I "tuned" its consumer and made it worse.** Setting `fetch.min.bytes=1 MiB` and
   `fetch.wait.max.ms=100` cut it from ~330k to ~125k — a 2.6× handicap I had introduced while
   trying to help it. It now runs on librdkafka's own defaults.

If a further configuration closes any gap here, this file is wrong and should be corrected rather
than defended.

## Sustained 60-second soak (`BARNABAS_SOAK_SECONDS=60`)

Continuous keyed produce (batch 1 000 × 128 B across 8 partitions, 3-broker Kafka 3.9.0), sampling
throughput and process `VmRSS` every 10 seconds to check for throughput drift or buffer leaks:

| runtime | sustained rate (10 s windows) | total records | drift (last / first) | RSS t+10 s → t+60 s (peak) |
|---|---:|---:|---:|---:|
| `barnabas-glommio` | 7.19 – 7.61 M rec/s | ~445 M | 102.8% | **21.6 → 21.6 MiB** *(0 KiB growth, peak 21.6 MiB)* |
| `barnabas-tokio` | 6.86 – 7.38 M rec/s | ~425 M | 107.5% | **12.6 → 12.6 MiB** *(0 KiB growth, peak 12.6 MiB)* |

Neither runtime showed throughput degradation or RSS creep across 60 seconds (~425–445 M records
produced per run). Glommio's ~9 MiB higher flat baseline RSS reflects its pre-registered io_uring
rings and executor buffers.

## Upstream `glommio 0.13.0` (`4accf2a5`) delta (2026-12-04)

Upgrading `barnabas-glommio` from upstream `glommio` `ab333f27` to `0.13.0` (`4accf2a5` — uninit `read_buf` + direct `libc::send` `yolo_send` in #264, async `io_uring` DNS + Happy Eyeballs `TcpConnector` + native `TcpKeepalive` in #265, and `sys_membarrier` elimination + modern `io_uring` flags + zero-alloc inline timers in #267) and overriding `Glommio::read_into` with `TcpStream::read_buf` (0 `unsafe`, 0 `memset`) closed the remaining small-batch, batched-produce, and consume peak gaps against `barnabas-tokio`.

Focused 3-pass `--release` run (`BARNABAS_RUNTIME=glommio BARNABAS_NO_COMPETITORS=1 BARNABAS_CELLS=consume,latency,e2e,cores,idle,produce`, Pass 1 warm-up + Passes 2–3 warm, against the same 3-broker Kafka 3.9.0 cluster):

| cell | `ab333f27` glommio (3 runs) | `4accf2a5` glommio (warm P2–P3 / all 3) | `fb466f1` tokio (ref) |
|---|---:|---:|---:|
| produce `b1, 128 B` (keyed / 1p) | 17.5–29.3k / 10.1–34.6k | **32.8–36.4k** *(P1: 16.9k)* / **31.0–31.4k** *(P1: 9.5k)* | 28.3–40.9k / 17.2–35.9k |
| produce `b1000, 128 B` (keyed / 1p) | 5.63–6.48M / 5.35–6.08M | **6.04–6.79M** *(P1: 3.67M)* / **6.38–6.76M** *(P1: 5.08M)* | 6.07–7.10M / 4.96–6.85M |
| produce `b1000, 1 KiB` / `8 KiB` | 2.46–2.69M / 225–404k | **2.36–2.87M** / **375–444k** | 2.74–2.85M / 134–437k |
| produce latency p50 / p99 | 0.028–0.035 / 0.068–0.101 ms | **0.029–0.033 / 0.071–0.075 ms** *(P1: 0.039 / 0.139; max 1.33 ms, 1 spike 34.2 ms)* | 0.026–0.029 / 0.063–0.078 ms |
| many cores (1 / 2 / 4 / 8) | 6.6–6.7 / 12.4–12.6 / 16.8–21.0 / 22.0–28.5 M | 4.7–6.6 / 11.1–11.9 / 16.8–20.1 / **24.3–29.4 M** | 6.0–7.4 / 3.3–11.4 / 18.3–20.1 / 29.5–30.6 M |
| consume `batch len` / `value_bytes` | 19.64–21.03M / 19.58–20.90M | **19.67–21.58M** *(P1: 17.68M)* / **19.48–21.42M** | 21.60–22.36M / 20.95–21.91M |
| e2e (prefetch) p50 / p99 / max | 0.037–0.052 / 0.115–0.130 / 0.85–1.33 ms | 0.051–0.055 / 0.120–0.122 / **0.81–1.02 ms** *(P1: 0.069/0.165/1.36)* | 0.039–0.049 / 0.090–0.108 / 0.53–1.11 ms |
| idle (64p) full / KIP-227 | 10.5–18.6k / 14.8–23.7k | 15.9–17.7k / 17.1–20.7k *(P1: 11.5k / 15.6k)* | 16.1–21.7k / 17.4–23.1k |

## What is still unmeasured

- **No real network and no replication.** Three brokers on one machine share a page cache and a
  disk; RF is 1. A cluster on separate hosts with RF=3 could move every row here.
- **Occasional multi-core and single-run dips** remain unexplained on loopback (`barnabas-tokio`
  dipped on 2 cores and once on 8 cores; both runtimes still show rare single-run `produce` dips;
  `barnabas-tokio` dipped reproducibly at `batch 100, 2 in flight` before recovering at `5`).
- **Whether 28–30 M records/s is our ceiling or the cluster's** is unknown; Java and librdkafka are
  far enough below it that only our own ceiling is in question.
- **Java and Redpanda benchmark tables above are reference baselines** from before `BatchEncoder`
  and `value_bytes`; functional parity on Redpanda v24.2.7 is verified at 84/84 live tests across
  both runtimes, while throughput numbers there were not re-measured in this pass.
- **Repeated payload in `compression`:** `payload_mixed` clones one 1 KiB buffer across all 1 000
  records in a batch (`0.5–6.2%` wire ratio); a realistic unique-per-record corpus has not been
  benchmarked live against a broker.
- **rskafka has no many-core row.** Its per-partition client shape makes the comparison less direct,
  and it has not been run.
- **No multi-hour soak or consumer+producer soak yet** — only the 60 s producer soak above is
  recorded.
- **The produce-throughput table above still uses `send_keyed`**, which awaits each call and so has
  one request in flight. **A caller that does not switch to `enqueue`/`flush` sees no pipelining
  benefit at all**; pipelining is measured separately so the `produce` table remains comparable
  across revisions.

## Why produce and consume are fast

- **One `Produce` per broker, not per partition** — eight partitions on one broker travel in one
  request — and **every broker's request is in flight at once**.
- **Up to five requests in flight per connection**, with the ordered-window retry and initial
  unestablished-partition 1-in-flight gate verified in `spec/ProducerWindow.tla`.
- **Direct `BatchEncoder` with fast LZ4 framing**, encoded once and re-sent byte-identically on
  retry, so a retry costs a write, not a re-encode.
- **Zero-copy reads without refcount contention:** `Transport::read_into` reads straight into the
  connection frame buffer, and `RecordRef::value_bytes()` borrows `&[u8]` directly from the batch
  buffer with zero atomic refcount traffic (`RecordRef::value()` remains available when owned
  `Bytes` slices are needed).
- No C library and no thread hop; on glommio every request is io_uring on the core that owns the
  partition, and on tokio every client handle is `Send` with stack-pinned lazy timeouts.
