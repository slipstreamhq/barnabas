# Specification

`ProducerWindow.tla` models the transactional, idempotent producer's in-flight
window, modular sequence wraparound, ambiguous transport drops, broker dedup
cache, and transaction boundaries (`staged` + `pending` across `CommitTxn` /
`AbortTxn`):

1. **Contiguous-prefix retirement**: retire only the contiguous leading run of
   successes; re-send everything behind a failure in order.
2. **Ambiguous transport drops (`TransportDrop`) + bounded dedup cache
   (`DedupWindow`)**: the broker may durably persist `m ∈ 0..w` batches before
   dropping the socket. On retry, the client retires `DUPLICATE_SEQUENCE_NUMBER`
   only for wire-attempted batches present in the broker's bounded cache.
   Because `MaxInFlight <= DedupWindow`, a retry window can never evict its own
   oldest batch from the broker's cache.
3. **Modular sequence wraparound (`SeqMod`)**: both client and broker advance
   sequences via `(s + c) % SeqMod`, matching Kafka's mod-`2^31` sequence space
   (`barnabas_core::producer::next_seq`).
4. **Transaction boundaries (`BeginTxn` / `StageBatch` / `PromoteStaged` /
   `CommitTxn` / `AbortTxn`)**: `CommitTxn` flushes both `staged` and `pending`
   before `EndTxn(true)`; `AbortTxn` drops `staged` and `pending`, rewinding
   un-attempted sequences or bumping the producer epoch (KIP-360) if any batch
   was already put on the wire.
5. **Initial empty `ProducerStateEntry` gate (`clientEstablished` /
   `brokerHasState`)**: real Apache Kafka 3.9+ accepts any initial
   `baseSequence` when `ProducerStateEntry` is empty (`~brokerHasState`). If a
   client pipelines `w >= 2` batches onto an unestablished partition and batch 1
   fails (`UNKNOWN_TOPIC_OR_PARTITION` / `NOT_LEADER_OR_FOLLOWER`), trailing
   batch 2 arrives after the partition loads and is durably appended out of
   order. Gating `w = 1` until `clientEstablished` (reset on epoch bump,
   metadata refresh, or transient failure) guarantees
   `clientEstablished => brokerHasState`.

`barnabas-client`'s adversarial tests check hand-chosen scenarios; this checks
every reachable interleaving within the bounds in `ProducerWindow.cfg`
(`MaxBatches = 5, MaxInFlight = 3, DedupWindow = 3, SeqMod = 4, MaxFailures = 2`
— verified with TLC 2.19: **77,541** states generated, **31,293** distinct
states, depth **28**, 0 errors across 5 safety invariants and liveness).

## Running it

No JDK is needed on the host; any container with one will do.

```sh
curl -sLO https://github.com/tlaplus/tlaplus/releases/latest/download/tla2tools.jar
podman run --rm -v "$PWD":/spec:z -w /tmp docker.io/apache/kafka:3.9.0 \
  sh -c "cp /spec/*.tla /spec/*.cfg /spec/tla2tools.jar /tmp/ && \
         java -cp tla2tools.jar tlc2.TLC -workers 4 ProducerWindow"
```

## Invariants & liveness checked

- `NeverFalselyFenced`: the broker never rejects a batch with an unexplained
  sequence error or dedup-cache miss.
- `LogStrictlyIncreasingNoDuplicates`: broker log entries have strictly
  increasing unique batch ids (no duplicates or reordering across retries,
  `TransportDrop`, or `SeqMod` wraparound).
- `CommittedLogMatchesCommittedTxns`: the READ_COMMITTED view of the broker log
  equals the exact sequence of batches produced in committed transactions (no
  dropped staged/pending batches on commit; no aborted batches leaking into
  later committed transactions).
- `TxnOutcomeDisjoint`: no transaction is both committed and aborted.
- `EstablishedImpliesBrokerHasState`: the client never pipelines (`w > 1`)
  unless the broker already holds a non-empty `ProducerStateEntry` for the
  current epoch (`clientEstablished => brokerHasState`).
- `AllEventuallyTerminated` (liveness under `WF_vars(Progress)`): every batch
  is processed and the producer reaches a quiescent `Ready` state.

## Confirming it can fail

A specification that cannot fail proves nothing. Six mutations (documented at
the bottom of `ProducerWindow.tla`) each yield immediate counterexamples:

1. **`MaxInFlight = 4` > `DedupWindow = 3`** → violates `NeverFalselyFenced`
   (an ambiguous `TransportDrop` persisting 4 batches evicts batch 1 from the
   broker's 3-batch dedup cache).
2. **Retiring behind a failure** → violates `CommittedLogMatchesCommittedTxns`
   (silent gap).
3. **`CommitTxn` without flushing `staged`** → violates
   `CommittedLogMatchesCommittedTxns` (dropped batch).
4. **`AbortTxn` without clearing `pending`** → violates
   `CommittedLogMatchesCommittedTxns` (aborted batch stamped under next
   committed transaction).
5. **`AbortTxn` after `TransportDrop` without bumping epoch** → violates
   `NeverFalselyFenced` on the next transaction.
6. **Pipeline onto an unestablished partition (drop `IF clientEstablished` gate
   in `SendWindow`)** → fails at State 8: `k = 0` lets `ProcessTrailing` append
   batch 2 onto an empty `ProducerStateEntry` (`~brokerHasState`), violating
   `NeverFalselyFenced` and `LogStrictlyIncreasingNoDuplicates`.

## Scope

Single-partition sequencing, broker dedup window, modular sequence wraparound,
and client transaction buffers (`staged` / `pending`). Broker-side replication
and coordinator state machines are specified elsewhere:
[Vanlightly/kafka-tlaplus](https://github.com/Vanlightly/kafka-tlaplus) covers
ISR replication and KRaft, and his
[Kafka transactions series](https://jack-vanlightly.com/analyses/2024/12/3/verifying-kafka-transactions-diary-entry-2-writing-an-initial-tla-spec)
models the transaction coordinator.
