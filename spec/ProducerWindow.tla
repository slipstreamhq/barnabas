---------------------------- MODULE ProducerWindow ----------------------------
(***************************************************************************)
(* The transactional, idempotent producer's in-flight window, modular       *)
(* sequence wraparound, ambiguous transport drops, and transaction boundary *)
(* rules.                                                                   *)
(*                                                                          *)
(* Kafka lets a client keep several `Produce` requests in flight on one     *)
(* connection (up to 5 with idempotence, matching the broker's 5-batch      *)
(* deduplication cache). Because the broker processes a connection's        *)
(* requests in order, a partition's batches arrive in sequence while        *)
(* pipelined -- but recovery must obey four coupled rules:                  *)
(*                                                                          *)
(*   1. Contiguous-prefix retirement: retire only the contiguous leading    *)
(*      run of successes; re-send everything behind a failure in order.     *)
(*   2. Ambiguous transport drops + bounded dedup cache (`DedupWindow`):    *)
(*      if the broker persists m <= w batches and drops the socket before   *)
(*      replying, the client retires 0 batches and re-sends all w marked    *)
(*      `attempted = TRUE`. The broker deduplicates retries present in its  *)
(*      bounded cache (returning DUPLICATE_SEQUENCE_NUMBER), which the      *)
(*      client retires ONLY when `attempted = TRUE`. Setting                *)
(*      `MaxInFlight > DedupWindow` overflows the cache and violates        *)
(*      `NeverFalselyFenced`.                                               *)
(*   3. Modular sequence wraparound (`SeqMod`): both client and broker      *)
(*      advance sequence numbers modulo `SeqMod` (`NextSeq`), matching      *)
(*      Kafka's mod-2^31 sequence space (`barnabas_core::producer::next_seq`*)
(*      with `MaxInFlight <= DedupWindow < SeqMod`).                        *)
(*   4. Transaction boundaries (`staged` + `pending`):                      *)
(*      - `CommitTxn` requires both `staged` and `pending` to be flushed    *)
(*        before `EndTxn(true)`.                                            *)
(*      - `AbortTxn` drops `staged` and `pending` so aborted batches never  *)
(*        leak into a subsequent transaction (where the broker would stamp  *)
(*        them with the new active transaction id). Un-attempted `pending`  *)
(*        batches rewind `clientSeq`; wire-attempted `pending` batches bump *)
(*        the producer epoch (KIP-360) after `EndTxn(false)`.               *)
(*   5. Initial empty `ProducerStateEntry` gate (`clientEstablished` /      *)
(*      `brokerHasState`, #49): real Apache Kafka 3.9+ accepts ANY initial  *)
(*      `baseSequence` when `ProducerStateEntry` is empty (`~brokerHasState`*).
(*      If a client pipelines `w >= 2` batches onto an unestablished        *)
(*      partition and batch 1 fails (`UNKNOWN_TOPIC_OR_PARTITION` /         *)
(*      `NOT_LEADER_OR_FOLLOWER`), trailing batch 2 arrives after the       *)
(*      partition loads and is durably appended out of order! Gating        *)
(*      `w = 1` until `clientEstablished` (reset on epoch bump and metadata *)
(*      refresh) guarantees `clientEstablished => brokerHasState`.          *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    MaxBatches,   \* total batches created across all transactions
    MaxInFlight,  \* client pipelining window (Kafka: 5)
    DedupWindow,  \* broker per-producer dedup cache capacity (Kafka: 5)
    SeqMod,       \* modular sequence space (must satisfy DedupWindow < SeqMod)
    MaxFailures   \* bound on injected transient errors and transport drops

VARIABLES
    nextId,            \* next unique batch id (1..MaxBatches+1)
    txnId,             \* monotonically increasing transaction number
    txnState,          \* "Ready" or "InTxn"
    staged,            \* locally buffered batch ids not yet assigned sequences
    pending,           \* encoded batches waiting for ack (sequence-ordered)
    clientSeq,         \* producer's next sequence number in 0..(SeqMod-1)
    clientEpoch,       \* producer's current epoch
    clientEstablished, \* TRUE once client saw >=1 ack for current epoch/leader
    log,               \* broker durable log of [id, seq, txn, epoch]
    brokerSeq,         \* broker's expected next sequence for brokerEpoch
    brokerEpoch,       \* broker's active producer epoch
    brokerHasState,    \* TRUE once broker has a non-empty ProducerStateEntry
    dedupCache,        \* broker's bounded cache of last DedupWindow [epoch, seq]
    committedTxns,     \* set of transaction ids committed by EndTxn(true)
    abortedTxns,       \* set of transaction ids aborted by EndTxn(false)
    expectedCommitted, \* ground-truth sequence of batch ids in committed txns
    txnProduced,       \* batch ids produced by caller in the open transaction
    failures,          \* count of injected transient errors / transport drops
    fenced             \* TRUE if broker ever sees an unexplained sequence error

vars == <<
    nextId, txnId, txnState, staged, pending, clientSeq, clientEpoch,
    clientEstablished, log, brokerSeq, brokerEpoch, brokerHasState, dedupCache,
    committedTxns, abortedTxns, expectedCommitted, txnProduced, failures, fenced
>>

Min(a, b) == IF a < b THEN a ELSE b

\* Kafka's modular sequence increment: (s + c) % SeqMod.
NextSeq(s, c) == (s + c) % SeqMod

TrimDedup(q) ==
    IF Len(q) > DedupWindow
    THEN SubSeq(q, Len(q) - DedupWindow + 1, Len(q))
    ELSE q

InDedup(cache, ep, sq) ==
    \E i \in 1..Len(cache) : cache[i].epoch = ep /\ cache[i].seq = sq

AnyAttempted(q) ==
    \E i \in 1..Len(q) : q[i].attempted

(***************************************************************************)
(* Broker processing of a leading prefix `bs` of a pipelined window under   *)
(* the currently open transaction `activeTxn`.                              *)
(*                                                                          *)
(* Mirrors real Apache Kafka 3.9+ `ProducerStateManager`: when              *)
(* `~bHasState`, ANY initial `baseSequence` is accepted and creates the     *)
(* broker's `ProducerStateEntry`.                                           *)
(***************************************************************************)
RECURSIVE ProcessPrefix(_, _, _, _, _, _, _)
ProcessPrefix(bs, activeTxn, bLog, bSeq, bEpoch, bDedup, bHasState) ==
    IF Len(bs) = 0 THEN
        [log |-> bLog, seq |-> bSeq, dedup |-> bDedup, hasState |-> bHasState, ok |-> TRUE]
    ELSE
        LET b == Head(bs)
            rest == Tail(bs)
        IN IF b.epoch # bEpoch THEN
               [log |-> bLog, seq |-> bSeq, dedup |-> bDedup, hasState |-> bHasState, ok |-> FALSE]
           ELSE IF ~bHasState THEN
               ProcessPrefix(
                   rest,
                   activeTxn,
                   Append(bLog, [id |-> b.id, seq |-> b.seq, txn |-> activeTxn, epoch |-> b.epoch]),
                   NextSeq(b.seq, 1),
                   bEpoch,
                   TrimDedup(Append(bDedup, [epoch |-> b.epoch, seq |-> b.seq])),
                   TRUE
               )
           ELSE IF b.seq = bSeq THEN
               ProcessPrefix(
                   rest,
                   activeTxn,
                   Append(bLog, [id |-> b.id, seq |-> b.seq, txn |-> activeTxn, epoch |-> b.epoch]),
                   NextSeq(bSeq, 1),
                   bEpoch,
                   TrimDedup(Append(bDedup, [epoch |-> b.epoch, seq |-> b.seq])),
                   TRUE
               )
           ELSE IF b.attempted /\ InDedup(bDedup, b.epoch, b.seq) THEN
               \* Retried batch still in broker's bounded dedup cache (code 46):
               \* broker does not append a duplicate, client retires it.
               ProcessPrefix(rest, activeTxn, bLog, bSeq, bEpoch, bDedup, TRUE)
           ELSE
               \* Unexplained sequence gap, un-attempted duplicate, or cache eviction.
               [log |-> bLog, seq |-> bSeq, dedup |-> bDedup, hasState |-> bHasState, ok |-> FALSE]

(***************************************************************************)
(* Trailing batches `k+2 .. w` arriving on the same connection AFTER batch  *)
(* `k+1` failed with a definite non-append error (`UNKNOWN_TOPIC_OR_PARTITION` *)
(* / `NOT_LEADER_OR_FOLLOWER`). When `~bHasState`, real Apache Kafka 3.9+   *)
(* accepts trailing batches out of order onto the empty `ProducerStateEntry`! *)
(***************************************************************************)
RECURSIVE ProcessTrailing(_, _, _, _, _, _, _)
ProcessTrailing(bs, activeTxn, bLog, bSeq, bEpoch, bDedup, bHasState) ==
    IF Len(bs) = 0 THEN
        [log |-> bLog, seq |-> bSeq, dedup |-> bDedup, hasState |-> bHasState]
    ELSE
        LET b == Head(bs)
            rest == Tail(bs)
        IN IF b.epoch = bEpoch /\ ~bHasState THEN
               ProcessTrailing(
                   rest,
                   activeTxn,
                   Append(bLog, [id |-> b.id, seq |-> b.seq, txn |-> activeTxn, epoch |-> b.epoch]),
                   NextSeq(b.seq, 1),
                   bEpoch,
                   TrimDedup(Append(bDedup, [epoch |-> b.epoch, seq |-> b.seq])),
                   TRUE
               )
           ELSE IF b.epoch = bEpoch /\ b.seq = bSeq THEN
               ProcessTrailing(
                   rest,
                   activeTxn,
                   Append(bLog, [id |-> b.id, seq |-> b.seq, txn |-> activeTxn, epoch |-> b.epoch]),
                   NextSeq(bSeq, 1),
                   bEpoch,
                   TrimDedup(Append(bDedup, [epoch |-> b.epoch, seq |-> b.seq])),
                   TRUE
               )
           ELSE
               ProcessTrailing(rest, activeTxn, bLog, bSeq, bEpoch, bDedup, bHasState)

Init ==
    /\ nextId = 1
    /\ txnId = 0
    /\ txnState = "Ready"
    /\ staged = << >>
    /\ pending = << >>
    /\ clientSeq = 0
    /\ clientEpoch = 0
    /\ clientEstablished = FALSE
    /\ log = << >>
    /\ brokerSeq = 0
    /\ brokerEpoch = 0
    /\ brokerHasState = FALSE
    /\ dedupCache = << >>
    /\ committedTxns = {}
    /\ abortedTxns = {}
    /\ expectedCommitted = << >>
    /\ txnProduced = << >>
    /\ failures = 0
    /\ fenced = FALSE

BeginTxn ==
    /\ ~fenced
    /\ txnState = "Ready"
    /\ nextId <= MaxBatches
    /\ txnState' = "InTxn"
    /\ txnId' = txnId + 1
    /\ txnProduced' = << >>
    /\ UNCHANGED <<
           nextId, staged, pending, clientSeq, clientEpoch, clientEstablished,
           log, brokerSeq, brokerEpoch, brokerHasState, dedupCache,
           committedTxns, abortedTxns, expectedCommitted, failures, fenced
       >>

StageBatch ==
    /\ ~fenced
    /\ txnState = "InTxn"
    /\ nextId <= MaxBatches
    /\ staged' = Append(staged, nextId)
    /\ txnProduced' = Append(txnProduced, nextId)
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<
           txnId, txnState, pending, clientSeq, clientEpoch, clientEstablished,
           log, brokerSeq, brokerEpoch, brokerHasState, dedupCache,
           committedTxns, abortedTxns, expectedCommitted, failures, fenced
       >>

PromoteStaged ==
    /\ ~fenced
    /\ txnState = "InTxn"
    /\ Len(staged) > 0
    /\ LET batch == [
               id |-> Head(staged),
               seq |-> clientSeq,
               epoch |-> clientEpoch,
               attempted |-> FALSE
           ]
       IN /\ staged' = Tail(staged)
          /\ pending' = Append(pending, batch)
          /\ clientSeq' = NextSeq(clientSeq, 1)
    /\ UNCHANGED <<
           nextId, txnId, txnState, clientEpoch, clientEstablished,
           log, brokerSeq, brokerEpoch, brokerHasState, dedupCache,
           committedTxns, abortedTxns, expectedCommitted, txnProduced,
           failures, fenced
       >>

(***************************************************************************)
(* Normal pipelined window round trip.                                      *)
(*                                                                          *)
(* Unestablished partitions are gated to `w = 1` until an ack proves the    *)
(* broker has created a `ProducerStateEntry`. `k` leading batches succeed;  *)
(* if `k < w`, batch `k + 1` hits a transient error and trailing batches    *)
(* `k + 2 .. w` still reach the broker on the same connection.              *)
(***************************************************************************)
SendWindow ==
    /\ ~fenced
    /\ txnState = "InTxn"
    /\ Len(pending) > 0
    /\ LET w == IF clientEstablished THEN Min(MaxInFlight, Len(pending)) ELSE 1 IN
       \E k \in 0..w :
          /\ k = w \/ failures < MaxFailures
          /\ LET res1 == ProcessPrefix(SubSeq(pending, 1, k), txnId, log, brokerSeq, brokerEpoch, dedupCache, brokerHasState)
                 res == IF k + 2 <= w /\ res1.ok
                        THEN ProcessTrailing(SubSeq(pending, k + 2, w), txnId, res1.log, res1.seq, brokerEpoch, res1.dedup, res1.hasState)
                        ELSE [log |-> res1.log, seq |-> res1.seq, dedup |-> res1.dedup, hasState |-> res1.hasState]
             IN
             /\ log' = res.log
             /\ brokerSeq' = res.seq
             /\ dedupCache' = res.dedup
             /\ brokerHasState' = res.hasState
             /\ fenced' = ~res1.ok
             /\ clientEstablished' =
                    IF k = w /\ res1.ok THEN TRUE
                    ELSE IF k < w THEN FALSE
                    ELSE clientEstablished
             /\ pending' =
                    IF Len(pending) = k THEN << >>
                    ELSE [i \in 1..(Len(pending) - k) |->
                             IF i <= (w - k)
                             THEN [pending[k + i] EXCEPT !.attempted = TRUE]
                             ELSE pending[k + i]]
             /\ failures' = IF k < w THEN failures + 1 ELSE failures
    /\ UNCHANGED <<
           nextId, txnId, txnState, staged, clientSeq, clientEpoch,
           brokerEpoch, committedTxns, abortedTxns, expectedCommitted, txnProduced
       >>

(***************************************************************************)
(* Ambiguous transport drop: the broker durably appends `m \in 0..w`        *)
(* leading batches and closes the socket before replying. The client gets   *)
(* an I/O error, retires 0 batches, marks all `w` batches `attempted`, and  *)
(* re-sends them on a fresh connection.                                     *)
(***************************************************************************)
TransportDrop ==
    /\ ~fenced
    /\ txnState = "InTxn"
    /\ Len(pending) > 0
    /\ failures < MaxFailures
    /\ LET w == IF clientEstablished THEN Min(MaxInFlight, Len(pending)) ELSE 1 IN
       \E m \in 0..w :
          LET res == ProcessPrefix(SubSeq(pending, 1, m), txnId, log, brokerSeq, brokerEpoch, dedupCache, brokerHasState) IN
          /\ log' = res.log
          /\ brokerSeq' = res.seq
          /\ dedupCache' = res.dedup
          /\ brokerHasState' = res.hasState
          /\ fenced' = ~res.ok
          /\ pending' =
                 [i \in 1..Len(pending) |->
                     IF i <= w
                     THEN [pending[i] EXCEPT !.attempted = TRUE]
                     ELSE pending[i]]
          /\ failures' = failures + 1
    /\ UNCHANGED <<
           nextId, txnId, txnState, staged, clientSeq, clientEpoch,
           clientEstablished, brokerEpoch, committedTxns, abortedTxns,
           expectedCommitted, txnProduced
       >>

\* `commit_transaction` flushes both `staged` and `pending` before `EndTxn(true)`.
CommitTxn ==
    /\ ~fenced
    /\ txnState = "InTxn"
    /\ Len(txnProduced) > 0
    /\ Len(staged) = 0
    /\ Len(pending) = 0
    /\ txnState' = "Ready"
    /\ committedTxns' = committedTxns \cup {txnId}
    /\ expectedCommitted' = expectedCommitted \o txnProduced
    /\ txnProduced' = << >>
    /\ UNCHANGED <<
           nextId, txnId, staged, pending, clientSeq, clientEpoch,
           clientEstablished, log, brokerSeq, brokerEpoch, brokerHasState,
           dedupCache, abortedTxns, failures, fenced
       >>

\* `abort_transaction` drops `staged` and `pending`; rewinds un-attempted
\* sequences or bumps epoch (KIP-360) if any pending batch was wire-attempted.
AbortTxn ==
    /\ ~fenced
    /\ txnState = "InTxn"
    /\ Len(txnProduced) > 0
    /\ txnState' = "Ready"
    /\ abortedTxns' = abortedTxns \cup {txnId}
    /\ staged' = << >>
    /\ pending' = << >>
    /\ txnProduced' = << >>
    /\ IF AnyAttempted(pending) THEN
           /\ clientEpoch' = clientEpoch + 1
           /\ brokerEpoch' = brokerEpoch + 1
           /\ clientSeq' = 0
           /\ brokerSeq' = 0
           /\ dedupCache' = << >>
           /\ clientEstablished' = FALSE
           /\ brokerHasState' = FALSE
       ELSE
           /\ clientSeq' = IF Len(pending) > 0 THEN pending[1].seq ELSE clientSeq
           /\ UNCHANGED <<clientEpoch, brokerEpoch, brokerSeq, dedupCache, clientEstablished, brokerHasState>>
    /\ UNCHANGED <<
           nextId, txnId, log, committedTxns, expectedCommitted, failures, fenced
       >>

Done ==
    /\ ~fenced
    /\ txnState = "Ready"
    /\ nextId > MaxBatches
    /\ UNCHANGED vars

Progress ==
    \/ BeginTxn
    \/ StageBatch
    \/ PromoteStaged
    \/ SendWindow
    \/ CommitTxn

Next ==
    \/ Progress
    \/ TransportDrop
    \/ AbortTxn
    \/ Done

Spec == Init /\ [][Next]_vars /\ WF_vars(Progress)

(***************************************************************************)
(* Safety invariants                                                        *)
(***************************************************************************)

\* With MaxInFlight <= DedupWindow < SeqMod and proper abort/retry rules,
\* the broker never rejects a batch with an unexplained sequence error.
NeverFalselyFenced == ~fenced

\* Every entry written to the broker log has a strictly increasing unique id:
\* no duplicates (even across TransportDrop + dedup + wraparound) and no
\* reordering.
LogStrictlyIncreasingNoDuplicates ==
    \A i, j \in 1..Len(log) : i < j => log[i].id < log[j].id

\* READ_COMMITTED view of the broker log matches the exact sequence of batches
\* the caller produced in committed transactions: no staged/pending batch is
\* dropped on commit, and no aborted batch leaks into a later committed txn.
RECURSIVE FilterCommitted(_)
FilterCommitted(s) ==
    IF Len(s) = 0 THEN << >>
    ELSE IF Head(s).txn \in committedTxns
         THEN << Head(s).id >> \o FilterCommitted(Tail(s))
         ELSE FilterCommitted(Tail(s))

CommittedLogMatchesCommittedTxns ==
    FilterCommitted(log) = expectedCommitted

\* No transaction is both committed and aborted.
TxnOutcomeDisjoint ==
    committedTxns \cap abortedTxns = {}

\* The client never pipelines (`w > 1`) unless the broker already holds a
\* non-empty `ProducerStateEntry` for the current epoch (#49).
EstablishedImpliesBrokerHasState ==
    clientEstablished => brokerHasState

(***************************************************************************)
(* Liveness: every batch is eventually processed and the producer reaches   *)
(* a quiescent Ready state with empty staged and pending buffers.           *)
(***************************************************************************)
AllEventuallyTerminated ==
    <>(txnState = "Ready" /\ nextId > MaxBatches /\ Len(staged) = 0 /\ Len(pending) = 0)

(***************************************************************************)
(* Mutations proving the invariants have teeth:                             *)
(*  1. Exceed broker dedup cache (`MaxInFlight = 4`, `DedupWindow = 3`):    *)
(*     `TransportDrop` evicts the oldest batch from `dedupCache`; retry     *)
(*     violates `NeverFalselyFenced`.                                       *)
(*  2. Retire behind a failure (`pending' = SubSeq(pending, w + 1, ...)`):  *)
(*     violates `CommittedLogMatchesCommittedTxns` (silent gap).            *)
(*  3. Commit without flushing (`CommitTxn` drops `Len(staged)=0` guard):   *)
(*     violates `CommittedLogMatchesCommittedTxns` (dropped batch).         *)
(*  4. Abort without clearing `pending`:                                    *)
(*     aborted batch lands in next txn and violates                         *)
(*     `CommittedLogMatchesCommittedTxns` (aborted data committed!).        *)
(*  5. Abort after `TransportDrop` without bumping epoch:                   *)
(*     violates `NeverFalselyFenced` on the next transaction.               *)
(*  6. Pipeline onto an unestablished partition (drop `IF clientEstablished`*)
(*     gate in `SendWindow`): `k = 0` lets `ProcessTrailing` append batch 2 *)
(*     onto empty `ProducerStateEntry` (`~brokerHasState`), violating       *)
(*     `NeverFalselyFenced` and `LogStrictlyIncreasingNoDuplicates` (#49).  *)
(***************************************************************************)
=============================================================================
