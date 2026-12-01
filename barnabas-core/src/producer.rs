//! The idempotent, transactional producer — as a state machine over nothing.
//!
//! No sockets, no clock: this owns the *rules*, and the binding owns the
//! requests. That split exists because the rules are where exactly-once is won
//! or lost, and they are unusually hostile to testing against a live broker —
//! every failure mode here returns `Ok` on the wire.
//!
//! # The three rules that make idempotence real
//!
//! Kafka deduplicates by `(producer id, epoch, partition, sequence)`. That
//! gives the client three obligations, and getting any of them wrong is silent:
//!
//! 1. **Sequences continue across transactions.** They reset on an epoch bump
//!    and at no other time. Restarting them per transaction makes the broker
//!    treat the second transaction as a duplicate: it answers `Ok`, echoes the
//!    *original* base offset, and writes nothing — and the transaction then
//!    commits successfully with no data in it. Found against a real broker in
//!    P0; [`ProducerState::begin_transaction`] is why it cannot happen here.
//! 2. **A retry re-sends the same sequence.** Allocating a fresh one turns a
//!    retry into a second record. [`ProducerState::allocate`] hands out a
//!    [`SequenceRange`] that a retry replays rather than re-allocating.
//! 3. **A sequence error is fatal, not retriable.** `OUT_OF_ORDER_SEQUENCE` and
//!    `DUPLICATE_SEQUENCE` mean the stream is already wrong; retrying is how
//!    duplicates get written. See [`crate::ErrorCode::disposition`].
//!
//! # What "fatal" means here
//!
//! Once fenced or out of sequence, the producer refuses to do anything until it
//! is re-initialised with a new epoch. Refusing is the point: a fenced producer
//! that keeps writing is a split brain, and the whole reason Kafka has epochs.

use std::collections::{HashMap, HashSet};

/// A producer's identity, as the coordinator issued it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerIdentity {
    pub id: i64,
    pub epoch: i16,
}

/// Where a transactional producer is in its lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TxnState {
    /// No `InitProducerId` yet.
    #[default]
    Uninitialised,
    /// Initialised, no transaction open.
    Ready,
    /// `begin_transaction` called; partitions may be enrolled and produced to.
    InTransaction,
    /// `EndTxn` sent, outcome not yet known.
    Ending,
    /// Fenced, or a sequence error. Nothing further is permitted.
    Fatal,
}

/// Advance a Kafka idempotent sequence number modulo `2^31` (`[0, i32::MAX]`).
///
/// Matches Kafka's `DefaultRecordBatch.incrementSequence`: sequence numbers wrap
/// from `i32::MAX` to `0` and never become negative (`NO_SEQUENCE = -1`).
#[must_use]
#[allow(clippy::cast_sign_loss, clippy::cast_possible_wrap)]
pub const fn next_seq(base: i32, delta: i32) -> i32 {
    ((base as u32).wrapping_add(delta as u32) & 0x7fff_ffff) as i32
}

/// A sequence range reserved for one batch.
///
/// Held by the caller across a retry: re-sending the *same* range is what keeps
/// a retry idempotent, and is why this is a value rather than a counter the
/// caller reads twice.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SequenceRange {
    pub base: i32,
    pub count: i32,
}

impl SequenceRange {
    /// One past the last sequence in this range, wrapping modulo `2^31`.
    #[must_use]
    pub fn end(self) -> i32 {
        next_seq(self.base, self.count)
    }
}

/// What went wrong, in terms of what the caller did rather than what the wire
/// said.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ProducerError {
    #[error("the producer is not initialised")]
    Uninitialised,

    #[error("no transaction is open")]
    NoTransaction,

    #[error("a transaction is already open")]
    TransactionAlreadyOpen,

    #[error("{topic}-{partition} was not added to the transaction")]
    NotEnrolled { topic: String, partition: i32 },

    #[error("batch record count must be positive, got {0}")]
    InvalidCount(i32),

    #[error(
        "a transaction end ({committed}) is already in progress; retry the same end operation"
    )]
    TransactionEnding { committed: bool },

    #[error("the producer is fenced or out of sequence and must be re-initialised")]
    Fatal,
}

/// The producer's rules, with no IO attached.
#[derive(Debug, Default)]
pub struct ProducerState {
    identity: Option<ProducerIdentity>,
    txn: TxnState,
    /// When `txn == TxnState::Ending`, which end operation (`commit` vs `abort`)
    /// was started so an ambiguous failure can be retried idempotently.
    ending_committed: Option<bool>,
    /// Next unused sequence per topic and partition (nested so hot lookups and
    /// increments do not allocate `topic.to_owned()`). **Not** cleared per
    /// transaction — see rule 1.
    sequences: HashMap<String, HashMap<i32, i32>>,
    /// Partitions added to the *current* transaction, so enrollment is sent
    /// once rather than per batch.
    enrolled: HashMap<String, HashSet<i32>>,
    /// Partitions for which the broker has acknowledged at least one batch
    /// under the current `(producer_id, epoch)`. Until established, Apache
    /// Kafka 3.9+ has an empty `ProducerStateEntry` and will accept any initial
    /// `baseSequence` out of order if batch 0 fails mid-pipeline; callers must
    /// keep unestablished partitions at 1 batch in flight.
    established: HashMap<String, HashSet<i32>>,
    /// Whether this producer is transactional at all. A plain idempotent
    /// producer keeps the sequence rules and skips the transaction ones.
    transactional: bool,
}

impl ProducerState {
    /// A transactional producer. Requires `InitProducerId` with a
    /// transactional id, and `begin_transaction` before producing.
    #[must_use]
    pub fn transactional() -> Self {
        Self {
            transactional: true,
            ..Self::default()
        }
    }

    /// An idempotent, non-transactional producer: sequence rules, no
    /// transaction state machine.
    #[must_use]
    pub fn idempotent() -> Self {
        Self {
            transactional: false,
            ..Self::default()
        }
    }

    #[must_use]
    pub fn is_transactional(&self) -> bool {
        self.transactional
    }

    #[must_use]
    pub fn state(&self) -> TxnState {
        self.txn
    }

    #[must_use]
    pub fn identity(&self) -> Option<ProducerIdentity> {
        self.identity
    }

    /// Record a successful `InitProducerId`.
    ///
    /// **The one place sequences reset.** A new epoch fences everything written
    /// under the old one, so the broker expects sequences to start again — and
    /// only then. Re-initialising to the *same* `(id, epoch)` while `Fatal`
    /// stays `Fatal` because the old epoch is already fenced.
    pub fn on_init_producer_id(&mut self, identity: ProducerIdentity) {
        let epoch_changed = self.identity.map(|i| i.epoch) != Some(identity.epoch)
            || self.identity.map(|i| i.id) != Some(identity.id);
        if self.txn == TxnState::Fatal && !epoch_changed {
            return;
        }
        self.identity = Some(identity);
        if epoch_changed {
            self.sequences.clear();
            self.established.clear();
        }
        self.enrolled.clear();
        self.ending_committed = None;
        self.txn = TxnState::Ready;
    }

    /// Check whether a record may be staged or produced right now.
    ///
    /// # Errors
    /// If uninitialised, fatal, or (when transactional) no transaction is open.
    pub fn check_can_produce(&self) -> Result<(), ProducerError> {
        self.check_usable()?;
        if self.transactional && self.txn != TxnState::InTransaction {
            return Err(ProducerError::NoTransaction);
        }
        Ok(())
    }

    /// Open a transaction.
    ///
    /// Note what this does **not** do: it does not touch `sequences`. That is
    /// rule 1, and the reason this method is three lines rather than four.
    ///
    /// # Errors
    /// If uninitialised, already in a transaction, or fatal.
    pub fn begin_transaction(&mut self) -> Result<(), ProducerError> {
        self.check_usable()?;
        match self.txn {
            TxnState::Ready => {
                self.enrolled.clear();
                self.ending_committed = None;
                self.txn = TxnState::InTransaction;
                Ok(())
            }
            TxnState::InTransaction | TxnState::Ending => {
                Err(ProducerError::TransactionAlreadyOpen)
            }
            TxnState::Uninitialised => Err(ProducerError::Uninitialised),
            TxnState::Fatal => Err(ProducerError::Fatal),
        }
    }

    /// Whether `AddPartitionsToTxn` must be sent for this partition before
    /// producing to it. False once enrolled, so enrollment is per transaction
    /// rather than per batch.
    #[must_use]
    pub fn needs_enrollment(&self, topic: &str, partition: i32) -> bool {
        self.transactional
            && self.txn == TxnState::InTransaction
            && !self
                .enrolled
                .get(topic)
                .is_some_and(|parts| parts.contains(&partition))
    }

    /// Record a successful `AddPartitionsToTxn`.
    pub fn on_enrolled(&mut self, topic: &str, partition: i32) {
        if let Some(parts) = self.enrolled.get_mut(topic) {
            parts.insert(partition);
        } else {
            let mut parts = HashSet::new();
            parts.insert(partition);
            self.enrolled.insert(topic.to_owned(), parts);
        }
    }

    /// Whether the broker has acknowledged at least one batch on
    /// `(topic, partition)` under the current `(producer_id, epoch)`.
    ///
    /// Persists across transactions (like sequences) and resets on an epoch
    /// change. While `false`, callers must limit this partition to 1 batch in
    /// flight so a transient error on batch 0 cannot allow batch 1 to initialize
    /// an empty broker `ProducerStateEntry` out of order.
    #[must_use]
    pub fn is_established(&self, topic: &str, partition: i32) -> bool {
        self.established
            .get(topic)
            .is_some_and(|parts| parts.contains(&partition))
    }

    /// Record that the broker acknowledged a batch for `(topic, partition)`,
    /// establishing its `ProducerStateEntry` for the current epoch.
    pub fn on_established(&mut self, topic: &str, partition: i32) {
        if let Some(parts) = self.established.get_mut(topic) {
            parts.insert(partition);
        } else {
            let mut parts = HashSet::new();
            parts.insert(partition);
            self.established.insert(topic.to_owned(), parts);
        }
    }

    /// Forget that `(topic, partition)` has an established broker-side
    /// `ProducerStateEntry` (e.g. on leadership failover / metadata invalidation).
    pub fn clear_established(&mut self, topic: &str, partition: i32) {
        if let Some(parts) = self.established.get_mut(topic) {
            parts.remove(&partition);
            if parts.is_empty() {
                self.established.remove(topic);
            }
        }
    }

    /// Reserve `count` sequence numbers for a batch.
    ///
    /// The returned range is what the caller sends, and what it re-sends
    /// verbatim on a retry. The counter advances **here**, not on
    /// acknowledgement: an unacknowledged batch still occupies its sequences,
    /// because the broker may well have persisted it.
    ///
    /// # Errors
    /// If not usable, `count <= 0`, no transaction is open (when transactional),
    /// or the partition was not enrolled.
    pub fn allocate(
        &mut self,
        topic: &str,
        partition: i32,
        count: i32,
    ) -> Result<SequenceRange, ProducerError> {
        self.check_usable()?;
        if count <= 0 {
            return Err(ProducerError::InvalidCount(count));
        }
        if self.transactional {
            if self.txn != TxnState::InTransaction {
                return Err(ProducerError::NoTransaction);
            }
            if !self
                .enrolled
                .get(topic)
                .is_some_and(|parts| parts.contains(&partition))
            {
                return Err(ProducerError::NotEnrolled {
                    topic: topic.to_owned(),
                    partition,
                });
            }
        }
        let parts = if let Some(existing) = self.sequences.get_mut(topic) {
            existing
        } else {
            self.sequences.entry(topic.to_owned()).or_default()
        };
        let next = parts.entry(partition).or_insert(0);
        let base = *next;
        *next = next_seq(base, count);
        Ok(SequenceRange { base, count })
    }

    /// Rewind a partition's next sequence number back to `base`.
    ///
    /// Valid **only** when discarding batches that were never transmitted on the
    /// wire (e.g. `enqueue` followed by `abort_transaction` without ever sending).
    pub fn rewind_unsent(&mut self, topic: &str, partition: i32, base: i32) {
        let masked = base & 0x7fff_ffff;
        if let Some(parts) = self.sequences.get_mut(topic) {
            parts.insert(partition, masked);
        } else {
            let mut parts = HashMap::new();
            parts.insert(partition, masked);
            self.sequences.insert(topic.to_owned(), parts);
        }
    }

    /// The next sequence this partition would allocate. For assertions and
    /// diagnostics; the producer's own path uses [`Self::allocate`].
    #[must_use]
    pub fn next_sequence(&self, topic: &str, partition: i32) -> i32 {
        self.sequences
            .get(topic)
            .and_then(|parts| parts.get(&partition))
            .copied()
            .unwrap_or(0)
    }

    /// Begin committing or aborting.
    ///
    /// # Errors
    /// If no transaction is open.
    pub fn end_transaction(&mut self) -> Result<(), ProducerError> {
        self.check_usable()?;
        if self.txn != TxnState::InTransaction {
            return Err(ProducerError::NoTransaction);
        }
        self.txn = TxnState::Ending;
        self.ending_committed = None;
        Ok(())
    }

    /// Begin or idempotently retry committing (`committed = true`) or aborting
    /// (`committed = false`).
    ///
    /// If a previous `EndTxn` timed out or was cancelled, the state remains
    /// [`TxnState::Ending`] and retrying the *same* decision is permitted
    /// (Kafka's coordinator handles duplicate `EndTxn` idempotently), while a
    /// conflicting decision is rejected.
    ///
    /// # Errors
    /// If uninitialised, fatal, no transaction is open, or a conflicting end is
    /// already in progress.
    pub fn begin_end_transaction(&mut self, committed: bool) -> Result<(), ProducerError> {
        self.check_usable()?;
        match self.txn {
            TxnState::InTransaction => {
                self.txn = TxnState::Ending;
                self.ending_committed = Some(committed);
                Ok(())
            }
            TxnState::Ending if self.ending_committed == Some(committed) => Ok(()),
            TxnState::Ending => Err(ProducerError::TransactionEnding {
                committed: self.ending_committed.unwrap_or(!committed),
            }),
            _ => Err(ProducerError::NoTransaction),
        }
    }

    /// Record that `EndTxn` succeeded.
    ///
    /// Back to `Ready`, enrollment cleared — and sequences **untouched**, which
    /// is rule 1 again and the single most important line in this file.
    pub fn on_end_transaction(&mut self) {
        if self.txn == TxnState::Ending {
            self.enrolled.clear();
            self.ending_committed = None;
            self.txn = TxnState::Ready;
        }
    }

    /// Fence the producer: nothing further until re-initialised.
    ///
    /// Called for `PRODUCER_FENCED`, `INVALID_PRODUCER_EPOCH`, and the sequence
    /// errors — everything [`crate::Disposition::Fatal`] covers on a producer
    /// path.
    pub fn fence(&mut self) {
        self.ending_committed = None;
        self.txn = TxnState::Fatal;
    }

    fn check_usable(&self) -> Result<(), ProducerError> {
        match self.txn {
            TxnState::Fatal => Err(ProducerError::Fatal),
            TxnState::Uninitialised if self.identity.is_none() => Err(ProducerError::Uninitialised),
            _ => Ok(()),
        }
    }
}

/// Did the broker silently deduplicate this batch?
///
/// A `Produce` response whose `base_offset` precedes the log's own append is
/// how a duplicate looks: the broker answers `Ok` and echoes where the
/// *original* copy landed. Every status code is green and nothing was written,
/// which is exactly the failure P0 hit — so the check is a named function with
/// a test rather than a comment somewhere.
///
/// `previous_high` is the highest base offset this producer has seen
/// acknowledged for the partition.
#[must_use]
pub fn looks_deduplicated(base_offset: i64, previous_high: Option<i64>) -> bool {
    match previous_high {
        Some(high) => base_offset <= high,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ready_transactional() -> ProducerState {
        let mut p = ProducerState::transactional();
        p.on_init_producer_id(ProducerIdentity { id: 7, epoch: 0 });
        p
    }

    fn enrolled_in_transaction() -> ProducerState {
        let mut p = ready_transactional();
        p.begin_transaction().unwrap();
        p.on_enrolled("t", 0);
        p
    }

    /// **Rule 1, and the bug that cost P0 an afternoon.** A second transaction
    /// continues the sequence. If it restarted, the broker would answer `Ok`,
    /// echo the original base offset, write nothing, and commit an empty
    /// transaction — with no error anywhere.
    #[test]
    fn sequences_continue_across_transactions() {
        let mut p = enrolled_in_transaction();
        let first = p.allocate("t", 0, 3).unwrap();
        assert_eq!(first, SequenceRange { base: 0, count: 3 });

        p.end_transaction().unwrap();
        p.on_end_transaction();

        p.begin_transaction().unwrap();
        p.on_enrolled("t", 0);
        let second = p.allocate("t", 0, 2).unwrap();
        assert_eq!(
            second,
            SequenceRange { base: 3, count: 2 },
            "a new transaction restarted the sequence; the broker will \
             deduplicate it and commit an empty transaction"
        );
    }

    /// **Rule 2.** A retry re-sends the range it already has. The state machine
    /// enforces this by handing out a value: there is no way to "re-read" the
    /// counter and accidentally advance it.
    #[test]
    fn a_retry_reuses_its_range_and_does_not_advance() {
        let mut p = enrolled_in_transaction();
        let range = p.allocate("t", 0, 5).unwrap();
        let next_before = p.next_sequence("t", 0);
        // A retry sends `range` again. Nothing is re-allocated.
        assert_eq!(range.base, 0);
        assert_eq!(next_before, 5);
        assert_eq!(p.next_sequence("t", 0), 5, "a retry must not advance");
    }

    /// The counter advances at allocation, not acknowledgement: an
    /// unacknowledged batch may well have been persisted, so its sequences are
    /// spent either way.
    #[test]
    fn allocation_advances_even_without_acknowledgement() {
        let mut p = enrolled_in_transaction();
        p.allocate("t", 0, 4).unwrap();
        assert_eq!(p.next_sequence("t", 0), 4);
        let next = p.allocate("t", 0, 1).unwrap();
        assert_eq!(next.base, 4);
    }

    /// **The one legitimate reset.** A new epoch fences everything written
    /// under the old one.
    #[test]
    fn a_new_epoch_resets_sequences() {
        let mut p = enrolled_in_transaction();
        p.allocate("t", 0, 3).unwrap();
        assert_eq!(p.next_sequence("t", 0), 3);

        p.on_init_producer_id(ProducerIdentity { id: 7, epoch: 1 });
        assert_eq!(p.next_sequence("t", 0), 0);
    }

    /// Re-initialising to the *same* identity must not reset: that would be a
    /// silent duplicate-writer, since the broker still expects the old
    /// sequence.
    #[test]
    fn re_initialising_the_same_identity_keeps_sequences() {
        let mut p = enrolled_in_transaction();
        p.allocate("t", 0, 3).unwrap();
        p.on_init_producer_id(ProducerIdentity { id: 7, epoch: 0 });
        assert_eq!(p.next_sequence("t", 0), 3);
    }

    /// Sequences are per partition; one partition's traffic must not shift
    /// another's.
    #[test]
    fn sequences_are_per_partition() {
        let mut p = ready_transactional();
        p.begin_transaction().unwrap();
        p.on_enrolled("t", 0);
        p.on_enrolled("t", 1);
        p.allocate("t", 0, 3).unwrap();
        let other = p.allocate("t", 1, 1).unwrap();
        assert_eq!(other.base, 0);
    }

    /// **Rule 3.** A fenced producer refuses everything, because a fenced
    /// producer that keeps writing is a split brain.
    #[test]
    fn a_fenced_producer_refuses_everything() {
        let mut p = enrolled_in_transaction();
        p.fence();
        assert_eq!(p.begin_transaction(), Err(ProducerError::Fatal));
        assert_eq!(p.allocate("t", 0, 1), Err(ProducerError::Fatal));
        assert_eq!(p.end_transaction(), Err(ProducerError::Fatal));
    }

    /// Only re-initialisation clears it, and that means a new epoch from the
    /// coordinator.
    #[test]
    fn re_initialising_clears_the_fatal_state() {
        let mut p = enrolled_in_transaction();
        p.fence();
        p.on_init_producer_id(ProducerIdentity { id: 7, epoch: 1 });
        assert_eq!(p.state(), TxnState::Ready);
        assert!(p.begin_transaction().is_ok());
    }

    /// A partition must be enrolled before it is produced to, or the
    /// coordinator cannot fence it at commit time.
    #[test]
    fn producing_to_an_unenrolled_partition_is_refused() {
        let mut p = ready_transactional();
        p.begin_transaction().unwrap();
        assert_eq!(
            p.allocate("t", 0, 1),
            Err(ProducerError::NotEnrolled {
                topic: "t".to_owned(),
                partition: 0
            })
        );
    }

    /// Enrollment is per transaction: needed once at the start, and again after
    /// the transaction ends.
    #[test]
    fn enrollment_is_once_per_transaction() {
        let mut p = ready_transactional();
        p.begin_transaction().unwrap();
        assert!(p.needs_enrollment("t", 0));
        p.on_enrolled("t", 0);
        assert!(!p.needs_enrollment("t", 0));

        p.end_transaction().unwrap();
        p.on_end_transaction();
        p.begin_transaction().unwrap();
        assert!(
            p.needs_enrollment("t", 0),
            "a new transaction must enroll its partitions again"
        );
    }

    #[test]
    fn producing_outside_a_transaction_is_refused() {
        let mut p = ready_transactional();
        assert_eq!(p.allocate("t", 0, 1), Err(ProducerError::NoTransaction));
    }

    #[test]
    fn nesting_transactions_is_refused() {
        let mut p = ready_transactional();
        p.begin_transaction().unwrap();
        assert_eq!(
            p.begin_transaction(),
            Err(ProducerError::TransactionAlreadyOpen)
        );
    }

    #[test]
    fn an_uninitialised_producer_refuses_to_begin() {
        let mut p = ProducerState::transactional();
        assert_eq!(p.begin_transaction(), Err(ProducerError::Uninitialised));
    }

    /// An idempotent producer keeps the sequence rules and skips the
    /// transaction machinery entirely.
    #[test]
    fn an_idempotent_producer_needs_no_transaction() {
        let mut p = ProducerState::idempotent();
        p.on_init_producer_id(ProducerIdentity { id: 1, epoch: 0 });
        assert!(!p.needs_enrollment("t", 0));
        assert_eq!(p.allocate("t", 0, 2).unwrap().base, 0);
        assert_eq!(p.allocate("t", 0, 2).unwrap().base, 2);
    }

    /// A base offset at or below one already seen means the broker
    /// deduplicated: `Ok`, nothing written.
    #[test]
    fn a_repeated_base_offset_reads_as_deduplication() {
        assert!(!looks_deduplicated(0, None));
        assert!(!looks_deduplicated(10, Some(7)));
        assert!(looks_deduplicated(7, Some(7)));
        assert!(looks_deduplicated(3, Some(7)));
    }

    /// **The invariant, over an arbitrary interleaving.** Whatever order
    /// transactions, partitions and batch sizes come in, each partition's
    /// sequences must be contiguous from zero and never repeat — that is the
    /// whole of what the broker checks, so it is what the state machine must
    /// guarantee.
    #[test]
    fn sequences_are_contiguous_under_arbitrary_interleaving() {
        let mut p = ready_transactional();
        let partitions = [0, 1, 2];
        let mut expected: HashMap<i32, i32> = partitions.iter().map(|p| (*p, 0)).collect();

        // A deterministic but irregular schedule — no rand dependency, and a
        // failure reproduces exactly.
        let mut counter = 0u32;
        for txn in 0..5 {
            p.begin_transaction().unwrap();
            for step in 0..7 {
                counter = counter.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let partition = partitions[(counter >> 16) as usize % partitions.len()];
                let count = i32::try_from((counter >> 8) % 4 + 1).unwrap();

                if p.needs_enrollment("t", partition) {
                    p.on_enrolled("t", partition);
                }
                let range = p.allocate("t", partition, count).unwrap();

                let want = expected.get_mut(&partition).unwrap();
                assert_eq!(
                    range.base, *want,
                    "txn {txn} step {step}: partition {partition} sequence jumped"
                );
                *want += count;
            }
            p.end_transaction().unwrap();
            p.on_end_transaction();
        }

        for (partition, want) in expected {
            assert_eq!(p.next_sequence("t", partition), want);
        }
    }

    /// Regression test (#1): sequence numbers wrap mod 2^31 (`i32::MAX -> 0`),
    /// never panicking or going negative, and non-positive counts are rejected.
    #[test]
    fn sequences_wrap_modulo_2_31_and_reject_non_positive_count() {
        let mut p = enrolled_in_transaction();
        assert!(p.allocate("t", 0, 0).is_err(), "zero count must fail");
        assert!(p.allocate("t", 0, -5).is_err(), "negative count must fail");
        assert_eq!(p.next_sequence("t", 0), 0);

        p.rewind_unsent("t", 0, i32::MAX - 1);
        let range = p.allocate("t", 0, 3).expect("wraparound allocate");
        assert_eq!(
            range,
            SequenceRange {
                base: i32::MAX - 1,
                count: 3
            }
        );
        assert_eq!(range.end(), 1);
        assert_eq!(p.next_sequence("t", 0), 1);
    }

    /// Regression test (#30): re-initialising with the SAME `(id, epoch)` must
    /// NOT clear `TxnState::Fatal`.
    #[test]
    fn re_initialising_same_identity_does_not_clear_fatal() {
        let mut p = enrolled_in_transaction();
        p.fence();
        p.on_init_producer_id(ProducerIdentity { id: 7, epoch: 0 });
        assert_eq!(p.state(), TxnState::Fatal);
    }

    /// Regression test (#18): an interrupted `EndTxn` leaves `TxnState::Ending`
    /// retryable for the same commit/abort decision, while rejecting a
    /// conflicting decision.
    #[test]
    fn interrupted_end_transaction_can_retry_same_decision_only() {
        let mut p = enrolled_in_transaction();
        p.begin_end_transaction(true).expect("start commit");
        assert_eq!(p.state(), TxnState::Ending);
        // Same decision retries cleanly
        p.begin_end_transaction(true).expect("retry commit");
        // Conflicting decision is rejected
        assert_eq!(
            p.begin_end_transaction(false),
            Err(ProducerError::TransactionEnding { committed: true })
        );
        p.on_end_transaction();
        assert_eq!(p.state(), TxnState::Ready);
    }

    /// Regression test (#49): `established` persists across transactions for the
    /// same `(id, epoch)` and resets when the producer epoch changes.
    #[test]
    fn established_persists_across_transactions_and_resets_on_epoch_change() {
        let mut p = enrolled_in_transaction();
        assert!(!p.is_established("t", 0));
        p.on_established("t", 0);
        assert!(p.is_established("t", 0));
        assert!(!p.is_established("t", 1));

        // Persists across transaction commit and next begin_transaction.
        p.begin_end_transaction(true).unwrap();
        p.on_end_transaction();
        p.begin_transaction().unwrap();
        assert!(p.is_established("t", 0));

        // Persists on re-init with same identity.
        p.on_init_producer_id(ProducerIdentity { id: 7, epoch: 0 });
        assert!(p.is_established("t", 0));

        // Resets on epoch bump.
        p.on_init_producer_id(ProducerIdentity { id: 7, epoch: 1 });
        assert!(!p.is_established("t", 0));

        // Per-partition clear_established resets only the targeted partition.
        p.on_established("t", 0);
        p.on_established("t", 1);
        p.clear_established("t", 0);
        assert!(!p.is_established("t", 0));
        assert!(p.is_established("t", 1));
    }
}
