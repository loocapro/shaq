//! Consumer state for a broadcast queue.
//!
//! This module owns the global consumer-index ownership table and the per-lane
//! reserve-limit slots that publish each consumer's read progress.

use crate::sync::atomic::{fence, AtomicU64, AtomicUsize, Ordering};
use core::mem::{align_of, size_of, MaybeUninit};
use core::num::NonZeroU32;
use core::ptr::NonNull;

use crate::error::Error;
use crate::CacheAlignedAtomicSize;

// A slot word holds the consumer's phase in its low half and the tag of the
// owner the consumer joined with in its high half. A consumer joined without an
// owner leaves the high half zero, so the words it writes are the phase values
// alone, and a free slot is zero whoever held it last.
const CONSUMER_FREE: u64 = 0;
const CONSUMER_ACTIVE: u64 = 1;
const CONSUMER_JOINING: u64 = 2;
const PHASE_MASK: u64 = u32::MAX as u64;
const OWNER_SHIFT: u32 = 32;

/// A tag a consumer records in its ownership slot when it joins, so that a
/// replacement can take the index over only from a consumer that joined with
/// the same tag.
///
/// The slot of a consumer that joined without an owner records none. Recovery
/// by index alone takes the slot whoever holds it, so a process that recovers
/// the index of its dead predecessor cannot tell that slot from one another
/// kind of consumer joined in the meantime. A process that joins with
/// [`Broadcast::slice_consumer_owned`](super::Broadcast::slice_consumer_owned)
/// or [`Broadcast::consumer_owned`](super::Broadcast::consumer_owned), records
/// the tag beside the index, and recovers with
/// [`Broadcast::recover_slice_consumer_owned`](super::Broadcast::recover_slice_consumer_owned)
/// or [`Broadcast::recover_consumer_owned`](super::Broadcast::recover_consumer_owned)
/// takes over only its predecessor's slot, and is refused one held by any
/// other consumer.
///
/// The tag names a kind of consumer, not an instance: a program may use one
/// fixed value for every consumer it runs. It does not prove the holder is dead;
/// the caller must know that no live consumer of the same tag holds the slot
/// before it recovers one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ConsumerOwner(NonZeroU32);

impl ConsumerOwner {
    /// An owner identified by `tag`.
    pub const fn new(tag: NonZeroU32) -> Self {
        Self(tag)
    }

    /// The tag this owner records in a slot.
    pub const fn get(self) -> NonZeroU32 {
        self.0
    }

    /// The high half of the slot words a consumer of `owner` writes.
    const fn bits(owner: Option<Self>) -> u64 {
        match owner {
            Some(owner) => (owner.0.get() as u64) << OWNER_SHIFT,
            None => 0,
        }
    }
}

pub(crate) enum ConsumerRecoveryMode {
    /// The global ownership slot was active, which proves the previous join
    /// installed a final cursor on every lane. Recovery can reconstruct those
    /// cursors from the surviving reserve limits and continue from them.
    Resume,

    /// The global ownership slot was free or still joining, so its per-lane
    /// limits may be absent or may only be provisional handshake values.
    /// Recovery must join every lane again at its publication frontier before
    /// marking the consumer active.
    RestartJoin,
}

/// Value stored in a lane consumer slot that no consumer owns.
///
/// A real reserve limit never reaches `usize::MAX` — that would take millennia
/// at any real publish rate — so this is an unambiguous "no constraint"
/// sentinel: it sits at the top, so it drops out of the producer's `min` and
/// never gates a reserve.
const UNCLAIMED: usize = usize::MAX;

/// Global consumer-index ownership table.
///
/// The table is a contiguous `[AtomicU64; consumer_slots]` block. Each slot is
/// free, joining its lanes, or active, and a slot that is joining or active
/// records the [`ConsumerOwner`] its consumer joined with, if any.
#[derive(Clone, Copy)]
pub(crate) struct ConsumerState {
    slots: NonNull<AtomicU64>,
    slot_count: usize,
}

impl ConsumerState {
    pub(crate) fn block_size(slot_count: usize) -> Option<usize> {
        slot_count.checked_mul(size_of::<AtomicU64>())
    }

    pub(crate) const fn block_align() -> usize {
        align_of::<AtomicU64>()
    }

    /// Initializes a consumer ownership table with every index free.
    ///
    /// # Safety
    /// - `block` must point at a [`Self::block_size`] region for `slot_count`
    ///   slots and be initialized at most once.
    pub(crate) unsafe fn init(block: NonNull<u8>, slot_count: usize) {
        let mut slots =
            NonNull::slice_from_raw_parts(block.cast::<MaybeUninit<AtomicU64>>(), slot_count);
        // SAFETY: layout reserves `slot_count` AtomicU64s here; init runs once
        // with no other handle joined, so &mut is exclusive.
        let slots = unsafe { slots.as_mut() };
        for slot in slots {
            slot.write(AtomicU64::new(CONSUMER_FREE));
        }
    }

    /// Builds a view over an initialized consumer ownership table.
    ///
    /// # Safety
    /// - `block` must reference a table initialized by [`Self::init`] with the
    ///   same `slot_count`, alive for the view's use.
    pub(crate) unsafe fn from_block(block: NonNull<u8>, slot_count: usize) -> Self {
        Self {
            slots: block.cast(),
            slot_count,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.slot_count
    }

    /// Claims a free consumer index in the global ownership table for `owner`.
    /// The index remains in the joining phase until every lane has installed
    /// its cursor.
    pub(crate) fn acquire(&self, owner: Option<ConsumerOwner>) -> Result<usize, Error> {
        let joining = ConsumerOwner::bits(owner) | CONSUMER_JOINING;
        for index in 0..self.slot_count {
            if self
                .slot(index)
                .compare_exchange(CONSUMER_FREE, joining, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(index);
            }
        }
        Err(Error::ConsumerSlotsExhausted)
    }

    /// Marks a joining consumer of `owner` active after all of its lane cursors
    /// have been installed.
    pub(crate) fn activate(&self, index: usize, owner: Option<ConsumerOwner>) {
        self.slot(index).store(
            ConsumerOwner::bits(owner) | CONSUMER_ACTIVE,
            Ordering::Release,
        );
    }

    /// Releases a consumer index back to free.
    pub(crate) fn release(&self, index: usize) {
        self.slot(index).store(CONSUMER_FREE, Ordering::Release);
    }

    /// Begins recovery of an index whose previous owner died. An active consumer
    /// has complete lane cursors and can resume them. A free or joining index is
    /// kept in the joining phase so recovery can restart every lane safely.
    ///
    /// Without an `owner`, the index is taken whoever holds it and the slot
    /// records no owner from then on. The caller guarantees that no live handle
    /// uses the index and serializes recovery with joins, drops, and other
    /// recovery operations.
    ///
    /// With an `owner`, the index is taken only if its slot is joining or
    /// active and records that owner, in one compare-and-swap of the whole word;
    /// otherwise the slot is left as it is and recovery is refused. A free slot
    /// is never written, so a join that races this recovery either finds the
    /// slot taken or takes it first and makes recovery refuse. The caller
    /// guarantees that the consumer that joined with `owner` is dead and that no
    /// other recovery or force-release of the queue runs concurrently.
    pub(crate) fn begin_recovery(
        &self,
        index: usize,
        owner: Option<ConsumerOwner>,
    ) -> Result<ConsumerRecoveryMode, Error> {
        let slot = self.slot(index);
        let Some(owner) = owner else {
            return Ok(
                if slot.load(Ordering::Acquire) & PHASE_MASK == CONSUMER_ACTIVE {
                    slot.store(CONSUMER_ACTIVE, Ordering::Release);
                    ConsumerRecoveryMode::Resume
                } else {
                    slot.store(CONSUMER_JOINING, Ordering::Release);
                    ConsumerRecoveryMode::RestartJoin
                },
            );
        };
        let recorded = ConsumerOwner::bits(Some(owner));
        let mut word = slot.load(Ordering::Acquire);
        loop {
            let mode = match (word & !PHASE_MASK == recorded, word & PHASE_MASK) {
                (true, CONSUMER_ACTIVE) => ConsumerRecoveryMode::Resume,
                (true, CONSUMER_JOINING) => ConsumerRecoveryMode::RestartJoin,
                _ => return Err(Error::ConsumerOwnerMismatch),
            };
            // The word is written back unchanged: the swap only proves that the
            // slot still held it when recovery took the index.
            match slot.compare_exchange(word, word, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Ok(mode),
                Err(current) => word = current,
            }
        }
    }

    /// The owner recorded in the slot of `index`, if the slot is joining or
    /// active and its consumer joined with one.
    #[cfg(test)]
    pub(crate) fn owner(&self, index: usize) -> Option<ConsumerOwner> {
        let word = self.slot(index).load(Ordering::Acquire);
        NonZeroU32::new((word >> OWNER_SHIFT) as u32).map(ConsumerOwner)
    }

    /// The raw ownership word of `index`.
    #[cfg(test)]
    pub(crate) fn word(&self, index: usize) -> u64 {
        self.slot(index).load(Ordering::Acquire)
    }

    /// The global ownership word for consumer index `index`.
    #[inline]
    fn slot(&self, index: usize) -> &AtomicU64 {
        debug_assert!(index < self.slot_count);
        // SAFETY: `index < slot_count`, so the offset stays in bounds.
        let slot = unsafe { self.slots.add(index) };
        // SAFETY: the slot was initialized at construction.
        unsafe { slot.as_ref() }
    }
}

/// Per-lane consumer reserve-limit slots.
///
/// A slot does **not** store the consumer's raw read cursor. It stores that
/// consumer's **reserve limit**: `next_to_read + capacity`, i.e. the lowest
/// sequence the producer may NOT yet reserve to avoid overwriting an active
/// read. An unowned slot holds [`UNCLAIMED`].
#[derive(Clone, Copy)]
pub(crate) struct LaneConsumerState {
    limits: NonNull<CacheAlignedAtomicSize>,
    slot_count: usize,
    capacity: usize,
}

impl LaneConsumerState {
    pub(crate) fn block_size(slot_count: usize) -> Option<usize> {
        slot_count.checked_mul(size_of::<CacheAlignedAtomicSize>())
    }

    pub(crate) const fn block_align() -> usize {
        align_of::<CacheAlignedAtomicSize>()
    }

    /// Initializes a lane's consumer reserve-limit slots as unowned.
    ///
    /// # Safety
    /// - `block` must point at a [`Self::block_size`] region for `slot_count`
    ///   slots and be initialized at most once.
    pub(crate) unsafe fn init(block: NonNull<u8>, slot_count: usize) {
        let mut slots = NonNull::slice_from_raw_parts(
            block.cast::<MaybeUninit<CacheAlignedAtomicSize>>(),
            slot_count,
        );
        // SAFETY: layout reserves `slot_count` aligned slots here; init runs
        // once with no other handle joined, so &mut is exclusive.
        let slots = unsafe { slots.as_mut() };
        for slot in slots {
            slot.write(CacheAlignedAtomicSize {
                inner: AtomicUsize::new(UNCLAIMED),
            });
        }
    }

    /// Builds a view over initialized per-lane consumer slots.
    ///
    /// # Safety
    /// - `block` must reference slots initialized by [`Self::init`] with the
    ///   same `slot_count`, alive for the view's use.
    pub(crate) unsafe fn from_block(
        block: NonNull<u8>,
        slot_count: usize,
        capacity: usize,
    ) -> Self {
        Self {
            limits: block.cast(),
            slot_count,
            capacity,
        }
    }

    /// The binding reserve limit across consumers: the lowest sequence the
    /// producer may NOT yet reserve. Each slot holds `next_to_read + capacity`;
    /// unowned slots hold [`UNCLAIMED`] and so drop out of the `min`. With every
    /// slot unowned the result is [`UNCLAIMED`] (no constraint).
    pub(crate) fn reserve_limit(&self) -> usize {
        self.limits()
            .iter()
            .map(|limit| limit.load(Ordering::Acquire))
            .min()
            .unwrap_or(UNCLAIMED)
    }

    /// Joins `consumer_index` to this lane at the current publication frontier.
    ///
    /// The caller must already own `consumer_index` through the broadcast's
    /// global consumer-ownership state, so this slot has a single writer (the
    /// owning consumer): no CAS is needed — a release store publishes the limit.
    ///
    /// The first publication sample supplies a provisional limit permitting a
    /// full ring of producer progress. After storing that limit, the consumer
    /// fences and samples publication again. The producer fences after each
    /// publication, before checking limits for its next write. Either it sees
    /// the provisional limit or this consumer sees the preceding publication
    /// and skips those values. An unpublished batch starts at publication and
    /// fits in the ring, so it is future data for a consumer joining there.
    /// See src/broadcast/loom_tests.rs for the capacity-one model.
    pub(crate) fn join(&self, consumer_index: usize, read_published: impl Fn() -> usize) -> usize {
        let initial_start = read_published();
        let initial_limit = initial_start.wrapping_add(self.capacity);
        debug_assert!(initial_limit != UNCLAIMED);
        self.limit(consumer_index)
            .store(initial_limit, Ordering::Release);

        // Consumer half of the join handshake: order the initial limit before
        // re-reading the publication frontier. This pairs with the producer's
        // post-publication fence in the broadcast wake path.
        fence(Ordering::SeqCst);

        let start = read_published();
        let limit = start.wrapping_add(self.capacity);
        debug_assert!(limit != UNCLAIMED);
        self.limit(consumer_index).store(limit, Ordering::Release);
        start
    }

    /// Joins `consumer_index` to this lane at the oldest cell that is safe to
    /// read, and returns that start sequence.
    ///
    /// `max_producer_batch` bounds how many sequences the producer reserves at
    /// once (clamped to the capacity). With the capacity this is the frontier
    /// join of [`Self::join`].
    ///
    /// The handshake is [`Self::join`]'s. A first publication sample supplies a
    /// provisional limit, the consumer fences, and a second sample fixes the
    /// start. Every producer reservation either saw the provisional limit or
    /// followed a publication fence that precedes ours, so the second sample
    /// covers its publication.
    ///
    /// - A reservation that saw the limit reserves `q..q + n` with
    ///   `q + n <= provisional_start + capacity`, so it overwrites only
    ///   sequences below `provisional_start`.
    /// - A reservation that did not see it started at some `q <= published`
    ///   (the second sample) and is still unpublished or already counted.
    ///   Reserving `n <= max_producer_batch` sequences it overwrites at most
    ///   those below `q + n - capacity`, so below
    ///   `published + max_producer_batch - capacity`.
    ///
    /// The provisional start is chosen not above that bound, so the final start
    /// sits at or above both. Every sequence from the start up to the
    /// publication is therefore intact, and the final limit pins them.
    pub(crate) fn join_retained(
        &self,
        consumer_index: usize,
        max_producer_batch: usize,
        read_published: impl Fn() -> usize,
    ) -> usize {
        let headroom = self.capacity - max_producer_batch.min(self.capacity);
        let start_for = |published: usize| published.saturating_sub(headroom);

        let provisional_start = start_for(read_published());
        let provisional_limit = provisional_start.wrapping_add(self.capacity);
        debug_assert!(provisional_limit != UNCLAIMED);
        self.limit(consumer_index)
            .store(provisional_limit, Ordering::Release);

        // Same fence pairing as `join`.
        fence(Ordering::SeqCst);

        let start = start_for(read_published());
        let limit = start.wrapping_add(self.capacity);
        debug_assert!(limit != UNCLAIMED);
        self.limit(consumer_index).store(limit, Ordering::Release);
        start
    }

    /// Publishes consumer `consumer_index`'s progress: its next-to-read sequence
    /// `next_to_read`. The slot stores the reserve limit `next_to_read +
    /// capacity` — the lowest sequence the producer may not yet overwrite for
    /// this consumer.
    pub(crate) fn set_cursor(&self, consumer_index: usize, next_to_read: usize) {
        let limit = next_to_read.wrapping_add(self.capacity);
        debug_assert!(limit != UNCLAIMED);
        self.limit(consumer_index).store(limit, Ordering::Release);
    }

    /// Releases consumer slot `consumer_index` back to unowned (the reserve
    /// limit then ignores it).
    pub(crate) fn release(&self, consumer_index: usize) {
        self.limit(consumer_index)
            .store(UNCLAIMED, Ordering::Release);
    }

    /// Reconstructs a recovering consumer's next-to-read on this lane from its
    /// surviving reserve limit (`next_to_read + capacity`), so it resumes where
    /// the dead owner left off — those unread cells are still pinned by the
    /// limit. This only reads the slot, so this consumer's backpressure is never
    /// dropped. If the slot was never claimed, start fresh at the publication
    /// frontier.
    pub(crate) fn recover(
        &self,
        consumer_index: usize,
        read_published: impl Fn() -> usize,
    ) -> usize {
        let limit = self.limit(consumer_index).load(Ordering::Acquire);
        if limit == UNCLAIMED {
            self.join(consumer_index, read_published)
        } else {
            limit.wrapping_sub(self.capacity)
        }
    }

    #[inline]
    fn limits(&self) -> &[CacheAlignedAtomicSize] {
        let limits = NonNull::slice_from_raw_parts(self.limits, self.slot_count);
        // SAFETY: layout reserves `slot_count` aligned slots here.
        unsafe { limits.as_ref() }
    }

    /// The slot holding consumer `consumer_index`'s reserve limit
    /// (`next_to_read + capacity`, or [`UNCLAIMED`]).
    #[inline]
    fn limit(&self, consumer_index: usize) -> &CacheAlignedAtomicSize {
        debug_assert!(consumer_index < self.slot_count);
        // SAFETY: `consumer_index < slot_count`, so the offset stays in bounds.
        let limit = unsafe { self.limits.add(consumer_index) };
        // SAFETY: the slot was initialized at construction.
        unsafe { limit.as_ref() }
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use crate::shmem::Region;
    use std::cell::Cell;
    use std::num::NonZeroUsize;

    fn consumer_state(slot_count: usize) -> (std::sync::Arc<Region>, ConsumerState) {
        let size = ConsumerState::block_size(slot_count).unwrap().max(1);
        let region = Region::alloc(NonZeroUsize::new(size).unwrap()).unwrap();
        // SAFETY: freshly allocated block, initialized once.
        unsafe { ConsumerState::init(region.addr(), slot_count) };
        // SAFETY: just initialized with this slot count.
        let state = unsafe { ConsumerState::from_block(region.addr(), slot_count) };
        (region, state)
    }

    fn lane_consumer_state(
        slot_count: usize,
        capacity: usize,
    ) -> (std::sync::Arc<Region>, LaneConsumerState) {
        let size = LaneConsumerState::block_size(slot_count).unwrap().max(1);
        let region = Region::alloc(NonZeroUsize::new(size).unwrap()).unwrap();
        // SAFETY: freshly allocated block, initialized once.
        unsafe { LaneConsumerState::init(region.addr(), slot_count) };
        // SAFETY: just initialized with this slot count.
        let state = unsafe { LaneConsumerState::from_block(region.addr(), slot_count, capacity) };
        (region, state)
    }

    fn owner(tag: u32) -> ConsumerOwner {
        ConsumerOwner::new(NonZeroU32::new(tag).unwrap())
    }

    #[test]
    fn consumer_state_acquires_releases_and_recovers_indices() {
        let (_region, state) = consumer_state(2);

        assert_eq!(state.len(), 2);
        assert_eq!(state.acquire(None).unwrap(), 0);
        assert_eq!(state.acquire(None).unwrap(), 1);
        assert!(matches!(
            state.acquire(None),
            Err(Error::ConsumerSlotsExhausted)
        ));

        assert!(matches!(
            state.begin_recovery(0, None),
            Ok(ConsumerRecoveryMode::RestartJoin)
        ));
        state.activate(0, None);
        assert!(matches!(
            state.begin_recovery(0, None),
            Ok(ConsumerRecoveryMode::Resume)
        ));

        state.release(0);
        assert_eq!(state.acquire(None).unwrap(), 0);

        state.release(1);
        assert!(matches!(
            state.begin_recovery(1, None),
            Ok(ConsumerRecoveryMode::RestartJoin)
        ));
        assert!(matches!(
            state.acquire(None),
            Err(Error::ConsumerSlotsExhausted)
        ));
    }

    #[test]
    fn consumer_state_zero_slots_are_exhausted() {
        let (_region, state) = consumer_state(0);

        assert_eq!(state.len(), 0);
        assert!(matches!(
            state.acquire(None),
            Err(Error::ConsumerSlotsExhausted)
        ));
    }

    #[test]
    fn a_slot_joined_without_an_owner_holds_the_words_it_always_held() {
        let (_region, state) = consumer_state(1);

        assert_eq!(state.acquire(None).unwrap(), 0);
        assert_eq!(state.word(0), CONSUMER_JOINING);
        state.activate(0, None);
        assert_eq!(state.word(0), CONSUMER_ACTIVE);
        assert_eq!(state.owner(0), None);
        state.release(0);
        assert_eq!(state.word(0), CONSUMER_FREE);
    }

    #[test]
    fn an_owned_slot_records_its_owner_from_the_claim_on_and_is_free_once_released() {
        let (_region, state) = consumer_state(1);

        assert_eq!(state.acquire(Some(owner(7))).unwrap(), 0);
        assert_eq!(state.owner(0), Some(owner(7)));
        assert_eq!(state.word(0) & PHASE_MASK, CONSUMER_JOINING);
        state.activate(0, Some(owner(7)));
        assert_eq!(state.owner(0), Some(owner(7)));
        assert_eq!(state.word(0) & PHASE_MASK, CONSUMER_ACTIVE);
        assert!(matches!(
            state.acquire(None),
            Err(Error::ConsumerSlotsExhausted)
        ));

        state.release(0);
        assert_eq!(state.word(0), CONSUMER_FREE);
        assert_eq!(state.acquire(None).unwrap(), 0);
    }

    #[test]
    fn an_owned_recovery_takes_the_slot_of_its_owner_in_the_phase_it_was_left() {
        let (_region, state) = consumer_state(1);
        state.acquire(Some(owner(7))).unwrap();
        let joining = state.word(0);

        assert!(matches!(
            state.begin_recovery(0, Some(owner(7))),
            Ok(ConsumerRecoveryMode::RestartJoin)
        ));
        assert_eq!(state.word(0), joining);

        state.activate(0, Some(owner(7)));
        let active = state.word(0);
        assert!(matches!(
            state.begin_recovery(0, Some(owner(7))),
            Ok(ConsumerRecoveryMode::Resume)
        ));
        assert_eq!(state.word(0), active);
    }

    #[test]
    fn an_owned_recovery_is_refused_a_slot_of_another_owner_of_none_or_free_and_leaves_it() {
        let (_region, state) = consumer_state(1);
        let refused = |state: &ConsumerState| {
            let before = state.word(0);
            let refused = matches!(
                state.begin_recovery(0, Some(owner(7))),
                Err(Error::ConsumerOwnerMismatch)
            );
            refused && state.word(0) == before
        };

        assert!(refused(&state));

        state.acquire(None).unwrap();
        assert!(refused(&state));
        state.activate(0, None);
        assert!(refused(&state));
        state.release(0);

        state.acquire(Some(owner(8))).unwrap();
        assert!(refused(&state));
        state.activate(0, Some(owner(8)));
        assert!(refused(&state));
        state.release(0);

        state.acquire(Some(owner(7 | (1 << 31)))).unwrap();
        assert!(refused(&state));
    }

    #[test]
    fn a_recovery_without_an_owner_takes_an_owned_slot_and_records_no_owner() {
        let (_region, state) = consumer_state(1);
        state.acquire(Some(owner(7))).unwrap();
        state.activate(0, Some(owner(7)));

        assert!(matches!(
            state.begin_recovery(0, None),
            Ok(ConsumerRecoveryMode::Resume)
        ));
        assert_eq!(state.word(0), CONSUMER_ACTIVE);
        assert!(matches!(
            state.begin_recovery(0, Some(owner(7))),
            Err(Error::ConsumerOwnerMismatch)
        ));

        state.release(0);
        state.acquire(Some(owner(7))).unwrap();
        assert!(matches!(
            state.begin_recovery(0, None),
            Ok(ConsumerRecoveryMode::RestartJoin)
        ));
        assert_eq!(state.word(0), CONSUMER_JOINING);
    }

    #[test]
    fn the_largest_tag_keeps_the_phase_apart() {
        let (_region, state) = consumer_state(1);
        state.acquire(Some(owner(u32::MAX))).unwrap();
        state.activate(0, Some(owner(u32::MAX)));

        assert_eq!(state.owner(0), Some(owner(u32::MAX)));
        assert!(matches!(
            state.begin_recovery(0, Some(owner(u32::MAX))),
            Ok(ConsumerRecoveryMode::Resume)
        ));
    }

    #[test]
    fn lane_consumer_state_tracks_minimum_reserve_limit() {
        let (_region, state) = lane_consumer_state(2, 4);

        assert_eq!(state.reserve_limit(), UNCLAIMED);

        assert_eq!(state.join(0, || 10), 10);
        assert_eq!(state.reserve_limit(), 14);

        state.set_cursor(0, 12);
        assert_eq!(state.reserve_limit(), 16);

        assert_eq!(state.join(1, || 10), 10);
        assert_eq!(state.reserve_limit(), 14);

        state.release(1);
        assert_eq!(state.reserve_limit(), 16);

        state.release(0);
        assert_eq!(state.reserve_limit(), UNCLAIMED);
    }

    #[test]
    fn lane_consumer_state_join_resamples_publication_frontier() {
        let (_region, state) = lane_consumer_state(1, 4);
        let samples = [10, 13];
        let sample_index = Cell::new(0);

        assert_eq!(
            state.join(0, || {
                let index = sample_index.get();
                sample_index.set(index + 1);
                let sample = samples[index];
                if sample == 13 {
                    assert_eq!(state.reserve_limit(), 14);
                }
                sample
            }),
            13
        );
        assert_eq!(sample_index.get(), 2);
        assert_eq!(state.reserve_limit(), 17);
    }

    #[test]
    fn lane_consumer_state_recover_resumes_claimed_slot() {
        let (_region, state) = lane_consumer_state(1, 4);

        state.set_cursor(0, 7);
        assert_eq!(
            state.recover(0, || panic!("claimed slot should not rejoin")),
            7
        );
        assert_eq!(state.reserve_limit(), 11);
    }

    #[test]
    fn lane_consumer_state_recover_unclaimed_slot_joins_frontier() {
        let (_region, state) = lane_consumer_state(1, 4);

        assert_eq!(state.recover(0, || 12), 12);
        assert_eq!(state.reserve_limit(), 16);
    }
}
