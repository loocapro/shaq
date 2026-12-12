//! Small models of broadcast protocols.
//! Cursor assertions check cell protection without tracking payload accesses.

use super::*;
use crate::sync::atomic::AtomicUsize;
use loom::thread;

const CAPACITY: usize = 1;

fn broadcast() -> Broadcast<usize> {
    let config = BroadcastConfig {
        capacity: CAPACITY,
        producer_slots: 1,
        consumer_slots: 1,
    };
    let layout = QueueLayout::new::<usize>(&config).unwrap();
    let region = Region::alloc(NonZeroUsize::new(layout.total).unwrap()).unwrap();
    // SAFETY: fresh heap allocation, initialized once with this queue layout.
    let queue = unsafe { SharedQueue::create_in_region::<usize>(&region, &config, 0) }.unwrap();
    Broadcast::from_queue(queue)
}

// Tests the publication-based double-sample join handshake. A racing consumer
// must either start past earlier publications or install a limit that prevents
// the producer from overwriting its unread cell, including while a guard is held.
#[test]
fn joining_consumer_protects_unread_cell() {
    loom::model(|| {
        let broadcast = broadcast();
        let mut producer = broadcast.producer().unwrap();
        let writer = thread::spawn(move || {
            // The first write establishes a frontier while the consumer joins.
            assert!(producer.try_write(0).is_ok());
            // Capacity one: a second write would reuse the same physical cell.
            let _ = producer.try_write(1);
        });

        // Join while the producer can publish either value.
        let mut consumer = broadcast.consumer().unwrap();
        let next = consumer.core.next_for_lane(0);
        // If data is available, hold the guard until writing finishes.
        // Do not dereference the payload: cursor checks detect an overwrite
        // without introducing a data race if the protocol is broken.
        let guard = consumer.try_reserve_read();
        writer.join().unwrap();

        // Joining must either skip earlier publications or constrain the writer.
        // Completing the writer makes this sample observe its final cursor.
        let lane = broadcast.shared_queue.producer_lanes().next().unwrap();
        let published = lane.published();
        assert!(published >= next, "publication precedes the join position");
        assert!(
            published - next <= CAPACITY,
            "producer overwrote an unread cell"
        );

        // Only dropping the guard may release the cell through consumer progress.
        drop(guard);
    });
}

// Tests the release/acquire producer ownership handover. A replacement that
// acquires a released lane must observe the previous owner's publication
// cursor and respect a racing consumer's join limit. Ownership
// transfer must preserve the ordering required by the join handshake.
#[test]
fn replacement_producer_respects_joining_consumer() {
    loom::model(|| {
        let broadcast = broadcast();
        let mut producer = broadcast.producer().unwrap();
        let writer = thread::spawn(move || {
            assert!(producer.try_write(0).is_ok());
            // Release ownership after completing publication.
            drop(producer);
        });

        let replacement_broadcast = broadcast.clone();
        let replacement = thread::spawn(move || {
            // Failure means the old owner is live. Successful acquisition must
            // observe its completed write before checking the consumer's limit.
            if let Ok(mut replacement) = replacement_broadcast.producer() {
                assert_eq!(replacement.lane.published(), 1);
                // Refuse this write if the joining consumer pins the only cell.
                if replacement.try_write(1).is_ok() {
                    assert_eq!(replacement.lane.published(), 2);
                }
            }
        });

        let mut consumer = broadcast.consumer().unwrap();
        let next = consumer.core.next_for_lane(0);
        let guard = consumer.try_reserve_read();
        writer.join().unwrap();
        replacement.join().unwrap();

        // Neither owner may advance past the cell protected by the consumer.
        let lane = broadcast.shared_queue.producer_lanes().next().unwrap();
        let published = lane.published();
        assert!(published >= next, "publication precedes the join position");
        assert!(
            published - next <= CAPACITY,
            "replacement overwrote an unread cell"
        );
        drop(guard);
    });
}

// Tests the parked flag and broadcast wake-counter protocol. Publication
// racing with parking, the condition recheck, or compare-and-sleep must either
// be observed before sleeping or wake the consumer; no wake may be lost.
#[test]
fn publication_wakes_waiter() {
    loom::model(|| {
        let parked = Arc::new(Parked::default());
        let published = Arc::new(AtomicUsize::new(0));
        let wake_word = Arc::new(AtomicUsize::new(0));
        let consumer = {
            let parked = parked.clone();
            let published = published.clone();
            let wake_word = wake_word.clone();
            thread::spawn(move || {
                parked
                    .wait_for(&wake_word, 0, Duration::MAX, || {
                        (published.load(Ordering::Acquire) == 1).then_some(())
                    })
                    .unwrap();
            })
        };

        published.store(1, Ordering::Release);
        parked.wake(&wake_word);
        consumer.join().unwrap();
    });
}

// Two publishers race one parked consumer: the one that finds the flag already
// cleared skips the wake, and the consumer must still see both publications.
#[test]
fn a_publisher_that_finds_the_flag_cleared_loses_no_wake() {
    loom::model(|| {
        let parked = Arc::new(Parked::default());
        let published = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
        let wake_word = Arc::new(AtomicUsize::new(0));
        let publishers: Vec<_> = (0..2)
            .map(|lane| {
                let parked = parked.clone();
                let published = published.clone();
                let wake_word = wake_word.clone();
                thread::spawn(move || {
                    published[lane].store(1, Ordering::Release);
                    parked.wake(&wake_word);
                })
            })
            .collect();

        parked
            .wait_for(&wake_word, 0, Duration::MAX, || {
                published
                    .iter()
                    .all(|lane| lane.load(Ordering::Acquire) == 1)
                    .then_some(())
            })
            .unwrap();
        for publisher in publishers {
            publisher.join().unwrap();
        }
    });
}

fn owner(tag: u32) -> ConsumerOwner {
    ConsumerOwner::new(core::num::NonZeroU32::new(tag).unwrap())
}

/// Leaves the only consumer index as a consumer of `owner` that died after it
/// joined every lane: nothing releases the slot.
fn killed_owned_consumer(broadcast: &Broadcast<usize>, owner: ConsumerOwner) -> usize {
    let queue = &broadcast.shared_queue;
    let index = queue.acquire_consumer_index(Some(owner)).unwrap();
    for lane in queue.producer_lanes() {
        ConsumerCore::join_lane(&lane, index);
    }
    queue.activate_consumer_index(index, Some(owner));
    index
}

// Tests an owned recovery against a consumer that joins concurrently without
// serializing with it. Recovery never frees the word it takes, so the joining
// consumer must be refused, and recovery must take the dead owner's index.
#[test]
fn owned_recovery_races_a_join_without_sharing_the_index() {
    loom::model(|| {
        let broadcast = broadcast();
        let index = killed_owned_consumer(&broadcast, owner(7));
        let joiner_broadcast = broadcast.clone();
        let joiner =
            thread::spawn(move || joiner_broadcast.consumer().map(|consumer| consumer.index()));

        // SAFETY: the consumer that joined with owner 7 is dead and no other
        // recovery or force-release runs.
        let recovered = unsafe { broadcast.recover_consumer_owned(index, owner(7)) };

        assert!(matches!(
            joiner.join().unwrap(),
            Err(Error::ConsumerSlotsExhausted)
        ));
        assert_eq!(recovered.unwrap().index(), index);
    });
}

// A consumer that recorded no owner joins the free index while an owned
// recovery looks for its dead owner, which died before it claimed the index.
// Whichever comes first, recovery is refused and the joining consumer keeps the
// index, recorded without an owner.
#[test]
fn owned_recovery_of_a_free_index_never_takes_it_from_a_racing_join() {
    loom::model(|| {
        let broadcast = broadcast();
        let joiner_broadcast = broadcast.clone();
        let joiner = thread::spawn(move || joiner_broadcast.consumer().unwrap());

        // SAFETY: owner 7 holds no handle and no other recovery or
        // force-release runs.
        let recovered = unsafe { broadcast.recover_consumer_owned(0, owner(7)) };

        assert!(matches!(recovered, Err(Error::ConsumerOwnerMismatch)));
        let joined = joiner.join().unwrap();
        let state = &broadcast.shared_queue.consumer_state;
        assert_eq!(state.owner(joined.index()), None);
        assert_eq!(
            state.word(joined.index()),
            1,
            "the joined consumer is active"
        );
    });
}

// An owned join and a join without owner race for the only index. The owner is
// written by the swap that claims the index, so an observer never sees the
// owned consumer's claim without its owner, and the slot records the owner
// exactly when the owned join won.
#[test]
fn an_owned_join_claims_the_index_with_its_owner_in_one_step() {
    loom::model(|| {
        let broadcast = broadcast();
        let owned_broadcast = broadcast.clone();
        let owned = thread::spawn(move || owned_broadcast.consumer_owned(owner(7)).ok());
        let observed = broadcast.shared_queue.consumer_state.word(0);
        let plain = broadcast.consumer().ok();
        let owned = owned.join().unwrap();

        assert!(owned.is_some() != plain.is_some(), "one join wins");
        if owned.is_some() {
            assert!(
                observed == 0 || observed >> 32 == 7,
                "claimed without owner"
            );
        }
        let recorded = broadcast.shared_queue.consumer_state.owner(0);
        assert_eq!(recorded, owned.as_ref().map(|_| owner(7)));
    });
}
