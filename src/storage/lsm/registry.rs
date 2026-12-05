//! Which sequences readers are reading at, so that flush and compaction
//! keep the versions those reads need and may drop the rest.
//!
//! A reader registers the visible sequence and holds the registration (a
//! [`Pin`]) for as long as it reads. The *horizon* is the oldest sequence
//! anyone may still read at: the oldest registered one, or the visible
//! sequence if there is none. A version at or below the horizon that a
//! newer version at or below the horizon replaces is needed by no one.
//!
//! Registering must not race with working out the horizon: a reader that
//! read the visible sequence `v` but had not yet recorded it could be
//! missed, and versions it needs dropped. So the horizon, once worked out,
//! is published (`gc_floor`, which only grows), and the registrations are
//! looked at again; a reader checks the floor after recording its
//! sequence, and if the floor has passed it, it starts again from the
//! (newer) visible sequence. Either the second look sees the reader, or the
//! reader sees the floor - the two sides are ordered by `SeqCst`.
//!
//! Registrations are spread over stripes, each its own lock, so readers on
//! different cores seldom meet.

use std::collections::BTreeMap;
use std::sync::atomic::{fence, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use parking_lot::Mutex;

/// Number of stripes registrations are spread over.
const STRIPES: usize = 32;

/// The sequences being read at.
pub struct SnapshotRegistry {
    /// Per stripe: sequence -> how many registrations hold it.
    stripes: Box<[Mutex<BTreeMap<u64, usize>>]>,
    /// Picks a stripe for each registration.
    next_stripe: AtomicUsize,
    /// No reader may register below this: the horizon some flush or
    /// compaction worked out. Only grows.
    gc_floor: AtomicU64,
    /// The newest horizon [`SnapshotRegistry::horizon`] has returned. Every
    /// registration alive once it returned, and every one made since, is
    /// at or above it, so it stays a horizon for good.
    settled: AtomicU64,
}

/// A registration: while it lives, the versions a read at its sequence
/// needs are kept.
pub struct Pin {
    registry: Arc<SnapshotRegistry>,
    stripe: usize,
    seq: u64,
}

impl Pin {
    /// The sequence registered.
    pub fn seq(&self) -> u64 {
        self.seq
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        let mut stripe = self.registry.stripes[self.stripe].lock();
        if let Some(count) = stripe.get_mut(&self.seq) {
            *count -= 1;
            if *count == 0 {
                stripe.remove(&self.seq);
            }
        }
    }
}

impl SnapshotRegistry {
    pub fn new() -> Self {
        Self {
            stripes: (0..STRIPES).map(|_| Mutex::new(BTreeMap::new())).collect(),
            next_stripe: AtomicUsize::new(0),
            gc_floor: AtomicU64::new(0),
            settled: AtomicU64::new(0),
        }
    }

    /// Register a read at the visible sequence, which `visible` gives.
    /// `visible` must never go down, and must never be below a published
    /// horizon (the horizon is at most the visible sequence when worked
    /// out).
    pub fn pin(self: &Arc<Self>, visible: &AtomicU64) -> Pin {
        self.pin_with(visible, || {})
    }

    /// [`Self::pin`], calling `between` after reading the visible sequence
    /// and before recording it: where a horizon worked out meanwhile would
    /// miss the reader. For tests to step in there.
    fn pin_with(self: &Arc<Self>, visible: &AtomicU64, mut between: impl FnMut()) -> Pin {
        let stripe = self.next_stripe.fetch_add(1, Ordering::Relaxed) % STRIPES;
        loop {
            let seq = visible.load(Ordering::SeqCst);
            between();
            *self.stripes[stripe].lock().entry(seq).or_insert(0) += 1;
            let pin = Pin {
                registry: Arc::clone(self),
                stripe,
                seq,
            };
            // Recorded, then the floor: see the module comment.
            fence(Ordering::SeqCst);
            if self.gc_floor.load(Ordering::SeqCst) <= seq {
                return pin;
            }
            // A horizon past this sequence was worked out without seeing
            // it: try again at the newer visible sequence.
            drop(pin);
        }
    }

    /// The oldest sequence registered, if any.
    fn oldest(&self) -> Option<u64> {
        self.stripes
            .iter()
            .filter_map(|stripe| stripe.lock().keys().next().copied())
            .min()
    }

    /// The horizon: no read at a sequence below it can start or is under
    /// way. Versions at or below it that a newer one at or below it
    /// replaces may be dropped.
    pub fn horizon(&self, visible: &AtomicU64) -> u64 {
        let first = self
            .oldest()
            .map_or(visible.load(Ordering::SeqCst), |oldest| {
                oldest.min(visible.load(Ordering::SeqCst))
            });
        self.gc_floor.fetch_max(first, Ordering::SeqCst);
        // Published, then a second look: see the module comment.
        fence(Ordering::SeqCst);
        let horizon = self.oldest().map_or(first, |oldest| oldest.min(first));
        self.settled.fetch_max(horizon, Ordering::SeqCst);
        horizon
    }

    /// A horizon without working one out: the newest one returned so far.
    /// Older than the true horizon by however much has changed since.
    pub fn settled(&self) -> u64 {
        self.settled.load(Ordering::SeqCst)
    }

    /// How many registrations there are, and the oldest sequence among
    /// them.
    pub fn stats(&self) -> (usize, Option<u64>) {
        let mut count = 0;
        let mut oldest: Option<u64> = None;
        for stripe in self.stripes.iter() {
            let stripe = stripe.lock();
            count += stripe.values().sum::<usize>();
            if let Some(first) = stripe.keys().next() {
                oldest = Some(oldest.map_or(*first, |o| o.min(*first)));
            }
        }
        (count, oldest)
    }
}

impl Default for SnapshotRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_horizon_is_the_oldest_registered_sequence() {
        let registry = Arc::new(SnapshotRegistry::new());
        let visible = AtomicU64::new(10);
        assert_eq!(registry.horizon(&visible), 10, "no reader: visible");
        let a = registry.pin(&visible);
        visible.store(20, Ordering::SeqCst);
        let b = registry.pin(&visible);
        let c = registry.pin(&visible);
        assert_eq!((a.seq(), b.seq(), c.seq()), (10, 20, 20));
        visible.store(30, Ordering::SeqCst);
        assert_eq!(registry.horizon(&visible), 10);
        assert_eq!(registry.stats(), (3, Some(10)));
        drop(a);
        assert_eq!(registry.horizon(&visible), 20);
        drop(b);
        assert_eq!(registry.horizon(&visible), 20, "c still reads at 20");
        drop(c);
        assert_eq!(registry.horizon(&visible), 30);
        assert_eq!(registry.stats(), (0, None));
    }

    /// The race the floor is for: a horizon worked out after a reader read
    /// the visible sequence but before it recorded it.
    #[test]
    fn a_reader_missed_by_a_horizon_starts_again() {
        let registry = Arc::new(SnapshotRegistry::new());
        let visible = AtomicU64::new(10);
        let mut first = true;
        let pin = registry.pin_with(&visible, || {
            if std::mem::take(&mut first) {
                visible.store(20, Ordering::SeqCst);
                // Nobody registered: everything up to 20 may go.
                assert_eq!(registry.horizon(&visible), 20);
            }
        });
        assert_eq!(pin.seq(), 20, "10's versions may be gone: read at 20");
        assert_eq!(registry.stats(), (1, Some(20)));
    }

    #[test]
    fn a_reader_never_registers_below_a_published_horizon() {
        let registry = Arc::new(SnapshotRegistry::new());
        let visible = AtomicU64::new(5);
        // A horizon of 5 was published; the visible sequence moves on.
        assert_eq!(registry.horizon(&visible), 5);
        visible.store(8, Ordering::SeqCst);
        let pin = registry.pin(&visible);
        assert!(pin.seq() >= 5);
        assert_eq!(registry.horizon(&visible), 8);
    }

    /// Readers register and let go while another thread works out
    /// horizons and the visible sequence moves on. Every horizon worked out
    /// by a call that began after a registration was made keeps that
    /// registration's versions.
    #[test]
    fn horizons_never_pass_a_live_reader() {
        use std::sync::atomic::AtomicBool;
        let registry = Arc::new(SnapshotRegistry::new());
        let visible = Arc::new(AtomicU64::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        // The latest horizon and how many have been worked out.
        let latest = Arc::new(Mutex::new((0u64, 0u64)));
        let writer = {
            let (visible, stop) = (Arc::clone(&visible), Arc::clone(&stop));
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    visible.fetch_add(1, Ordering::SeqCst);
                    std::thread::yield_now();
                }
            })
        };
        let collector = {
            let (registry, visible, stop, latest) = (
                Arc::clone(&registry),
                Arc::clone(&visible),
                Arc::clone(&stop),
                Arc::clone(&latest),
            );
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let horizon = registry.horizon(&visible);
                    let mut latest = latest.lock();
                    *latest = (latest.0 + 1, horizon);
                }
            })
        };
        let readers: Vec<_> = (0..4)
            .map(|_| {
                let (registry, visible, latest) = (
                    Arc::clone(&registry),
                    Arc::clone(&visible),
                    Arc::clone(&latest),
                );
                std::thread::spawn(move || {
                    for _ in 0..2_000 {
                        let pin = registry.pin(&visible);
                        let seen = latest.lock().0;
                        // Two more: the second began after this pin.
                        loop {
                            let (count, horizon) = *latest.lock();
                            if count >= seen + 2 {
                                assert!(horizon <= pin.seq(), "{horizon} > {}", pin.seq());
                                break;
                            }
                            std::thread::yield_now();
                        }
                    }
                })
            })
            .collect();
        for reader in readers {
            reader.join().unwrap();
        }
        stop.store(true, Ordering::Relaxed);
        writer.join().unwrap();
        collector.join().unwrap();
    }
}
