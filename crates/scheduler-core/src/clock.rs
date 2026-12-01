use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::ports::Clock;

/// Deterministic, lock-free virtual clock for fast, zero-flakiness unit tests.
#[derive(Debug, Default)]
pub struct VirtualClock {
    nanos: AtomicU64,
}

impl VirtualClock {
    #[must_use]
    pub const fn new(initial: Duration) -> Self {
        let nanos = Self::duration_to_u64_nanos(initial);
        Self {
            nanos: AtomicU64::new(nanos),
        }
    }

    /// Advances the virtual clock forward by `delta` and returns the new timestamp.
    pub fn advance(&self, delta: Duration) -> Duration {
        let delta_nanos = Self::duration_to_u64_nanos(delta);
        let prev = self.nanos.fetch_add(delta_nanos, Ordering::AcqRel);
        Duration::from_nanos(prev.saturating_add(delta_nanos))
    }

    /// Sets the virtual clock to an explicit timestamp.
    pub fn set(&self, timestamp: Duration) {
        self.nanos
            .store(Self::duration_to_u64_nanos(timestamp), Ordering::Release);
    }

    const fn duration_to_u64_nanos(duration: Duration) -> u64 {
        let nanos = duration.as_nanos();
        if nanos > u64::MAX as u128 {
            u64::MAX
        } else {
            #[allow(clippy::cast_possible_truncation)]
            {
                nanos as u64
            }
        }
    }
}

impl Clock for VirtualClock {
    fn now(&self) -> Duration {
        Duration::from_nanos(self.nanos.load(Ordering::Acquire))
    }
}
