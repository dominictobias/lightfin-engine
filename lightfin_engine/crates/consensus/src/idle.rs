//! The idle strategy shared by the hot polling loops (the matching loop and
//! the consensus service thread).

use std::time::{Duration, Instant};

/// Busy-poll while there is work, keep busy-polling for `spin` after the last
/// productive pass, then sleep `sleep` per empty pass.
///
/// The sleep is a thread sleep, never `tokio::time::sleep`: tokio's timer
/// wheel has millisecond resolution, so a 50 µs async sleep parks for up to
/// ~1 ms - and a quorum commit crosses several such loops.
#[derive(Debug, Clone)]
pub struct Idle {
    spin: Duration,
    sleep: Duration,
    last_active: Instant,
}

impl Idle {
    /// The spin window should cover a quorum round trip, so a lightly loaded
    /// node picks up acks and the next command without paying a sleep.
    pub const DEFAULT_SPIN: Duration = Duration::from_millis(1);
    pub const DEFAULT_SLEEP: Duration = Duration::from_micros(50);

    pub fn new(spin: Duration, sleep: Duration) -> Self {
        Self {
            spin,
            sleep,
            last_active: Instant::now(),
        }
    }

    /// Call once per loop pass with whether the pass did any work.
    pub fn after_pass(&mut self, active: bool) {
        if active {
            self.last_active = Instant::now();
        } else if self.last_active.elapsed() < self.spin {
            std::hint::spin_loop();
        } else {
            std::thread::sleep(self.sleep);
        }
    }
}

impl Default for Idle {
    fn default() -> Self {
        Self::new(Self::DEFAULT_SPIN, Self::DEFAULT_SLEEP)
    }
}
