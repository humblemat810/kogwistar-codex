//! Cancellation primitives for governed agent runs.
//!
//! Cancellation is a cooperative signal, not an authority decision. A token
//! only stops a run from starting or continuing work; it never grants,
//! widens, or otherwise changes a capability, delegation, or credential.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How an interruptible wait ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SleepOutcome {
    Elapsed,
    Interrupted,
}

#[derive(Clone, Debug, Default)]
pub struct CancellationToken {
    cancelled: Arc<AtomicBool>,
    reason: Arc<Mutex<String>>,
}

impl CancellationToken {
    pub fn new() -> Self {
        Self::default()
    }

    /// Request cancellation. Repeated requests keep the first reason.
    pub fn request_cancel(&self, reason: &str) {
        if !self.cancelled.swap(true, Ordering::SeqCst) {
            if let Ok(mut stored) = self.reason.lock() {
                stored.clear();
                stored.push_str(reason);
            }
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    pub fn reason(&self) -> String {
        self.reason
            .lock()
            .map(|value| value.clone())
            .unwrap_or_default()
    }
}

/// Wait without blocking the caller past one interval.
///
/// An agent that waits internally must not sleep for the whole duration: the
/// wait is a series of short sleeps so a steer or cancel is noticed within
/// one interval.
pub fn interruptible_sleep_until<F>(
    seconds: f64,
    interval: Duration,
    should_stop: F,
) -> SleepOutcome
where
    F: Fn() -> bool,
{
    if seconds.is_nan() || seconds < 0.0 || interval.is_zero() {
        return SleepOutcome::Elapsed;
    }
    let deadline = Instant::now() + Duration::from_secs_f64(seconds);
    loop {
        if should_stop() {
            return SleepOutcome::Interrupted;
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return SleepOutcome::Elapsed;
        }
        std::thread::sleep(remaining.min(interval));
    }
}

/// Wait until the token is cancelled, or the wait expires.
pub fn interruptible_sleep(
    seconds: f64,
    token: Option<&CancellationToken>,
    interval: Duration,
) -> SleepOutcome {
    interruptible_sleep_until(seconds, interval, || {
        token.is_some_and(|token| token.is_cancelled())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn interruptible_sleep_returns_early_when_the_token_trips() {
        let token = CancellationToken::new();
        let signal = token.clone();
        let handle = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            signal.request_cancel("steer");
        });

        let outcome = interruptible_sleep(5.0, Some(&token), Duration::from_millis(10));

        handle.join().unwrap();
        assert_eq!(outcome, SleepOutcome::Interrupted);
    }

    #[test]
    fn interruptible_sleep_elapses_when_nothing_interrupts_it() {
        let token = CancellationToken::new();

        let outcome = interruptible_sleep(0.05, Some(&token), Duration::from_millis(10));

        assert_eq!(outcome, SleepOutcome::Elapsed);
    }

    #[test]
    fn interruptible_sleep_until_breaks_on_a_steer_flag() {
        let mut steered = false;

        let outcome = interruptible_sleep_until(0.05, Duration::from_millis(10), || steered);

        assert_eq!(outcome, SleepOutcome::Elapsed);
        steered = true;
        let outcome = interruptible_sleep_until(5.0, Duration::from_millis(10), || steered);
        assert_eq!(outcome, SleepOutcome::Interrupted);
    }
}
