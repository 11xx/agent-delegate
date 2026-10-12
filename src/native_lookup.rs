use crate::status::SessionFileObservation;
use std::collections::HashMap;
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

const LOOKUP_WAIT: Duration = Duration::from_millis(50);
/// Test seam: a whole number of milliseconds here delays every native lookup
/// before it starts, so a lookup outlasts its probe wait on any machine
/// instead of depending on how fast a store scan runs.
const LOOKUP_DELAY_OVERRIDE: &str = "AGENT_DELEGATE_LOOKUP_DELAY_MS";

fn lookup_delay() -> Duration {
    std::env::var(LOOKUP_DELAY_OVERRIDE)
        .ok()
        .and_then(|millis| millis.parse().ok())
        .map_or(Duration::ZERO, Duration::from_millis)
}
const RESULT_LIFETIME: Duration = Duration::from_secs(1);
const MAX_LOOKUPS: usize = 32;

struct Lookup {
    receiver: Receiver<SessionFileObservation>,
    result: Option<(Instant, SessionFileObservation)>,
}

#[derive(Default)]
pub(crate) struct LookupCache {
    entries: HashMap<String, Lookup>,
}

impl LookupCache {
    pub(crate) fn observe_fresh(
        &mut self,
        key: String,
        load: impl FnOnce() -> SessionFileObservation + Send + 'static,
    ) -> SessionFileObservation {
        self.observe_with(key, load, true, Duration::from_millis(500), lookup_delay())
    }

    pub(crate) fn observe(
        &mut self,
        key: String,
        load: impl FnOnce() -> SessionFileObservation + Send + 'static,
    ) -> SessionFileObservation {
        self.observe_with(key, load, false, LOOKUP_WAIT, lookup_delay())
    }

    fn observe_with(
        &mut self,
        key: String,
        load: impl FnOnce() -> SessionFileObservation + Send + 'static,
        fresh: bool,
        wait: Duration,
        delay: Duration,
    ) -> SessionFileObservation {
        self.entries.retain(|_, lookup| {
            // Harvest abandoned probes too, so finished workers release capacity.
            if lookup.result.is_none() {
                match lookup.receiver.try_recv() {
                    Ok(result) => lookup.result = Some((Instant::now(), result)),
                    Err(mpsc::TryRecvError::Disconnected) => {
                        lookup.result =
                            Some((Instant::now(), unavailable("native lookup worker stopped")));
                    }
                    Err(mpsc::TryRecvError::Empty) => {}
                }
            }
            lookup
                .result
                .as_ref()
                .is_none_or(|(at, _)| at.elapsed() < RESULT_LIFETIME)
        });
        if fresh
            && self
                .entries
                .get(&key)
                .is_some_and(|lookup| lookup.result.is_some())
        {
            self.entries.remove(&key);
        }
        if !self.entries.contains_key(&key) {
            if self.entries.len() >= MAX_LOOKUPS {
                return unavailable("native lookup capacity reached");
            }
            let (sender, receiver) = mpsc::channel();
            std::thread::spawn(move || {
                std::thread::sleep(delay);
                let _ = sender.send(load());
            });
            self.entries.insert(
                key.clone(),
                Lookup {
                    receiver,
                    result: None,
                },
            );
        }
        let lookup = self.entries.get_mut(&key).unwrap();
        if let Some((_, result)) = &lookup.result {
            return result.clone();
        }
        match lookup.receiver.recv_timeout(wait) {
            Ok(result) => {
                lookup.result = Some((Instant::now(), result.clone()));
                result
            }
            Err(mpsc::RecvTimeoutError::Timeout) => unavailable("native lookup pending"),
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                let result = unavailable("native lookup worker stopped");
                lookup.result = Some((Instant::now(), result.clone()));
                result
            }
        }
    }
}

/// Run `work` on its own thread and stop waiting for it after `limit`. An
/// abandoned worker finishes on its own and its result is dropped.
pub(crate) fn bounded<T: Send + 'static>(
    limit: Duration,
    work: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    let (sender, receiver) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = sender.send(work());
    });
    receiver.recv_timeout(limit).ok()
}

pub(crate) fn unavailable(detail: &str) -> SessionFileObservation {
    SessionFileObservation::Unavailable {
        detail: detail.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn terminal_probe_refreshes_a_cached_miss() {
        let mut cache = LookupCache::default();
        cache.observe("terminal".into(), || SessionFileObservation::Missing {
            expected: "recording.jsonl".into(),
        });
        let found = SessionFileObservation::Found {
            path: "recording.jsonl".into(),
            age_secs: Some(0),
        };
        assert_eq!(
            cache.observe_fresh("terminal".into(), {
                let found = found.clone();
                move || found
            }),
            found
        );
    }

    #[test]
    fn completed_misses_expire_for_late_recordings() {
        let mut cache = LookupCache::default();
        let missing = SessionFileObservation::Missing {
            expected: "recording.jsonl".into(),
        };
        assert_eq!(
            cache.observe("late".into(), {
                let missing = missing.clone();
                move || missing
            }),
            missing
        );
        assert_eq!(
            cache.observe("late".into(), || panic!("cached miss rescanned")),
            missing
        );
        std::thread::sleep(RESULT_LIFETIME + Duration::from_millis(20));
        let found = SessionFileObservation::Found {
            path: "recording.jsonl".into(),
            age_secs: Some(0),
        };
        assert_eq!(
            cache.observe("late".into(), {
                let found = found.clone();
                move || found
            }),
            found
        );
    }

    #[test]
    fn a_delayed_lookup_outlasts_its_probe_wait() {
        let mut cache = LookupCache::default();
        let found = SessionFileObservation::Found {
            path: "recording.jsonl".into(),
            age_secs: Some(0),
        };
        let load = {
            let found = found.clone();
            move || found
        };
        assert_eq!(
            cache.observe_with(
                "delayed".into(),
                load,
                false,
                LOOKUP_WAIT,
                Duration::from_millis(400)
            ),
            unavailable("native lookup pending")
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let observed = cache.observe_with(
                "delayed".into(),
                || panic!("lookup duplicated"),
                false,
                LOOKUP_WAIT,
                Duration::ZERO,
            );
            if observed == found {
                break;
            }
            assert!(Instant::now() < deadline, "the lookup never finished");
        }
    }

    #[test]
    fn bounded_work_returns_its_answer_or_gives_up_at_the_limit() {
        assert_eq!(bounded(Duration::from_secs(5), || 7), Some(7));
        let started = Instant::now();
        let slow = bounded(Duration::from_millis(50), || {
            std::thread::sleep(Duration::from_millis(400));
        });
        assert_eq!(slow, None);
        assert!(started.elapsed() < Duration::from_millis(300));
    }

    #[test]
    fn slow_miss_is_bounded_and_keeps_store_failures() {
        let mut cache = LookupCache::default();
        let started = Instant::now();
        let observation = cache.observe("absent".into(), || {
            std::thread::sleep(Duration::from_millis(250));
            SessionFileObservation::Unavailable {
                detail: "store failed".into(),
            }
        });
        assert!(started.elapsed() < Duration::from_millis(150));
        assert!(matches!(
            observation,
            SessionFileObservation::Unavailable { .. }
        ));
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(
            cache.observe("absent".into(), || panic!("lookup duplicated")),
            SessionFileObservation::Unavailable {
                detail: "store failed".into()
            }
        );
    }
}
