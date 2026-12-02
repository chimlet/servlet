//! Independent generated histories for admission, deadlines, and terminal ownership.
use super::{Phase, Shared};
use crate::telemetry::Outcome;

#[derive(Clone, Copy, Debug)]
enum Event {
    ReadyA,
    ReadyB,
    Recover,
    Shutdown,
    Admit,
    Complete,
    Fail,
    Cancel,
    CleanupFail,
}
struct Model {
    ready: [bool; 2],
    dependency: bool,
    stopped: bool,
    phase: Phase,
    active: u64,
    admitted: u64,
    terminal: [u64; 4],
    cleanup_failures: usize,
}
impl Model {
    fn new() -> Self {
        Self {
            ready: [false; 2],
            dependency: false,
            stopped: false,
            phase: Phase::Starting,
            active: 0,
            admitted: 0,
            terminal: [0; 4],
            cleanup_failures: 0,
        }
    }
    fn admitting(&self) -> bool {
        !self.stopped && self.ready.iter().all(|ready| *ready) && self.dependency
    }
    fn apply(&mut self, event: Event) {
        match event {
            Event::ReadyA => self.ready[0] = true,
            Event::ReadyB => self.ready[1] = true,
            Event::Recover => self.dependency = true,
            Event::Shutdown => self.stopped = true,
            Event::Admit if self.admitting() => {
                self.active += 1;
                self.admitted += 1;
            }
            Event::Complete | Event::Fail | Event::Cancel if self.active > 0 => {
                self.active -= 1;
                self.terminal[match event {
                    Event::Complete => 0,
                    Event::Fail => 1,
                    _ => 3,
                }] += 1;
            }
            Event::CleanupFail => {
                self.stopped = true;
                self.cleanup_failures += 1;
            }
            _ => {}
        }
        if self.admitting() {
            self.phase = Phase::Running;
        }
    }
}

fn replay(history: &[Event]) -> Result<(), String> {
    let shared = Shared::new("model".into());
    let mut model = Model::new();
    let mut workers = [false; 2];
    let mut dependency = false;
    let mut exchanges = Vec::new();
    let mut first_deadline = None;
    let mut failures = Vec::new();
    for event in history {
        model.apply(*event);
        match event {
            Event::ReadyA => workers[0] = true,
            Event::ReadyB => workers[1] = true,
            Event::Recover => dependency = true,
            Event::Shutdown => shared.request_shutdown(),
            Event::Admit if shared.admitting() => exchanges.push(shared.metrics.begin()),
            Event::Complete | Event::Fail | Event::Cancel => {
                if let Some(exchange) = exchanges.pop() {
                    exchange.mark(match event {
                        Event::Complete => Outcome::Completed,
                        Event::Fail => Outcome::Failed,
                        _ => Outcome::Cancelled,
                    });
                }
            }
            Event::CleanupFail => {
                failures.push(crate::Failure {
                    component: "cleanup".into(),
                    kind: crate::FailureKind::Error("injected".into()),
                });
                shared.request_shutdown();
            }
            _ => {}
        }
        if workers.iter().all(|ready| *ready) && dependency {
            shared.begin_running();
        }
        if first_deadline.is_none() {
            first_deadline = shared.requested_at();
        }
        let metrics = shared.metrics.render();
        if shared.admitting() != model.admitting()
            || shared.phase() != model.phase
            || shared.requested_at() != first_deadline
            || failures.len() != model.cleanup_failures
            || !metrics.contains(&format!(
                "servlet_exchanges_admitted_total {}\n",
                model.admitted
            ))
            || !metrics.contains(&format!("servlet_exchanges_active {}\n", model.active))
        {
            return Err(format!("state diverged after {event:?}: {metrics}"));
        }
        for (index, name) in ["completed", "failed", "timed_out", "cancelled"]
            .iter()
            .enumerate()
        {
            if !metrics.contains(&format!("outcome=\"{name}\"}} {}\n", model.terminal[index])) {
                return Err("terminal accounting diverged".into());
            }
        }
    }
    Ok(())
}

fn minimize(mut history: Vec<Event>) -> Vec<Event> {
    let mut index = 0;
    while index < history.len() {
        let mut candidate = history.clone();
        candidate.remove(index);
        if replay(&candidate).is_err() {
            history = candidate;
        } else {
            index += 1;
        }
    }
    history
}

#[test]
fn generated_histories_preserve_closed_admission_and_terminal_outcomes() {
    let events = [
        Event::ReadyA,
        Event::ReadyB,
        Event::Recover,
        Event::Shutdown,
        Event::Admit,
        Event::Complete,
        Event::Fail,
        Event::Cancel,
        Event::CleanupFail,
    ];
    let regression = [
        Event::ReadyA,
        Event::Shutdown,
        Event::ReadyB,
        Event::Recover,
        Event::Admit,
        Event::CleanupFail,
    ];
    assert!(replay(&regression).is_ok());
    for seed in 1..=256_u64 {
        let mut state = seed;
        let history: Vec<Event> = (0..64)
            .map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                events[(state >> 32) as usize % events.len()]
            })
            .collect();
        if let Err(error) = replay(&history) {
            let reduced = minimize(history);
            let directory = std::path::PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap())
                .join("../../work/conformance");
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(
                directory.join(format!("history-{seed}.txt")),
                format!("{reduced:?}\n{error}\n"),
            )
            .unwrap();
            panic!("seed {seed}: {reduced:?}: {error}");
        }
    }
}
