//! Opt-in instrumentation for the adaptive policy benchmark.
use std::{cell::Cell, sync::mpsc::Sender, time::Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    Fresh,
    Short,
    Long,
}

pub struct Sample {
    pub id: usize,
    pub class: Class,
    pub start: Instant,
    pub end: Instant,
    pub service_ns: u64,
}

thread_local! {
    static MARK: Cell<Option<(usize, Instant, Sender<Sample>)>> = const { Cell::new(None) };
}

/// Call once at poll entry. The worker supplies its actual class and
/// service charge after committing the result, before any local repoll.
pub fn mark(id: usize, tx: &Sender<Sample>) {
    MARK.set(Some((id, Instant::now(), tx.clone())));
}

pub(super) fn finish(fresh: bool, short: bool, charge: i128) {
    if let Some((id, start, tx)) = MARK.take() {
        let class = if fresh {
            Class::Fresh
        } else if short {
            Class::Short
        } else {
            Class::Long
        };
        let _ = tx.send(Sample {
            id,
            class,
            start,
            end: Instant::now(),
            service_ns: charge as u64,
        });
    }
}
