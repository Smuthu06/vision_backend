//! Live state of every traced actor (the Application Manager's data).

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Instant;

use ractor::ActorCell;

use crate::wire::{epoch_ms, ActorInfo, ActorState};

/// Ended actors kept for display.
const KEEP_ENDED: usize = 500;

struct Entry {
    info: ActorInfo,
    /// Dropped when the actor ends.
    cell: Option<ActorCell>,
    busy: Option<Instant>,
}

#[derive(Default)]
pub(crate) struct Registry {
    entries: Mutex<BTreeMap<u64, Entry>>,
}

impl Registry {
    pub fn insert(&self, cell: ActorCell, alias: String, actor_type: String, parent: Option<u64>) {
        let id = cell.get_id().pid();
        let info = ActorInfo {
            id,
            parent,
            alias,
            actor_type,
            state: ActorState::Starting,
            handled: 0,
            errors: 0,
            last_case: String::new(),
            busy_ms: None,
            started_ms: epoch_ms(),
            stopped_ms: None,
        };
        let mut e = self.entries.lock().unwrap();
        e.insert(id, Entry { info, cell: Some(cell), busy: None });
        let ended: Vec<u64> = e.iter().filter(|(_, x)| x.info.state.is_final()).map(|(k, _)| *k).collect();
        for k in ended.iter().take(ended.len().saturating_sub(KEEP_ENDED)) {
            e.remove(k);
        }
    }

    pub fn alias(&self, id: u64) -> Option<String> {
        self.entries.lock().unwrap().get(&id).map(|e| e.info.alias.clone())
    }

    /// False if the actor had already ended, or is in that state already.
    pub fn set_state(&self, id: u64, state: ActorState) -> bool {
        let mut g = self.entries.lock().unwrap();
        let Some(e) = g.get_mut(&id) else { return false };
        if e.info.state.is_final() || e.info.state == state {
            return false;
        }
        e.info.state = state;
        if state.is_final() {
            e.info.stopped_ms = Some(epoch_ms());
            e.cell = None;
            e.busy = None;
        }
        true
    }

    pub fn begin(&self, id: u64, case: &str) {
        if let Some(e) = self.entries.lock().unwrap().get_mut(&id) {
            e.info.last_case = case.into();
            e.busy = Some(Instant::now());
        }
    }

    pub fn end(&self, id: u64) {
        if let Some(e) = self.entries.lock().unwrap().get_mut(&id) {
            e.info.handled += 1;
            e.busy = None;
        }
    }

    pub fn error(&self, id: u64) {
        if let Some(e) = self.entries.lock().unwrap().get_mut(&id) {
            e.info.errors += 1;
        }
    }

    pub fn snapshot(&self) -> Vec<ActorInfo> {
        self.entries
            .lock()
            .unwrap()
            .values_mut()
            .map(|e| {
                // Follows later link/unlink calls; an ended actor keeps its last supervisor.
                if let Some(sup) = e.cell.as_ref().and_then(|c| c.try_get_supervisor()) {
                    e.info.parent = Some(sup.get_id().pid());
                }
                e.info.busy_ms = e.busy.map(|t| t.elapsed().as_secs_f64() * 1e3);
                e.info.clone()
            })
            .collect()
    }
}
