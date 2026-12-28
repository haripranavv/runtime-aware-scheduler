//! Counting of tasks that are executing on this worker.

use std::sync::{Arc, Mutex};

use crate::WorkerState;

/// Holds one slot in `WorkerState::active_tasks` for as long as it lives.
///
/// The slot is released on drop, so it cannot leak when a caller disconnects and
/// the future serving its RPC is cancelled, or when an execution panics. Move the
/// guard into whatever performs the work: blocking work outlives a cancelled RPC
/// and must stay counted until it has really stopped.
pub struct ActiveTaskGuard {
    state: Arc<Mutex<WorkerState>>,
}

impl ActiveTaskGuard {
    /// Take a slot. `locked` is the caller's guard on the same `state`, so the
    /// admission checks and the increment happen under one lock.
    pub fn acquire(state: &Arc<Mutex<WorkerState>>, locked: &mut WorkerState) -> Self {
        locked.active_tasks += 1;
        locked.publish_metrics();
        Self {
            state: Arc::clone(state),
        }
    }
}

impl Drop for ActiveTaskGuard {
    fn drop(&mut self) {
        // Runs during unwinding too, so it must not panic on a poisoned lock.
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.active_tasks = state.active_tasks.saturating_sub(1);
        state.publish_metrics();
    }
}
