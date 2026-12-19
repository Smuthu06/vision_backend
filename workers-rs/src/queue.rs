//! The Worker message queue: one FIFO lane per priority, highest lane dequeued first.

use std::any::Any;
use std::collections::VecDeque;
use std::sync::{Condvar, Mutex};

use crate::Priority;

/// Message data. Any `Send` value can travel between Workers.
pub type Payload = Box<dyn Any + Send>;

/// A queued message plus the debug details the Message Log needs.
pub struct Envelope {
    pub case: String,
    pub data: Payload,
    /// `{:?}` of the data (empty when no debugger is attached or the data is `()`).
    pub data_preview: String,
    pub priority: Priority,
    pub enq_worker: String,
    pub enq_case: String,
    /// High-resolution enqueue time (seconds since the app started), the Message Log's "Count (sec)".
    pub count_sec: f64,
    /// Wall-clock enqueue time, Unix ms.
    pub epoch_ms: u64,
}

impl std::fmt::Debug for Envelope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Envelope")
            .field("case", &self.case)
            .field("data", &self.data_preview)
            .field("priority", &self.priority)
            .field("enq_worker", &self.enq_worker)
            .field("enq_case", &self.enq_case)
            .finish_non_exhaustive()
    }
}

struct Inner {
    lanes: [VecDeque<Envelope>; 4],
    closed: bool,
}

/// Unbounded multi-producer, single-consumer priority queue.
pub struct MsgQueue {
    inner: Mutex<Inner>,
    cv: Condvar,
}

impl Default for MsgQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl MsgQueue {
    pub fn new() -> Self {
        MsgQueue {
            inner: Mutex::new(Inner { lanes: Default::default(), closed: false }),
            cv: Condvar::new(),
        }
    }

    /// Enqueue. Fails (and hands the envelope back) once the owning Worker has stopped.
    #[allow(clippy::result_large_err)]
    pub fn push(&self, env: Envelope) -> Result<(), Envelope> {
        let mut g = self.inner.lock().unwrap();
        if g.closed {
            return Err(env);
        }
        g.lanes[env.priority as usize].push_back(env);
        drop(g);
        self.cv.notify_one();
        Ok(())
    }

    /// Block until a message arrives. `None` once the queue is closed and empty.
    pub fn pop(&self) -> Option<Envelope> {
        let mut g = self.inner.lock().unwrap();
        loop {
            for lane in g.lanes.iter_mut().rev() {
                if let Some(e) = lane.pop_front() {
                    return Some(e);
                }
            }
            if g.closed {
                return None;
            }
            g = self.cv.wait(g).unwrap();
        }
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap().lanes.iter().map(|l| l.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Refuse further messages and drop what is still queued. Returns the number dropped.
    pub fn close(&self) -> usize {
        let mut g = self.inner.lock().unwrap();
        g.closed = true;
        let n = g.lanes.iter().map(|l| l.len()).sum();
        for l in g.lanes.iter_mut() {
            l.clear();
        }
        drop(g);
        self.cv.notify_all();
        n
    }

    pub fn is_closed(&self) -> bool {
        self.inner.lock().unwrap().closed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(case: &str, p: Priority) -> Envelope {
        Envelope {
            case: case.into(),
            data: Box::new(()),
            data_preview: String::new(),
            priority: p,
            enq_worker: "t".into(),
            enq_case: "t".into(),
            count_sec: 0.0,
            epoch_ms: 0,
        }
    }

    #[test]
    fn higher_priority_first_fifo_within_lane() {
        let q = MsgQueue::new();
        q.push(env("n1", Priority::Normal)).unwrap();
        q.push(env("l1", Priority::Low)).unwrap();
        q.push(env("h1", Priority::High)).unwrap();
        q.push(env("n2", Priority::Normal)).unwrap();
        q.push(env("u1", Priority::Urgent)).unwrap();
        let order: Vec<_> = (0..5).map(|_| q.pop().unwrap().case).collect();
        assert_eq!(order, ["u1", "h1", "n1", "n2", "l1"]);
    }

    #[test]
    fn closed_queue_refuses_and_drains() {
        let q = MsgQueue::new();
        q.push(env("a", Priority::Normal)).unwrap();
        assert_eq!(q.close(), 1);
        assert!(q.push(env("b", Priority::Normal)).is_err());
        assert!(q.pop().is_none());
    }
}
