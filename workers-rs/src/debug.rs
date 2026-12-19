//! Debug Client: the background task that streams debug events to a Workers Debug Server.
//!
//! Wire format: one JSON [`DebugEvent`] per line over TCP. The app is the TCP client and the
//! Debug Server is the TCP server, as in Workers for LabVIEW. The client reconnects every second,
//! keeps up to [`PENDING_CAP`] unsent events while the server is away, and counts what it drops.

use std::collections::VecDeque;
use std::io::{BufWriter, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::{Priority, Registry};

/// Unsent events kept while the Debug Server is unreachable.
pub const PENDING_CAP: usize = 50_000;
/// Default Debug Server TCP port.
pub const DEFAULT_PORT: u16 = 5401;

static T0: OnceLock<Instant> = OnceLock::new();

/// High-resolution relative seconds (like LabVIEW's High Resolution Relative Seconds.vi).
pub fn rel_secs() -> f64 {
    T0.get_or_init(Instant::now).elapsed().as_secs_f64()
}

pub fn epoch_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// `YYYY-MM-DD HH:MM:SS.mmm` (UTC) for a Unix-ms timestamp.
pub fn fmt_utc(ms: u64) -> String {
    let secs = (ms / 1000) as i64;
    let (days, sod) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + if m <= 2 { 1 } else { 0 };
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{:03}",
        sod / 3600,
        (sod % 3600) / 60,
        sod % 60,
        ms % 1000
    )
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkerState {
    Initializing,
    Running,
    Exiting,
    Stopped,
}

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogKind {
    /// An ordinary message between MHL cases (no message text).
    Message,
    /// Sent by the Error Handler after a case returned an error.
    Error,
    /// A custom debug message (`ctx.debug(...)`, the Send Debugger Message.vi equivalent).
    User,
}

/// One Message Log row.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct LogRecord {
    pub kind: LogKind,
    pub epoch_ms: u64,
    pub count_sec: f64,
    pub enq_worker: String,
    pub enq_case: String,
    pub deq_worker: String,
    pub deq_case: String,
    pub priority: Priority,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
    /// `{:?}` preview of the message data (empty for `()`).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub data: String,
    /// Time spent in the dequeuing case (ordinary messages only).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<f64>,
    /// Messages still waiting in the dequeuing Worker's queue when this one was taken.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_depth: Option<usize>,
}

/// One Application Manager row.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct WorkerStatus {
    pub id: u64,
    pub parent: Option<u64>,
    pub alias: String,
    pub state: WorkerState,
    pub queue_depth: usize,
    pub handled: u64,
    pub errors: u64,
    pub last_case: String,
    pub started_ms: u64,
    #[serde(default)]
    pub stopped_ms: Option<u64>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DebugEvent {
    Hello { app: String, host: String, pid: u32, version: String, epoch_ms: u64 },
    WorkerStarted {
        id: u64,
        parent: Option<u64>,
        alias: String,
        epoch_ms: u64,
        #[serde(default)]
        count_sec: f64,
    },
    WorkerState {
        id: u64,
        state: WorkerState,
        epoch_ms: u64,
        #[serde(default)]
        count_sec: f64,
    },
    Log(LogRecord),
    Status { workers: Vec<WorkerStatus>, dropped_events: u64, epoch_ms: u64 },
}

/// Where debug events go: nowhere, a Debug Server, and/or memory (for tests).
pub struct Debugger {
    tx: Option<SyncSender<DebugEvent>>,
    memory: Option<Mutex<Vec<DebugEvent>>>,
    pub(crate) dropped: Arc<AtomicU64>,
    pending: Arc<AtomicUsize>,
}

impl Debugger {
    pub(crate) fn new(server: Option<String>, memory: bool, app: &str, registry: Arc<Registry>) -> Self {
        let dropped = Arc::new(AtomicU64::new(0));
        let pending = Arc::new(AtomicUsize::new(0));
        let tx = server.map(|addr| {
            let (tx, rx) = sync_channel(PENDING_CAP);
            let (app, d, p) = (app.to_string(), dropped.clone(), pending.clone());
            thread::Builder::new()
                .name("workers-debug-client".into())
                .spawn(move || client_loop(addr, app, rx, registry, d, p))
                .expect("spawn debug client");
            tx
        });
        Debugger { tx, memory: memory.then(|| Mutex::new(Vec::new())), dropped, pending }
    }

    pub fn enabled(&self) -> bool {
        self.tx.is_some() || self.memory.is_some()
    }

    pub fn emit(&self, ev: DebugEvent) {
        if let Some(m) = &self.memory {
            m.lock().unwrap().push(ev.clone());
        }
        if let Some(tx) = &self.tx {
            self.pending.fetch_add(1, Ordering::Relaxed);
            match tx.try_send(ev) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                    self.pending.fetch_sub(1, Ordering::Relaxed);
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
        }
    }

    pub fn events(&self) -> Vec<DebugEvent> {
        self.memory.as_ref().map(|m| m.lock().unwrap().clone()).unwrap_or_default()
    }

    /// Wait until the Debug Client has sent everything (or `timeout` passes). True if drained.
    pub fn flush(&self, timeout: Duration) -> bool {
        let end = Instant::now() + timeout;
        while self.pending.load(Ordering::Relaxed) > 0 {
            if Instant::now() >= end {
                return false;
            }
            thread::sleep(Duration::from_millis(10));
        }
        true
    }
}

fn hostname() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .or_else(|_| std::fs::read_to_string("/etc/hostname").map(|s| s.trim().to_string()))
        .unwrap_or_else(|_| "unknown".into())
}

fn client_loop(
    addr: String,
    app: String,
    rx: Receiver<DebugEvent>,
    registry: Arc<Registry>,
    dropped: Arc<AtomicU64>,
    pending: Arc<AtomicUsize>,
) {
    let mut queue: VecDeque<DebugEvent> = VecDeque::new();
    let mut conn: Option<BufWriter<TcpStream>> = None;
    let mut next_try = Instant::now();
    let mut next_status = Instant::now();
    let host = hostname();

    let write = |w: &mut BufWriter<TcpStream>, ev: &DebugEvent| -> std::io::Result<()> {
        serde_json::to_writer(&mut *w, ev)?;
        w.write_all(b"\n")
    };

    loop {
        // Collect what the Workers produced.
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(ev) => {
                queue.push_back(ev);
                while let Ok(ev) = rx.try_recv() {
                    queue.push_back(ev);
                }
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => {
                if queue.is_empty() {
                    return;
                }
                thread::sleep(Duration::from_millis(50));
            }
        }
        while queue.len() > PENDING_CAP {
            queue.pop_front();
            pending.fetch_sub(1, Ordering::Relaxed);
            dropped.fetch_add(1, Ordering::Relaxed);
        }

        // (Re)connect.
        if conn.is_none() && Instant::now() >= next_try {
            next_try = Instant::now() + Duration::from_secs(1);
            let sock = addr.to_socket_addrs().ok().and_then(|mut a| a.next());
            if let Some(sock) = sock {
                if let Ok(s) = TcpStream::connect_timeout(&sock, Duration::from_millis(500)) {
                    let _ = s.set_nodelay(true);
                    let mut w = BufWriter::new(s);
                    let hello = DebugEvent::Hello {
                        app: app.clone(),
                        host: host.clone(),
                        pid: std::process::id(),
                        version: env!("CARGO_PKG_VERSION").into(),
                        epoch_ms: epoch_ms(),
                    };
                    let snap = registry.snapshot_event(dropped.load(Ordering::Relaxed));
                    if write(&mut w, &hello).and_then(|_| write(&mut w, &snap)).and_then(|_| w.flush()).is_ok() {
                        conn = Some(w);
                    }
                }
            }
        }

        // Periodic Application Manager snapshot (1 Hz).
        if Instant::now() >= next_status {
            next_status = Instant::now() + Duration::from_secs(1);
            if let Some(w) = conn.as_mut() {
                let snap = registry.snapshot_event(dropped.load(Ordering::Relaxed));
                if write(w, &snap).is_err() {
                    conn = None;
                }
            }
        }

        // Send the backlog.
        if let Some(w) = conn.as_mut() {
            let mut ok = true;
            while let Some(ev) = queue.front() {
                if write(w, ev).is_err() {
                    ok = false;
                    break;
                }
                queue.pop_front();
                pending.fetch_sub(1, Ordering::Relaxed);
            }
            if !ok || w.flush().is_err() {
                conn = None;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn utc_format() {
        assert_eq!(super::fmt_utc(0), "1970-01-01 00:00:00.000");
        assert_eq!(super::fmt_utc(1_797_638_400_123), "2026-12-19 00:00:00.123");
    }
}
