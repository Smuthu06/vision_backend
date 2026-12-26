//! The Debug Client: a background thread that streams events to the Debug Server.
//! It never blocks an actor: events go into a bounded buffer and overflow is counted.

use std::collections::VecDeque;
use std::io::{BufWriter, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, RecvTimeoutError, SyncSender};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use crate::registry::Registry;
use crate::wire::DebugEvent;

/// Unsent events kept while the Debug Server is away.
const PENDING_CAP: usize = 50_000;

#[derive(Default)]
pub(crate) struct Counters {
    pub dropped: AtomicU64,
    pub pending: AtomicUsize,
}

pub(crate) struct Client {
    tx: SyncSender<DebugEvent>,
    pub counters: Arc<Counters>,
}

impl Client {
    pub fn start(addr: String, app: String, registry: Arc<Registry>) -> Self {
        let (tx, rx) = sync_channel(PENDING_CAP);
        let counters = Arc::new(Counters::default());
        let c = counters.clone();
        thread::Builder::new()
            .name("ractor-debug-client".into())
            .spawn(move || run(&addr, &app, &rx, &registry, &c))
            .expect("spawn debug client");
        Client { tx, counters }
    }

    pub fn emit(&self, ev: DebugEvent) {
        self.counters.pending.fetch_add(1, Ordering::Relaxed);
        if self.tx.try_send(ev).is_err() {
            self.counters.pending.fetch_sub(1, Ordering::Relaxed);
            self.counters.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}

type Conn = BufWriter<TcpStream>;

fn write(w: &mut Conn, ev: &DebugEvent) -> std::io::Result<()> {
    serde_json::to_writer(&mut *w, ev)?;
    w.write_all(b"\n")
}

fn connect(addr: &str, app: &str, status: &DebugEvent) -> std::io::Result<Conn> {
    let sock = addr.to_socket_addrs()?.next().ok_or(std::io::ErrorKind::AddrNotAvailable)?;
    let s = TcpStream::connect_timeout(&sock, Duration::from_millis(500))?;
    s.set_nodelay(true)?;
    s.set_write_timeout(Some(Duration::from_secs(2)))?;
    let mut w = BufWriter::new(s);
    let hello = DebugEvent::Hello {
        app: app.into(),
        host: hostname(),
        pid: std::process::id(),
        version: env!("CARGO_PKG_VERSION").into(),
        client: "ractor-debug".into(),
    };
    write(&mut w, &hello)?;
    write(&mut w, status)?;
    w.flush()?;
    Ok(w)
}

fn run(addr: &str, app: &str, rx: &Receiver<DebugEvent>, registry: &Registry, c: &Counters) {
    let mut queue: VecDeque<DebugEvent> = VecDeque::new();
    let mut conn: Option<Conn> = None;
    let mut next_try = Instant::now();
    let mut next_status = Instant::now();
    let status = || DebugEvent::Status { actors: registry.snapshot(), dropped_events: c.dropped.load(Ordering::Relaxed) };
    loop {
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(ev) => {
                queue.push_back(ev);
                queue.extend(rx.try_iter().take(5_000));
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
        }
        while queue.len() > PENDING_CAP {
            queue.pop_front();
            c.pending.fetch_sub(1, Ordering::Relaxed);
            c.dropped.fetch_add(1, Ordering::Relaxed);
        }
        if conn.is_none() && Instant::now() >= next_try {
            next_try = Instant::now() + Duration::from_secs(1);
            conn = connect(addr, app, &status()).ok();
        }
        let Some(w) = conn.as_mut() else { continue };
        let mut res = Ok(());
        for ev in &queue {
            res = write(w, ev);
            if res.is_err() {
                break;
            }
        }
        if res.is_ok() && Instant::now() >= next_status {
            next_status = Instant::now() + Duration::from_secs(1);
            res = write(w, &status());
        }
        if res.and_then(|()| w.flush()).is_ok() {
            c.pending.fetch_sub(queue.len(), Ordering::Relaxed);
        } else {
            // What of this batch arrived is unknown; resending could duplicate rows.
            conn = None;
            c.pending.fetch_sub(queue.len(), Ordering::Relaxed);
            c.dropped.fetch_add(queue.len() as u64, Ordering::Relaxed);
        }
        queue.clear();
    }
}

fn hostname() -> String {
    std::env::var("COMPUTERNAME")
        .or_else(|_| std::env::var("HOSTNAME"))
        .or_else(|_| std::fs::read_to_string("/etc/hostname").map(|s| s.trim().to_string()))
        .unwrap_or_else(|_| "unknown".into())
}
