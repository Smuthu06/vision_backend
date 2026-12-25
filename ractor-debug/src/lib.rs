//! # ractor-debug
//!
//! Workers-for-LabVIEW style debugging for [ractor](https://docs.rs/ractor) actors.
//!
//! Actors stay ordinary ractor actors. Call [`init`] once, spawn with
//! [`SpawnTraced::spawn_traced`] / [`SpawnTraced::spawn_linked_traced`], and derive `Debug` on the
//! message type. A separate program, `ractor-debug-server`, then shows the live actor tree, the
//! message log, a UML sequence diagram and the state transitions.
//!
//! ```no_run
//! use ractor::{Actor, ActorProcessingErr, ActorRef};
//! use ractor_debug::SpawnTraced;
//!
//! #[derive(Debug)]
//! enum Msg { Tick }
//! struct Counter;
//! impl Actor for Counter {
//!     type Msg = Msg;
//!     type State = u32;
//!     type Arguments = ();
//!     async fn pre_start(&self, _me: ActorRef<Msg>, _: ()) -> Result<u32, ActorProcessingErr> { Ok(0) }
//!     async fn handle(&self, _me: ActorRef<Msg>, _msg: Msg, n: &mut u32) -> Result<(), ActorProcessingErr> {
//!         *n += 1;
//!         ractor_debug::debug(format!("count is {n}"));
//!         Ok(())
//!     }
//! }
//!
//! # async fn f() -> Result<(), Box<dyn std::error::Error>> {
//! ractor_debug::init("Demo", "127.0.0.1:5401");
//! let (counter, _join) = Counter::spawn_traced(Some("Counter".into()), Counter, ()).await?;
//! counter.cast(Msg::Tick)?;
//! # Ok(()) }
//! ```
//!
//! ## How the sender is known
//!
//! ractor attaches the current `tracing` span to every message it sends. Each traced callback runs
//! in a span of its own, so the receiver can look up who sent a message, and from which case, with
//! plain `cast` and `call`. This needs a `tracing_subscriber` based subscriber; [`init`] installs a
//! silent one if the app has none.

mod client;
mod describe;
mod registry;
mod trace;
pub mod wire;

use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use tracing_subscriber::registry::LookupSpan;

pub use trace::{SpawnTraced, Traced, TracedRef};
use wire::{epoch_ms, rel_secs, ActorInfo, ActorState, DebugEvent, LogKind, LogRecord, Via};

pub(crate) struct Debugger {
    pub registry: Arc<registry::Registry>,
    client: Option<client::Client>,
    memory: Option<Mutex<Vec<DebugEvent>>>,
}

static DEBUGGER: OnceLock<Debugger> = OnceLock::new();

pub(crate) fn debugger() -> Option<&'static Debugger> {
    DEBUGGER.get()
}

/// Start debugging and stream to a Debug Server (`host:port`). Call once, before spawning actors
/// and **after** setting up your own `tracing` subscriber.
///
/// The `RACTOR_DEBUG` environment variable overrides the address; `RACTOR_DEBUG=off` leaves
/// debugging off, and traced actors then behave exactly like untraced ones.
///
/// Returns false if debugging is off or was already started.
pub fn init(app: impl Into<String>, server: impl Into<String>) -> bool {
    let addr = match std::env::var("RACTOR_DEBUG") {
        Ok(v) if v.eq_ignore_ascii_case("off") => return false,
        Ok(v) if !v.is_empty() => v,
        _ => server.into(),
    };
    let app = app.into();
    start(move |registry| Debugger { client: Some(client::Client::start(addr, app, registry.clone())), registry, memory: None })
}

/// Start debugging into memory, for tests; read it with [`events`].
pub fn init_memory() -> bool {
    start(|registry| Debugger { registry, client: None, memory: Some(Mutex::default()) })
}

fn start(make: impl FnOnce(Arc<registry::Registry>) -> Debugger) -> bool {
    let mut first = false;
    DEBUGGER.get_or_init(|| {
        first = true;
        // Fails when the app already has a subscriber, which is then used instead.
        let _ = tracing::subscriber::set_global_default(tracing_subscriber::registry());
        rel_secs();
        make(Arc::default())
    });
    if first && origin_span(Origin::external()).in_scope(current_origin).is_none() {
        eprintln!(
            "ractor-debug: the app's tracing subscriber is not based on tracing_subscriber::Registry \
             (or filters out the target `ractor_debug`), so senders will show as \"External\""
        );
    }
    first
}

/// Events recorded since [`init_memory`].
pub fn events() -> Vec<DebugEvent> {
    debugger().and_then(|d| d.memory.as_ref()).map(|m| m.lock().unwrap().clone()).unwrap_or_default()
}

/// The traced actors and their current state.
pub fn actors() -> Vec<ActorInfo> {
    debugger().map(|d| d.registry.snapshot()).unwrap_or_default()
}

/// Wait until everything so far has been sent to the Debug Server. Call before the program ends.
/// False if that did not happen within `timeout`.
pub async fn flush(timeout: Duration) -> bool {
    let Some((d, c)) = debugger().and_then(|d| Some((d, d.client.as_ref()?))) else { return true };
    // The periodic snapshot can be a second old; send the final totals.
    c.emit(DebugEvent::Status { actors: d.registry.snapshot(), dropped_events: c.counters.dropped.load(Ordering::Relaxed) });
    let end = Instant::now() + timeout;
    while c.counters.pending.load(Ordering::Relaxed) > 0 {
        if Instant::now() >= end {
            return false;
        }
        ractor::concurrency::sleep(Duration::from_millis(10)).await;
    }
    true
}

/// Add a note to the Message Log and the sequence diagram, under the actor and case that is
/// running now.
pub fn debug(text: impl Into<String>) {
    note(LogKind::User, text.into());
}

/// Log an error under the current actor and case **without** failing the actor. (Returning `Err`
/// from `handle` is logged too, but makes ractor end the actor.)
pub fn error(text: impl Into<String>) {
    note(LogKind::Error, text.into());
}

fn note(kind: LogKind, text: String) {
    let Some(d) = debugger() else { return };
    let o = current_origin().unwrap_or_else(Origin::external);
    d.note(kind, o.id, &o.alias, &o.case, text);
}

/// Name the sender of messages sent by `f` from outside any actor, such as a NATS callback.
/// They would otherwise show as "External".
pub fn as_sender<R>(name: &str, f: impl FnOnce() -> R) -> R {
    if debugger().is_none() {
        return f();
    }
    origin_span(Origin { alias: name.into(), sent: Some((rel_secs(), epoch_ms())), ..Origin::external() }).in_scope(f)
}

impl Debugger {
    pub fn emit(&self, ev: DebugEvent) {
        if let Some(m) = &self.memory {
            m.lock().unwrap().push(ev.clone());
        }
        if let Some(c) = &self.client {
            c.emit(ev);
        }
    }

    pub fn note(&self, kind: LogKind, id: Option<u64>, alias: &str, case: &str, message: String) {
        if let (LogKind::Error, Some(id)) = (kind, id) {
            self.registry.error(id);
        }
        self.emit(DebugEvent::Log(LogRecord {
            kind,
            via: Via::Lifecycle,
            epoch_ms: epoch_ms(),
            count_sec: rel_secs(),
            enq_actor: alias.into(),
            enq_case: case.into(),
            deq_actor: alias.into(),
            deq_case: case.into(),
            message,
            data: String::new(),
            duration_ms: None,
            wait_ms: None,
        }));
    }

    pub fn set_state(&self, id: u64, state: ActorState) {
        if self.registry.set_state(id, state) {
            self.emit(DebugEvent::ActorState { id, state, epoch_ms: epoch_ms(), count_sec: rel_secs() });
        }
    }
}

// ---- who is running / sending, carried in tracing span extensions

#[derive(Clone, Debug)]
pub(crate) struct Origin {
    pub id: Option<u64>,
    pub alias: Arc<str>,
    pub case: Arc<str>,
    /// Send time (seconds, Unix ms), when the send recorded it.
    pub sent: Option<(f64, u64)>,
}

impl Origin {
    pub fn external() -> Self {
        Origin { id: None, alias: "External".into(), case: "".into(), sent: None }
    }
}

/// A root span (not nested in the sender's, or message chains would keep every span alive).
/// ERROR level only so that ordinary level filters let it through; a span prints nothing.
pub(crate) fn origin_span(o: Origin) -> tracing::Span {
    let span = tracing::error_span!(target: "ractor_debug", parent: None, "actor", name = &*o.alias, case = &*o.case);
    span.with_subscriber(|(id, d)| {
        if let Some(s) = d.downcast_ref::<tracing_subscriber::Registry>().and_then(|r| r.span(id)) {
            s.extensions_mut().insert(o);
        }
    });
    span
}

/// The origin of the current span or its nearest ancestor that has one.
pub(crate) fn current_origin() -> Option<Origin> {
    tracing::Span::current()
        .with_subscriber(|(id, d)| {
            let r = d.downcast_ref::<tracing_subscriber::Registry>()?;
            r.span(id)?.scope().find_map(|s| s.extensions().get::<Origin>().cloned())
        })
        .flatten()
}
