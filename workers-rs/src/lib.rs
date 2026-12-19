//! # vs-workers
//!
//! A Rust take on the *Workers for LabVIEW* framework: each Worker is a message handling loop
//! (MHL) running on its own thread, with named cases, private data, a priority message queue,
//! a caller / sub-worker call-chain hierarchy and an Error Handler after every case.
//!
//! Debugging works the Workers way: a Debug Client inside the app streams every message,
//! error and custom debug message to a separate **Workers Debug Server**
//! (`workers-debug-server`), which shows an **Application Manager** (the live Worker tree and
//! status) and a **Message Log** (Time/Date, Enque Worker, Enque Case, Deque Worker, Deque Case,
//! Priority, Message, Count (sec)).
//!
//! ```no_run
//! use vs_workers::*;
//!
//! struct Counter { n: u32 }
//! impl Worker for Counter {
//!     fn alias(&self) -> String { "Counter".into() }
//!     fn initialize(&mut self, ctx: &mut Ctx) -> WResult {
//!         ctx.start_pump("Tick", std::time::Duration::from_millis(500));
//!         Ok(())
//!     }
//!     fn handle(&mut self, ctx: &mut Ctx, msg: Message) -> WResult {
//!         match msg.case.as_str() {
//!             "Tick" => { self.n += 1; if self.n == 10 { ctx.start_exiting() } Ok(()) }
//!             _ => Err(msg.unhandled()),
//!         }
//!     }
//! }
//!
//! let app = App::new("Demo").with_debug_server("127.0.0.1:5401");
//! app.launch(Counter { n: 0 }).wait();
//! app.flush(std::time::Duration::from_secs(1));
//! ```

pub mod debug;
pub mod queue;

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

pub use debug::{DebugEvent, LogKind, LogRecord, WorkerState, WorkerStatus};
use debug::{epoch_ms, rel_secs, Debugger};
pub use queue::{Envelope, MsgQueue, Payload};

/// The case every Worker understands: start exiting (sub-workers first).
pub const EXIT: &str = "Exit";
/// Case a caller receives when a sub-worker passes an error up (`OnError::PassToCaller`).
/// The data is the [`WorkerError`].
pub const ERROR_FROM_SUB_WORKER: &str = "Error from Sub-worker";

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum Priority {
    Low = 0,
    #[default]
    Normal = 1,
    High = 2,
    Urgent = 3,
}

/// An error returned from a case; the Error Handler logs it to the Debug Server.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerError {
    pub code: i32,
    pub message: String,
}

impl WorkerError {
    pub fn new(message: impl Into<String>) -> Self {
        WorkerError { code: 5000, message: message.into() }
    }
    pub fn with_code(code: i32, message: impl Into<String>) -> Self {
        WorkerError { code, message: message.into() }
    }
}

impl fmt::Display for WorkerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Error {}: {}", self.code, self.message)
    }
}
impl std::error::Error for WorkerError {}
impl From<&str> for WorkerError {
    fn from(s: &str) -> Self {
        WorkerError::new(s)
    }
}
impl From<String> for WorkerError {
    fn from(s: String) -> Self {
        WorkerError::new(s)
    }
}
impl From<std::io::Error> for WorkerError {
    fn from(e: std::io::Error) -> Self {
        WorkerError::with_code(e.raw_os_error().unwrap_or(5001), e.to_string())
    }
}

pub type WResult = Result<(), WorkerError>;

/// What the Error Handler does after logging an error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OnError {
    /// Log it and keep handling messages.
    Continue,
    /// Log it and start exiting this Worker (and its sub-workers).
    Exit,
    /// Log it and send it to the caller as [`ERROR_FROM_SUB_WORKER`] (Worker Start Exiting style
    /// error propagation). A Head Worker with no caller exits instead.
    PassToCaller,
}

/// A dequeued message, as a case receives it.
pub struct Message {
    pub case: String,
    pub priority: Priority,
    pub from_worker: String,
    pub from_case: String,
    /// `{:?}` of the data, when a debugger is attached (empty otherwise).
    pub data_preview: String,
    data: Option<Payload>,
}

impl Message {
    /// Borrow the data as `T`.
    pub fn get<T: Any>(&self) -> Option<&T> {
        self.data.as_ref().and_then(|d| d.downcast_ref())
    }
    /// Take the data as `T`.
    pub fn take<T: Any>(&mut self) -> Option<T> {
        match self.data.take()?.downcast::<T>() {
            Ok(b) => Some(*b),
            Err(d) => {
                self.data = Some(d);
                None
            }
        }
    }
    /// Take the data as `T`, or a typed error naming the case.
    pub fn data<T: Any>(&mut self) -> Result<T, WorkerError> {
        let case = self.case.clone();
        self.take::<T>().ok_or_else(|| {
            WorkerError::with_code(5002, format!("case \"{case}\": data is not a {}", std::any::type_name::<T>()))
        })
    }
    /// The error for the default case of a Worker's case structure.
    pub fn unhandled(&self) -> WorkerError {
        WorkerError::with_code(5003, format!("unhandled case \"{}\"", self.case))
    }
}

/// A Worker: alias, private data (the struct itself) and its MHL cases.
pub trait Worker: Send + 'static {
    /// Name shown in the Debug Server.
    fn alias(&self) -> String;
    /// The Initialize case: runs first, on the Worker's own thread. Launch sub-workers here.
    fn initialize(&mut self, _ctx: &mut Ctx) -> WResult {
        Ok(())
    }
    /// Every other case. Match on `msg.case`; return `Err(msg.unhandled())` by default.
    fn handle(&mut self, ctx: &mut Ctx, msg: Message) -> WResult;
    /// The Exit case: runs after all sub-workers have stopped.
    fn exit(&mut self, _ctx: &mut Ctx) {}
    /// Chosen after the Error Handler has logged an error.
    fn on_error(&mut self, _ctx: &mut Ctx, _err: &WorkerError) -> OnError {
        OnError::Continue
    }
}

// ---------------------------------------------------------------------------------------------
// Shared app state and the Application Manager registry.

pub(crate) struct Registry {
    entries: Mutex<BTreeMap<u64, (WorkerStatus, Arc<MsgQueue>)>>,
}

impl Registry {
    fn update(&self, id: u64, f: impl FnOnce(&mut WorkerStatus)) {
        if let Some((s, _)) = self.entries.lock().unwrap().get_mut(&id) {
            f(s);
        }
    }
    pub(crate) fn snapshot(&self) -> Vec<WorkerStatus> {
        self.entries
            .lock()
            .unwrap()
            .values()
            .map(|(s, q)| {
                let mut s = s.clone();
                s.queue_depth = q.len();
                s
            })
            .collect()
    }
    pub(crate) fn snapshot_event(&self, dropped: u64) -> DebugEvent {
        DebugEvent::Status { workers: self.snapshot(), dropped_events: dropped, epoch_ms: epoch_ms() }
    }
}

struct Shared {
    debug: Debugger,
    registry: Arc<Registry>,
    next_id: AtomicU64,
}

impl Shared {
    #[allow(clippy::too_many_arguments)]
    fn log(&self, kind: LogKind, env_like: (&str, &str, f64, u64, Priority), deq: (&str, &str), message: String, data: &str, dur: Option<f64>, depth: Option<usize>) {
        if !self.debug.enabled() {
            return;
        }
        let (enq_worker, enq_case, count_sec, epoch, priority) = env_like;
        self.debug.emit(DebugEvent::Log(LogRecord {
            kind,
            epoch_ms: epoch,
            count_sec,
            enq_worker: enq_worker.into(),
            enq_case: enq_case.into(),
            deq_worker: deq.0.into(),
            deq_case: deq.1.into(),
            priority,
            message,
            data: data.into(),
            duration_ms: dur,
            queue_depth: depth,
        }));
    }
    fn set_state(&self, id: u64, state: WorkerState) {
        self.registry.update(id, |s| {
            s.state = state;
            if state == WorkerState::Stopped {
                s.stopped_ms = Some(epoch_ms());
            }
        });
        self.debug.emit(DebugEvent::WorkerState { id, state, epoch_ms: epoch_ms(), count_sec: rel_secs() });
    }
}

/// A Workers application: owns the Debug Client and launches the Head Worker.
pub struct App {
    alias: String,
    server: Option<String>,
    memory: bool,
    shared: OnceLock<Arc<Shared>>,
}

impl App {
    /// `alias` names the application in the Debug Server (together with the host, like
    /// Workers' Head Worker alias + IP address).
    pub fn new(alias: impl Into<String>) -> Self {
        App { alias: alias.into(), server: None, memory: false, shared: OnceLock::new() }
    }
    /// Stream debug events to a Workers Debug Server (`host:port`, default port 5401).
    /// The `WORKERS_DEBUG` environment variable overrides the address; `WORKERS_DEBUG=off`
    /// disables it.
    pub fn with_debug_server(mut self, addr: impl Into<String>) -> Self {
        self.server = match std::env::var("WORKERS_DEBUG") {
            Ok(v) if v.eq_ignore_ascii_case("off") => None,
            Ok(v) if !v.is_empty() => Some(v),
            _ => Some(addr.into()),
        };
        self
    }
    /// Also keep every debug event in memory (see [`App::events`]); meant for tests.
    pub fn with_memory_log(mut self) -> Self {
        self.memory = true;
        self
    }

    fn shared(&self) -> &Arc<Shared> {
        self.shared.get_or_init(|| {
            let registry = Arc::new(Registry { entries: Mutex::new(BTreeMap::new()) });
            let debug = Debugger::new(self.server.clone(), self.memory, &self.alias, registry.clone());
            Arc::new(Shared { debug, registry, next_id: AtomicU64::new(1) })
        })
    }

    pub fn alias(&self) -> &str {
        &self.alias
    }

    /// Launch the Head Worker (no caller).
    pub fn launch<W: Worker>(&self, worker: W) -> Running {
        let (handle, join) = spawn_worker(self.shared().clone(), worker, None, ("Launcher", "Launch"));
        Running { handle, join: Some(join) }
    }

    /// Debug events kept by [`App::with_memory_log`].
    pub fn events(&self) -> Vec<DebugEvent> {
        self.shared().debug.events()
    }

    /// The Application Manager view of all Workers launched so far.
    pub fn workers(&self) -> Vec<WorkerStatus> {
        self.shared().registry.snapshot()
    }

    /// Debug events dropped because the Debug Client's buffer was full.
    pub fn dropped_debug_events(&self) -> u64 {
        self.shared().debug.dropped.load(Ordering::Relaxed)
    }

    /// Give the Debug Client time to send what is left. True if everything was sent.
    pub fn flush(&self, timeout: Duration) -> bool {
        let s = self.shared();
        s.debug.emit(s.registry.snapshot_event(self.dropped_debug_events()));
        s.debug.flush(timeout)
    }
}

/// A launched Head Worker.
pub struct Running {
    pub handle: WorkerHandle,
    join: Option<JoinHandle<()>>,
}

impl Running {
    /// Wait until the Head Worker (and so every Worker under it) has stopped.
    pub fn wait(mut self) {
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
    }
    /// Send Exit and wait.
    pub fn stop(self) {
        let _ = self.handle.send_prio(EXIT, (), Priority::Urgent);
        self.wait();
    }
}

/// A Worker's message queue reference: cheap to clone, usable from any thread.
#[derive(Clone)]
pub struct WorkerHandle {
    id: u64,
    alias: Arc<str>,
    queue: Arc<MsgQueue>,
    /// Record a `{:?}` preview of message data (only when a debugger is attached).
    detail: bool,
}

/// Longest data preview kept per message.
pub const DATA_PREVIEW_MAX: usize = 200;

fn preview<T: fmt::Debug>(detail: bool, d: &T) -> String {
    if !detail {
        return String::new();
    }
    let s = format!("{d:?}");
    if s == "()" {
        return String::new();
    }
    if s.chars().count() > DATA_PREVIEW_MAX {
        let mut t: String = s.chars().take(DATA_PREVIEW_MAX).collect();
        t.push('…');
        t
    } else {
        s
    }
}

/// The target Worker has stopped; the message comes back.
#[derive(Debug)]
pub struct SendError {
    pub case: String,
    pub to: String,
}
impl fmt::Display for SendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "\"{}\" not sent: Worker \"{}\" has stopped", self.case, self.to)
    }
}
impl std::error::Error for SendError {}
impl From<SendError> for WorkerError {
    fn from(e: SendError) -> Self {
        WorkerError::with_code(5004, e.to_string())
    }
}

impl WorkerHandle {
    pub fn id(&self) -> u64 {
        self.id
    }
    pub fn alias(&self) -> &str {
        &self.alias
    }
    pub fn is_running(&self) -> bool {
        !self.queue.is_closed()
    }
    pub fn queue_depth(&self) -> usize {
        self.queue.len()
    }
    /// Send from outside any Worker (logged with Enque Worker "External").
    pub fn send<T: Any + Send + fmt::Debug>(&self, case: &str, data: T) -> Result<(), SendError> {
        self.send_prio(case, data, Priority::Normal)
    }
    pub fn send_prio<T: Any + Send + fmt::Debug>(&self, case: &str, data: T, priority: Priority) -> Result<(), SendError> {
        let pv = preview(self.detail, &data);
        self.push(case, Box::new(data), pv, priority, "External", "")
    }
    fn push(&self, case: &str, data: Payload, data_preview: String, priority: Priority, from: &str, from_case: &str) -> Result<(), SendError> {
        let env = Envelope {
            case: case.into(),
            data,
            data_preview,
            priority,
            enq_worker: from.into(),
            enq_case: from_case.into(),
            count_sec: rel_secs(),
            epoch_ms: epoch_ms(),
        };
        self.queue.push(env).map_err(|e| SendError { case: e.case, to: self.alias.to_string() })
    }
}

// ---------------------------------------------------------------------------------------------
// The MHL context.

struct Child {
    handle: WorkerHandle,
    join: JoinHandle<()>,
}

/// What a case can do: send messages, launch sub-workers, write debug messages, exit.
pub struct Ctx {
    me: WorkerHandle,
    caller: Option<WorkerHandle>,
    case: String,
    children: Vec<Child>,
    exiting: bool,
    shared: Arc<Shared>,
}

impl Ctx {
    pub fn alias(&self) -> &str {
        self.me.alias()
    }
    pub fn me(&self) -> &WorkerHandle {
        &self.me
    }
    /// The Worker that launched this one (`None` for the Head Worker).
    pub fn caller(&self) -> Option<&WorkerHandle> {
        self.caller.as_ref()
    }
    pub fn sub_workers(&self) -> impl Iterator<Item = &WorkerHandle> {
        self.children.iter().map(|c| &c.handle)
    }
    /// The case being handled now.
    pub fn current_case(&self) -> &str {
        &self.case
    }
    pub fn is_exiting(&self) -> bool {
        self.exiting
    }

    pub fn send<T: Any + Send + fmt::Debug>(&self, to: &WorkerHandle, case: &str, data: T) -> Result<(), SendError> {
        self.send_prio(to, case, data, Priority::Normal)
    }
    pub fn send_prio<T: Any + Send + fmt::Debug>(&self, to: &WorkerHandle, case: &str, data: T, p: Priority) -> Result<(), SendError> {
        let pv = preview(to.detail, &data);
        to.push(case, Box::new(data), pv, p, self.me.alias(), &self.case)
    }
    /// Enqueue a case on this Worker's own queue.
    pub fn enqueue<T: Any + Send + fmt::Debug>(&self, case: &str, data: T) {
        let _ = self.send(&self.me, case, data);
    }
    pub fn enqueue_prio<T: Any + Send + fmt::Debug>(&self, case: &str, data: T, p: Priority) {
        let _ = self.send_prio(&self.me, case, data, p);
    }
    /// Send to the caller. Errors with "no caller" on the Head Worker.
    pub fn send_to_caller<T: Any + Send + fmt::Debug>(&self, case: &str, data: T) -> Result<(), WorkerError> {
        match &self.caller {
            Some(c) => Ok(self.send(c, case, data)?),
            None => Err(WorkerError::with_code(5005, format!("\"{}\" has no caller", self.alias()))),
        }
    }
    /// Send `case` to this Worker every `period` until it stops (a message pump).
    pub fn start_pump(&self, case: &str, period: Duration) {
        let (h, case, from) = (self.me.clone(), case.to_string(), format!("{} (pump)", self.alias()));
        thread::Builder::new()
            .name(format!("{} pump", self.alias()))
            .spawn(move || {
                let mut next = Instant::now() + period;
                loop {
                    let now = Instant::now();
                    if next > now {
                        thread::sleep(next - now);
                    }
                    next += period;
                    if h.push(&case, Box::new(()), String::new(), Priority::Normal, &from, "Pump").is_err() {
                        return;
                    }
                }
            })
            .expect("spawn pump");
    }
    /// Send `case` to this Worker once, after `delay`.
    pub fn enqueue_after<T: Any + Send + fmt::Debug>(&self, delay: Duration, case: &str, data: T) {
        let (h, case, from, fc) = (self.me.clone(), case.to_string(), self.alias().to_string(), self.case.clone());
        thread::spawn(move || {
            thread::sleep(delay);
            let pv = preview(h.detail, &data);
            let _ = h.push(&case, Box::new(data), pv, Priority::Normal, &from, &fc);
        });
    }
    /// Launch a sub-worker. It stops before this Worker's Exit case runs.
    pub fn launch<W: Worker>(&mut self, worker: W) -> WorkerHandle {
        let (handle, join) = spawn_worker(
            self.shared.clone(),
            worker,
            Some(self.me.clone()),
            (self.me.alias(), &self.case.clone()),
        );
        self.children.push(Child { handle: handle.clone(), join });
        handle
    }
    /// A custom debug message in the Message Log (Send Debugger Message.vi).
    pub fn debug(&self, text: impl Into<String>) {
        let me = self.me.alias();
        self.shared.log(
            LogKind::User,
            (me, &self.case, rel_secs(), epoch_ms(), Priority::Normal),
            (me, &self.case),
            text.into(),
            "",
            None,
            None,
        );
    }
    /// Stop after the current case: sub-workers exit first, then this Worker's Exit case runs.
    pub fn start_exiting(&mut self) {
        self.exiting = true;
    }
}

fn spawn_worker<W: Worker>(
    shared: Arc<Shared>,
    mut worker: W,
    caller: Option<WorkerHandle>,
    launched_by: (&str, &str),
) -> (WorkerHandle, JoinHandle<()>) {
    let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
    let alias: Arc<str> = worker.alias().into();
    let queue = Arc::new(MsgQueue::new());
    let handle = WorkerHandle { id, alias: alias.clone(), queue: queue.clone(), detail: shared.debug.enabled() };
    let parent = caller.as_ref().map(|c| c.id);
    let now = epoch_ms();
    shared.registry.entries.lock().unwrap().insert(
        id,
        (
            WorkerStatus {
                id,
                parent,
                alias: alias.to_string(),
                state: WorkerState::Initializing,
                queue_depth: 0,
                handled: 0,
                errors: 0,
                last_case: "Initialize".into(),
                started_ms: now,
                stopped_ms: None,
            },
            queue.clone(),
        ),
    );
    shared.debug.emit(DebugEvent::WorkerStarted { id, parent, alias: alias.to_string(), epoch_ms: now, count_sec: rel_secs() });

    let (lw, lc, t, e) = (launched_by.0.to_string(), launched_by.1.to_string(), rel_secs(), now);
    let h2 = handle.clone();
    let join = thread::Builder::new()
        .name(alias.to_string())
        .spawn(move || {
            let mut ctx = Ctx { me: h2, caller, case: "Initialize".into(), children: Vec::new(), exiting: false, shared };
            run_mhl(&mut worker, &mut ctx, (lw, lc, t, e));
        })
        .expect("spawn worker");
    (handle, join)
}

fn run_mhl<W: Worker>(w: &mut W, ctx: &mut Ctx, launched: (String, String, f64, u64)) {
    let shared = ctx.shared.clone();
    let id = ctx.me.id;
    let alias = ctx.me.alias.clone();

    // Initialize
    let start = Instant::now();
    let res = w.initialize(ctx);
    shared.log(
        LogKind::Message,
        (&launched.0, &launched.1, launched.2, launched.3, Priority::Urgent),
        (&alias, "Initialize"),
        String::new(),
        "",
        Some(start.elapsed().as_secs_f64() * 1e3),
        Some(ctx.me.queue.len()),
    );
    shared.registry.update(id, |s| s.handled += 1);
    if let Err(e) = res {
        error_handler(w, ctx, e);
    }
    if !ctx.exiting {
        shared.set_state(id, WorkerState::Running);
    }

    // Message handling loop
    while !ctx.exiting {
        let Some(env) = ctx.me.queue.pop() else { break };
        let depth = ctx.me.queue.len();
        ctx.case = env.case.clone();
        let start = Instant::now();
        let res = if env.case == EXIT {
            ctx.exiting = true;
            Ok(())
        } else {
            let msg = Message {
                case: env.case.clone(),
                priority: env.priority,
                from_worker: env.enq_worker.clone(),
                from_case: env.enq_case.clone(),
                data_preview: env.data_preview.clone(),
                data: Some(env.data),
            };
            w.handle(ctx, msg)
        };
        let dur = start.elapsed().as_secs_f64() * 1e3;
        shared.log(
            LogKind::Message,
            (&env.enq_worker, &env.enq_case, env.count_sec, env.epoch_ms, env.priority),
            (&alias, &env.case),
            String::new(),
            &env.data_preview,
            Some(dur),
            Some(depth),
        );
        shared.registry.update(id, |s| {
            s.handled += 1;
            s.last_case = env.case.clone();
        });
        if let Err(e) = res {
            error_handler(w, ctx, e);
        }
    }

    // Exit: sub-workers first, then our own Exit case.
    shared.set_state(id, WorkerState::Exiting);
    ctx.case = EXIT.into();
    for c in &ctx.children {
        let _ = c.handle.push(EXIT, Box::new(()), String::new(), Priority::Urgent, &alias, EXIT);
    }
    for c in ctx.children.drain(..) {
        let _ = c.join.join();
    }
    w.exit(ctx);
    let dropped = ctx.me.queue.close();
    if dropped > 0 {
        ctx.debug(format!("{dropped} queued message(s) dropped at exit"));
    }
    shared.registry.update(id, |s| s.last_case = EXIT.into());
    shared.set_state(id, WorkerState::Stopped);
}

/// The Error Handler that sits after every case: log, count, then do what `on_error` says.
fn error_handler<W: Worker>(w: &mut W, ctx: &mut Ctx, e: WorkerError) {
    let alias = ctx.me.alias.clone();
    ctx.shared.log(
        LogKind::Error,
        (&alias, &ctx.case, rel_secs(), epoch_ms(), Priority::High),
        (&alias, &ctx.case),
        e.to_string(),
        "",
        None,
        None,
    );
    ctx.shared.registry.update(ctx.me.id, |s| s.errors += 1);
    match w.on_error(ctx, &e) {
        OnError::Continue => {}
        OnError::Exit => ctx.exiting = true,
        OnError::PassToCaller => match ctx.caller.clone() {
            Some(c) => {
                let pv = preview(c.detail, &e.to_string());
                let _ = c.push(ERROR_FROM_SUB_WORKER, Box::new(e), pv, Priority::Urgent, &alias, &ctx.case);
            }
            None => ctx.exiting = true,
        },
    }
}
