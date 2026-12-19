//! Workers Debug Server.
//!
//! Workers applications connect to it over TCP (default port 5401) and stream debug events.
//! It keeps one Message Log and one Worker tree per application (Head Worker alias + client IP)
//! and serves them to a browser UI (default http://127.0.0.1:5402):
//!
//! * **Application Manager** – the Worker call-chain hierarchy with state, queue depth,
//!   messages handled, errors and last case.
//! * **Message Log** – Time/Date, Enque Worker, Enque Case, Deque Worker, Deque Case, Priority,
//!   Message, Dur (ms), Queue, Count (sec). Live Logging writes rows to a CSV file.
//!
//! ```text
//! workers-debug-server [--port 5401] [--http 5402] [--bind 0.0.0.0] [--log-dir DIR] [--print] [--max-rows 200000]
//! ```

use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;

use serde::Serialize;
use serde_json::json;
use vs_workers::debug::{epoch_ms, fmt_utc};
use vs_workers::{DebugEvent, LogKind, LogRecord, WorkerState, WorkerStatus};

const UI: &str = include_str!("../../ui/index.html");

struct Opts {
    bind: String,
    port: u16,
    http: u16,
    log_dir: PathBuf,
    print: bool,
    max_rows: usize,
}

fn parse_args() -> Opts {
    let mut o = Opts { bind: "0.0.0.0".into(), port: 5401, http: 5402, log_dir: ".".into(), print: false, max_rows: 200_000 };
    let mut it = std::env::args().skip(1);
    while let Some(a) = it.next() {
        let mut val = || it.next().unwrap_or_else(|| die(&format!("{a} needs a value")));
        match a.as_str() {
            "--bind" => o.bind = val(),
            "--port" => o.port = val().parse().unwrap_or_else(|_| die("bad --port")),
            "--http" => o.http = val().parse().unwrap_or_else(|_| die("bad --http")),
            "--log-dir" => o.log_dir = val().into(),
            "--max-rows" => o.max_rows = val().parse().unwrap_or_else(|_| die("bad --max-rows")),
            "--print" => o.print = true,
            "-h" | "--help" => {
                println!("workers-debug-server [--port 5401] [--http 5402] [--bind 0.0.0.0] [--log-dir DIR] [--print] [--max-rows 200000]");
                std::process::exit(0);
            }
            _ => die(&format!("unknown argument {a}")),
        }
    }
    o
}

fn die(msg: &str) -> ! {
    eprintln!("workers-debug-server: {msg}");
    std::process::exit(2)
}

#[derive(Serialize, Clone)]
struct Row {
    seq: u64,
    /// Process that sent it (Count (sec) restarts with every process).
    pid: u32,
    #[serde(flatten)]
    rec: LogRecord,
}

/// One Worker lifecycle state change, for the State Transitions view.
#[derive(Serialize, Clone)]
struct Transition {
    /// Last Message Log seq when the change arrived (places it in the message flow).
    after_seq: u64,
    pid: u32,
    id: u64,
    alias: String,
    from: Option<WorkerState>,
    to: WorkerState,
    epoch_ms: u64,
    count_sec: f64,
}

const MAX_TRANSITIONS: usize = 20_000;

struct AppState {
    key: String,
    alias: String,
    host: String,
    ip: String,
    pid: u32,
    version: String,
    connections: u32,
    first_seen_ms: u64,
    last_seen_ms: u64,
    dropped_events: u64,
    workers: BTreeMap<u64, WorkerStatus>,
    log: VecDeque<Row>,
    next_seq: u64,
    errors: u64,
    live: Option<(PathBuf, BufWriter<File>)>,
    transitions: VecDeque<Transition>,
}

impl AppState {
    fn new(key: String, alias: String, ip: String) -> Self {
        let now = epoch_ms();
        AppState {
            key,
            alias,
            host: String::new(),
            ip,
            pid: 0,
            version: String::new(),
            connections: 0,
            first_seen_ms: now,
            last_seen_ms: now,
            dropped_events: 0,
            workers: BTreeMap::new(),
            log: VecDeque::new(),
            next_seq: 1,
            errors: 0,
            live: None,
            transitions: VecDeque::new(),
        }
    }

    fn push_transition(&mut self, id: u64, alias: String, from: Option<WorkerState>, to: WorkerState, epoch_ms: u64, count_sec: f64) {
        self.transitions.push_back(Transition { after_seq: self.next_seq - 1, pid: self.pid, id, alias, from, to, epoch_ms, count_sec });
        while self.transitions.len() > MAX_TRANSITIONS {
            self.transitions.pop_front();
        }
    }

    fn push_row(&mut self, rec: LogRecord, max_rows: usize, print: bool) {
        if rec.kind == LogKind::Error {
            self.errors += 1;
        }
        let row = Row { seq: self.next_seq, pid: self.pid, rec };
        self.next_seq += 1;
        if print {
            let r = &row.rec;
            let tag = match r.kind {
                LogKind::Message => "   ",
                LogKind::Error => "ERR",
                LogKind::User => "USR",
            };
            println!(
                "[{}] {tag} {} | {} › {}  →  {} › {}  {:?} {} ({:.6})",
                self.alias,
                fmt_utc(r.epoch_ms),
                r.enq_worker,
                r.enq_case,
                r.deq_worker,
                r.deq_case,
                r.priority,
                r.message,
                r.count_sec
            );
        }
        if let Some((_, w)) = self.live.as_mut() {
            let _ = writeln!(w, "{}", csv_line(&row));
            let _ = w.flush();
        }
        self.log.push_back(row);
        while self.log.len() > max_rows {
            self.log.pop_front();
        }
    }
}

const CSV_HEADER: &str = "Seq,Type,Time/Date (UTC),Enque Worker,Enque Case,Deque Worker,Deque Case,Priority,Message,Data,Dur (ms),Queue,Count (sec)";

fn csv_field(s: &str) -> String {
    if s.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

fn csv_line(r: &Row) -> String {
    let x = &r.rec;
    [
        r.seq.to_string(),
        format!("{:?}", x.kind),
        fmt_utc(x.epoch_ms),
        csv_field(&x.enq_worker),
        csv_field(&x.enq_case),
        csv_field(&x.deq_worker),
        csv_field(&x.deq_case),
        format!("{:?}", x.priority),
        csv_field(&x.message),
        csv_field(&x.data),
        x.duration_ms.map(|d| format!("{d:.3}")).unwrap_or_default(),
        x.queue_depth.map(|d| d.to_string()).unwrap_or_default(),
        format!("{:.6}", x.count_sec),
    ]
    .join(",")
}

struct Server {
    apps: Mutex<BTreeMap<String, AppState>>,
    opts: Opts,
}

fn main() {
    let opts = parse_args();
    let tcp = TcpListener::bind((opts.bind.as_str(), opts.port)).unwrap_or_else(|e| die(&format!("debug port {}: {e}", opts.port)));
    let http = TcpListener::bind((opts.bind.as_str(), opts.http)).unwrap_or_else(|e| die(&format!("http port {}: {e}", opts.http)));
    println!("Workers Debug Server");
    println!("  Debug Clients connect to   {}:{}", opts.bind, opts.port);
    println!("  Open the UI at             http://127.0.0.1:{}/", opts.http);
    let srv = Arc::new(Server { apps: Mutex::new(BTreeMap::new()), opts });

    let s2 = srv.clone();
    thread::spawn(move || {
        for c in http.incoming().flatten() {
            let s = s2.clone();
            thread::spawn(move || {
                let _ = serve_http(&s, c);
            });
        }
    });

    for c in tcp.incoming().flatten() {
        let s = srv.clone();
        thread::spawn(move || client(&s, c));
    }
}

/// One Debug Client connection.
fn client(srv: &Server, stream: TcpStream) {
    let peer: SocketAddr = match stream.peer_addr() {
        Ok(p) => p,
        Err(_) => return,
    };
    let ip = peer.ip().to_string();
    let mut key: Option<String> = None;
    let reader = BufReader::new(stream);
    for line in reader.lines() {
        let Ok(line) = line else { break };
        if line.trim().is_empty() {
            continue;
        }
        let ev: DebugEvent = match serde_json::from_str(&line) {
            Ok(e) => e,
            Err(e) => {
                eprintln!("{peer}: bad event ({e}): {}", line.chars().take(120).collect::<String>());
                continue;
            }
        };
        let mut apps = srv.apps.lock().unwrap();
        if let DebugEvent::Hello { app, host, pid, version, .. } = &ev {
            let k = format!("{app}@{ip}");
            let st = apps.entry(k.clone()).or_insert_with(|| AppState::new(k.clone(), app.clone(), ip.clone()));
            if st.pid != *pid {
                st.workers.clear(); // a new process: new Worker IDs, same Message Log
            }
            st.host = host.clone();
            st.pid = *pid;
            st.version = version.clone();
            st.connections += 1;
            println!("+ {k} (pid {pid}, host {host}) connected");
            key = Some(k);
            continue;
        }
        let Some(k) = key.as_ref() else { continue };
        let Some(st) = apps.get_mut(k) else { continue };
        st.last_seen_ms = epoch_ms();
        match ev {
            DebugEvent::Hello { .. } => {}
            DebugEvent::WorkerStarted { id, parent, alias, epoch_ms, count_sec } => {
                st.push_transition(id, alias.clone(), None, WorkerState::Initializing, epoch_ms, count_sec);
                st.workers.insert(
                    id,
                    WorkerStatus {
                        id,
                        parent,
                        alias,
                        state: WorkerState::Initializing,
                        queue_depth: 0,
                        handled: 0,
                        errors: 0,
                        last_case: "Initialize".into(),
                        started_ms: epoch_ms,
                        stopped_ms: None,
                    },
                );
            }
            DebugEvent::WorkerState { id, state, epoch_ms, count_sec } => {
                if let Some((alias, from)) = st.workers.get(&id).map(|w| (w.alias.clone(), w.state)) {
                    st.push_transition(id, alias, Some(from), state, epoch_ms, count_sec);
                }
                if let Some(w) = st.workers.get_mut(&id) {
                    w.state = state;
                    if state == WorkerState::Stopped {
                        w.stopped_ms = Some(epoch_ms);
                        w.queue_depth = 0;
                    }
                }
            }
            DebugEvent::Status { workers, dropped_events, .. } => {
                st.dropped_events = dropped_events;
                for mut w in workers {
                    // State comes from the ordered WorkerState events; a snapshot can run ahead
                    // of them, so it only fills in Workers this server has not seen yet.
                    if let Some(old) = st.workers.get(&w.id) {
                        w.state = old.state;
                        w.stopped_ms = old.stopped_ms;
                        if w.state == WorkerState::Stopped {
                            w.queue_depth = 0;
                        }
                    }
                    st.workers.insert(w.id, w);
                }
            }
            DebugEvent::Log(rec) => {
                let (max, print) = (srv.opts.max_rows, srv.opts.print);
                st.push_row(rec, max, print);
            }
        }
    }
    if let Some(k) = key {
        let mut apps = srv.apps.lock().unwrap();
        if let Some(st) = apps.get_mut(&k) {
            st.connections = st.connections.saturating_sub(1);
        }
        println!("- {k} disconnected");
    }
}

// ---------------------------------------------------------------------------------------------
// Minimal HTTP for the UI.

fn pct_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'+' => out.push(b' '),
            b'%' if i + 2 < b.len() => {
                let h = std::str::from_utf8(&b[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok());
                match h {
                    Some(v) => {
                        out.push(v);
                        i += 2;
                    }
                    None => out.push(b'%'),
                }
            }
            c => out.push(c),
        }
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn query(q: &str) -> BTreeMap<String, String> {
    q.split('&').filter(|p| !p.is_empty()).map(|p| {
        let (k, v) = p.split_once('=').unwrap_or((p, ""));
        (pct_decode(k), pct_decode(v))
    }).collect()
}

fn respond(mut s: TcpStream, status: &str, ctype: &str, body: &[u8]) -> std::io::Result<()> {
    write!(
        s,
        "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    s.write_all(body)
}

fn serve_http(srv: &Server, mut s: TcpStream) -> std::io::Result<()> {
    let mut buf = [0u8; 8192];
    let n = s.read(&mut buf)?;
    let head = String::from_utf8_lossy(&buf[..n]);
    let first = head.lines().next().unwrap_or("");
    let mut parts = first.split_whitespace();
    let (method, target) = (parts.next().unwrap_or(""), parts.next().unwrap_or("/"));
    let (path, qs) = target.split_once('?').unwrap_or((target, ""));
    let q = query(qs);
    let app_key = q.get("app").cloned().unwrap_or_default();

    let json_ok = |s: TcpStream, v: serde_json::Value| respond(s, "200 OK", "application/json", v.to_string().as_bytes());

    match (method, path) {
        ("GET", "/") | ("GET", "/index.html") => respond(s, "200 OK", "text/html; charset=utf-8", UI.as_bytes()),
        ("GET", "/api/apps") => {
            let apps = srv.apps.lock().unwrap();
            let list: Vec<_> = apps
                .values()
                .map(|a| {
                    json!({
                        "key": a.key, "alias": a.alias, "host": a.host, "ip": a.ip, "pid": a.pid,
                        "version": a.version, "connected": a.connections > 0,
                        "first_seen_ms": a.first_seen_ms, "last_seen_ms": a.last_seen_ms,
                        "dropped_events": a.dropped_events, "rows": a.log.len(), "errors": a.errors,
                        "last_seq": a.next_seq - 1,
                        "live_logging": a.live.as_ref().map(|(p, _)| p.display().to_string()),
                        "workers": a.workers.values().collect::<Vec<_>>(),
                    })
                })
                .collect();
            json_ok(s, json!({ "now_ms": epoch_ms(), "apps": list }))
        }
        ("GET", "/api/log") => {
            let since: u64 = q.get("since").and_then(|v| v.parse().ok()).unwrap_or(0);
            let limit: usize = q.get("limit").and_then(|v| v.parse().ok()).unwrap_or(20_000);
            let apps = srv.apps.lock().unwrap();
            let Some(a) = apps.get(&app_key) else {
                return respond(s, "404 Not Found", "application/json", br#"{"error":"unknown app"}"#);
            };
            // rows are in seq order; skip old ones quickly
            let start = a.log.partition_point(|r| r.seq <= since);
            let rows: Vec<&Row> = a.log.iter().skip(start).take(limit).collect();
            let first = a.log.front().map(|r| r.seq).unwrap_or(a.next_seq);
            json_ok(s, json!({ "rows": rows, "first_seq": first, "last_seq": a.next_seq - 1 }))
        }
        ("GET", "/api/transitions") => {
            let apps = srv.apps.lock().unwrap();
            let Some(a) = apps.get(&app_key) else {
                return respond(s, "404 Not Found", "application/json", br#"{"error":"unknown app"}"#);
            };
            json_ok(s, json!({ "pid": a.pid, "transitions": a.transitions.iter().collect::<Vec<_>>() }))
        }
        ("GET", "/api/log.csv") => {
            let apps = srv.apps.lock().unwrap();
            let Some(a) = apps.get(&app_key) else {
                return respond(s, "404 Not Found", "text/plain", b"unknown app");
            };
            let mut out = String::from(CSV_HEADER);
            out.push('\n');
            for r in &a.log {
                out.push_str(&csv_line(r));
                out.push('\n');
            }
            respond(s, "200 OK", "text/csv; charset=utf-8", out.as_bytes())
        }
        ("POST", "/api/clear") => {
            let mut apps = srv.apps.lock().unwrap();
            if let Some(a) = apps.get_mut(&app_key) {
                a.log.clear();
                a.errors = 0;
            }
            json_ok(s, json!({ "ok": true }))
        }
        ("POST", "/api/forget") => {
            let mut apps = srv.apps.lock().unwrap();
            let gone = apps.get(&app_key).map(|a| a.connections == 0).unwrap_or(false);
            if gone {
                apps.remove(&app_key);
            }
            json_ok(s, json!({ "ok": gone }))
        }
        ("POST", "/api/logging") => {
            let on = q.get("on").map(|v| v == "1" || v == "true").unwrap_or(false);
            let mut apps = srv.apps.lock().unwrap();
            let Some(a) = apps.get_mut(&app_key) else {
                return respond(s, "404 Not Found", "application/json", br#"{"error":"unknown app"}"#);
            };
            if !on {
                a.live = None;
                return json_ok(s, json!({ "ok": true, "path": null }));
            }
            if a.live.is_none() {
                let safe: String = a.alias.chars().map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '_' }).collect();
                let stamp = fmt_utc(epoch_ms()).replace([' ', ':'], "-").replace('.', "-");
                let path = srv.opts.log_dir.join(format!("workers-log_{safe}_{stamp}.csv"));
                match File::create(&path) {
                    Ok(f) => {
                        let mut w = BufWriter::new(f);
                        let _ = writeln!(w, "{CSV_HEADER}");
                        let _ = w.flush();
                        let abs = std::fs::canonicalize(&path).unwrap_or(path);
                        a.live = Some((abs, w));
                    }
                    Err(e) => {
                        return json_ok(s, json!({ "ok": false, "error": e.to_string() }));
                    }
                }
            }
            json_ok(s, json!({ "ok": true, "path": a.live.as_ref().map(|(p, _)| p.display().to_string()) }))
        }
        _ => respond(s, "404 Not Found", "text/plain", b"not found"),
    }
}
