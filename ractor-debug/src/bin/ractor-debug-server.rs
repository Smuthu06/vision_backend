//! ractor Debug Server.
//!
//! Apps using `ractor-debug` connect over TCP and stream debug events. The server keeps one
//! message log and one actor tree per app (name + client IP) and shows them in a browser.
//!
//! It has no login, so it listens on this computer only unless `--bind` says otherwise.

use std::collections::{BTreeMap, VecDeque};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::thread;

use serde::Serialize;
use serde_json::json;
use ractor_debug::wire::{epoch_ms, fmt_utc, ActorInfo, ActorState, DebugEvent, LogKind, LogRecord, DEFAULT_PORT};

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
    let mut o = Opts { bind: "127.0.0.1".into(), port: DEFAULT_PORT, http: 5402, log_dir: ".".into(), print: false, max_rows: 200_000 };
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
                println!("ractor-debug-server [--port 5401] [--http 5402] [--bind 127.0.0.1] [--log-dir DIR] [--print] [--max-rows 200000]");
                std::process::exit(0);
            }
            _ => die(&format!("unknown argument {a}")),
        }
    }
    o
}

fn die(msg: &str) -> ! {
    eprintln!("ractor-debug-server: {msg}");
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

/// One actor lifecycle state change, for the State Transitions view.
#[derive(Serialize, Clone)]
struct Transition {
    /// Last Message Log seq when the change arrived (places it in the message flow).
    after_seq: u64,
    pid: u32,
    id: u64,
    alias: String,
    from: Option<ActorState>,
    to: ActorState,
    epoch_ms: u64,
    count_sec: f64,
}

const MAX_TRANSITIONS: usize = 20_000;
const MAX_ENDED_ACTORS: usize = 500;

struct AppLog {
    key: String,
    alias: String,
    host: String,
    ip: String,
    pid: u32,
    version: String,
    client: String,
    connections: u32,
    first_seen_ms: u64,
    last_seen_ms: u64,
    dropped_events: u64,
    actors: BTreeMap<u64, ActorInfo>,
    log: VecDeque<Row>,
    next_seq: u64,
    errors: u64,
    live: Option<(PathBuf, BufWriter<File>)>,
    transitions: VecDeque<Transition>,
}

impl AppLog {
    fn new(key: String, alias: String, ip: String) -> Self {
        let now = epoch_ms();
        AppLog {
            key,
            alias,
            host: String::new(),
            ip,
            pid: 0,
            version: String::new(),
            client: String::new(),
            connections: 0,
            first_seen_ms: now,
            last_seen_ms: now,
            dropped_events: 0,
            actors: BTreeMap::new(),
            log: VecDeque::new(),
            next_seq: 1,
            errors: 0,
            live: None,
            transitions: VecDeque::new(),
        }
    }

    fn push_transition(&mut self, id: u64, alias: String, from: Option<ActorState>, to: ActorState, epoch_ms: u64, count_sec: f64) {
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
                r.enq_actor,
                r.enq_case,
                r.deq_actor,
                r.deq_case,
                r.via,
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

const CSV_HEADER: &str = "Seq,Type,Time/Date (UTC),Enque Actor,Enque Case,Deque Actor,Deque Case,Via,Message,Data,Dur (ms),Wait (ms),Count (sec)";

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
        csv_field(&x.enq_actor),
        csv_field(&x.enq_case),
        csv_field(&x.deq_actor),
        csv_field(&x.deq_case),
        format!("{:?}", x.via),
        csv_field(&x.message),
        csv_field(&x.data),
        x.duration_ms.map(|d| format!("{d:.3}")).unwrap_or_default(),
        x.wait_ms.map(|d| format!("{d:.3}")).unwrap_or_default(),
        format!("{:.6}", x.count_sec),
    ]
    .join(",")
}

struct Server {
    apps: Mutex<BTreeMap<String, AppLog>>,
    opts: Opts,
}

fn main() {
    let opts = parse_args();
    let tcp = TcpListener::bind((opts.bind.as_str(), opts.port)).unwrap_or_else(|e| die(&format!("debug port {}: {e}", opts.port)));
    let http = TcpListener::bind((opts.bind.as_str(), opts.http)).unwrap_or_else(|e| die(&format!("http port {}: {e}", opts.http)));
    println!("ractor Debug Server");
    println!("  Debug Clients connect to   {}:{}", opts.bind, opts.port);
    println!("  Open the UI at             http://127.0.0.1:{}/", opts.http);
    if opts.bind != "127.0.0.1" {
        println!("  No login: anyone who can reach {} can read the messages", opts.bind);
    }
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
        if let DebugEvent::Hello { app, host, pid, version, client } = &ev {
            let k = format!("{app}@{ip}");
            let st = apps.entry(k.clone()).or_insert_with(|| AppLog::new(k.clone(), app.clone(), ip.clone()));
            if st.pid != *pid {
                st.actors.clear(); // a new process: new actor IDs, same Message Log
            }
            st.host = host.clone();
            st.pid = *pid;
            st.version = version.clone();
            st.client = client.clone();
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
            DebugEvent::ActorStarted { id, parent, alias, actor_type, epoch_ms, count_sec } => {
                st.push_transition(id, alias.clone(), None, ActorState::Starting, epoch_ms, count_sec);
                st.actors.insert(
                    id,
                    ActorInfo {
                        id,
                        parent,
                        alias,
                        actor_type,
                        state: ActorState::Starting,
                        handled: 0,
                        errors: 0,
                        last_case: String::new(),
                        busy_ms: None,
                        started_ms: epoch_ms,
                        stopped_ms: None,
                    },
                );
            }
            DebugEvent::ActorState { id, state, epoch_ms, count_sec } => {
                if let Some((alias, from)) = st.actors.get(&id).map(|w| (w.alias.clone(), w.state)) {
                    st.push_transition(id, alias, Some(from), state, epoch_ms, count_sec);
                }
                if let Some(w) = st.actors.get_mut(&id) {
                    w.state = state;
                    if state.is_final() {
                        w.stopped_ms = Some(epoch_ms);
                        w.busy_ms = None;
                    }
                }
            }
            DebugEvent::Status { actors, dropped_events, .. } => {
                st.dropped_events = dropped_events;
                for mut w in actors {
                    // State comes from the ordered ActorState events; a snapshot can run ahead
                    // of them, so it only fills in Actors this server has not seen yet.
                    if let Some(old) = st.actors.get(&w.id) {
                        w.state = old.state;
                        w.stopped_ms = old.stopped_ms;
                    }
                    st.actors.insert(w.id, w);
                }
                let ended: Vec<u64> = st.actors.values().filter(|a| a.state.is_final()).map(|a| a.id).collect();
                for id in ended.iter().take(ended.len().saturating_sub(MAX_ENDED_ACTORS)) {
                    st.actors.remove(id);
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

type Reply = (&'static str, &'static str, Vec<u8>);

fn reply(status: &'static str, ctype: &'static str, body: &[u8]) -> Reply {
    (status, ctype, body.to_vec())
}

fn json_ok(v: serde_json::Value) -> Reply {
    ("200 OK", "application/json", v.to_string().into_bytes())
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
    // The reply is complete before it is written, so a slow browser never holds up the apps.
    let (status, ctype, body) = route(srv, method, path, &q);
    write!(
        s,
        "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    s.write_all(&body)
}

fn route(srv: &Server, method: &str, path: &str, q: &BTreeMap<String, String>) -> Reply {
    let app_key = q.get("app").cloned().unwrap_or_default();
    match (method, path) {
        ("GET", "/favicon.ico") => reply("204 No Content", "image/x-icon", b""),
        ("GET", "/") | ("GET", "/index.html") => reply("200 OK", "text/html; charset=utf-8", UI.as_bytes()),
        ("GET", "/api/apps") => {
            let apps = srv.apps.lock().unwrap();
            let list: Vec<_> = apps
                .values()
                .map(|a| {
                    json!({
                        "key": a.key, "alias": a.alias, "host": a.host, "ip": a.ip, "pid": a.pid,
                        "version": a.version, "client": a.client, "connected": a.connections > 0,
                        "first_seen_ms": a.first_seen_ms, "last_seen_ms": a.last_seen_ms,
                        "dropped_events": a.dropped_events, "rows": a.log.len(), "errors": a.errors,
                        "last_seq": a.next_seq - 1,
                        "live_logging": a.live.as_ref().map(|(p, _)| p.display().to_string()),
                        "actors": a.actors.values().collect::<Vec<_>>(),
                    })
                })
                .collect();
            json_ok(json!({ "now_ms": epoch_ms(), "apps": list }))
        }
        ("GET", "/api/log") => {
            let since: u64 = q.get("since").and_then(|v| v.parse().ok()).unwrap_or(0);
            let limit: usize = q.get("limit").and_then(|v| v.parse().ok()).unwrap_or(20_000);
            let apps = srv.apps.lock().unwrap();
            let Some(a) = apps.get(&app_key) else {
                return reply("404 Not Found", "application/json", br#"{"error":"unknown app"}"#);
            };
            // rows are in seq order; skip old ones quickly
            let start = a.log.partition_point(|r| r.seq <= since);
            let rows: Vec<&Row> = a.log.iter().skip(start).take(limit).collect();
            let first = a.log.front().map(|r| r.seq).unwrap_or(a.next_seq);
            json_ok(json!({ "rows": rows, "first_seq": first, "last_seq": a.next_seq - 1 }))
        }
        ("GET", "/api/transitions") => {
            let apps = srv.apps.lock().unwrap();
            let Some(a) = apps.get(&app_key) else {
                return reply("404 Not Found", "application/json", br#"{"error":"unknown app"}"#);
            };
            json_ok(json!({ "pid": a.pid, "transitions": a.transitions.iter().collect::<Vec<_>>() }))
        }
        ("GET", "/api/log.csv") => {
            let apps = srv.apps.lock().unwrap();
            let Some(a) = apps.get(&app_key) else {
                return reply("404 Not Found", "text/plain", b"unknown app");
            };
            let mut out = String::from(CSV_HEADER);
            out.push('\n');
            for r in &a.log {
                out.push_str(&csv_line(r));
                out.push('\n');
            }
            reply("200 OK", "text/csv; charset=utf-8", out.as_bytes())
        }
        ("POST", "/api/clear") => {
            let mut apps = srv.apps.lock().unwrap();
            if let Some(a) = apps.get_mut(&app_key) {
                a.log.clear();
                a.errors = 0;
            }
            json_ok(json!({ "ok": true }))
        }
        ("POST", "/api/forget") => {
            let mut apps = srv.apps.lock().unwrap();
            let gone = apps.get(&app_key).map(|a| a.connections == 0).unwrap_or(false);
            if gone {
                apps.remove(&app_key);
            }
            json_ok(json!({ "ok": gone }))
        }
        ("POST", "/api/logging") => {
            let on = q.get("on").map(|v| v == "1" || v == "true").unwrap_or(false);
            let mut apps = srv.apps.lock().unwrap();
            let Some(a) = apps.get_mut(&app_key) else {
                return reply("404 Not Found", "application/json", br#"{"error":"unknown app"}"#);
            };
            if !on {
                a.live = None;
                return json_ok(json!({ "ok": true, "path": null }));
            }
            if a.live.is_none() {
                let safe: String = a.alias.chars().map(|c| if c.is_ascii_alphanumeric() || c == '-' { c } else { '_' }).collect();
                let stamp = fmt_utc(epoch_ms()).replace([' ', ':'], "-").replace('.', "-");
                let path = srv.opts.log_dir.join(format!("ractor-log_{safe}_{stamp}.csv"));
                match File::create(&path) {
                    Ok(f) => {
                        let mut w = BufWriter::new(f);
                        let _ = writeln!(w, "{CSV_HEADER}");
                        let _ = w.flush();
                        let abs = std::fs::canonicalize(&path).unwrap_or(path);
                        a.live = Some((abs, w));
                    }
                    Err(e) => {
                        return json_ok(json!({ "ok": false, "error": e.to_string() }));
                    }
                }
            }
            json_ok(json!({ "ok": true, "path": a.live.as_ref().map(|(p, _)| p.display().to_string()) }))
        }
        _ => reply("404 Not Found", "text/plain", b"not found"),
    }
}
