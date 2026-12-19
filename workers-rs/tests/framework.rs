use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::sync::mpsc;
use std::time::Duration;

use vs_workers::*;

struct Child {
    name: &'static str,
    fail: bool,
}
impl Worker for Child {
    fn alias(&self) -> String {
        self.name.into()
    }
    fn handle(&mut self, _ctx: &mut Ctx, msg: Message) -> WResult {
        match msg.case.as_str() {
            "Work" if self.fail => Err(WorkerError::with_code(42, "bus stuck")),
            "Work" => Ok(()),
            _ => Err(msg.unhandled()),
        }
    }
    fn on_error(&mut self, _ctx: &mut Ctx, e: &WorkerError) -> OnError {
        if e.code == 42 {
            OnError::PassToCaller
        } else {
            OnError::Continue
        }
    }
}

struct Head {
    got: mpsc::Sender<String>,
}
impl Worker for Head {
    fn alias(&self) -> String {
        "Head".into()
    }
    fn initialize(&mut self, ctx: &mut Ctx) -> WResult {
        let a = ctx.launch(Child { name: "A", fail: false });
        let b = ctx.launch(Child { name: "B", fail: true });
        ctx.send(&a, "Work", ())?;
        ctx.send(&a, "Bogus", ())?;
        ctx.send(&b, "Work", ())?;
        ctx.debug("hello from Initialize");
        Ok(())
    }
    fn handle(&mut self, ctx: &mut Ctx, mut msg: Message) -> WResult {
        match msg.case.as_str() {
            ERROR_FROM_SUB_WORKER => {
                let e: WorkerError = msg.data()?;
                self.got.send(format!("{}|{}", msg.from_worker, e.message)).unwrap();
                ctx.start_exiting();
                Ok(())
            }
            _ => Err(msg.unhandled()),
        }
    }
}

fn logs(app: &App) -> Vec<LogRecord> {
    app.events()
        .into_iter()
        .filter_map(|e| match e {
            DebugEvent::Log(r) => Some(r),
            _ => None,
        })
        .collect()
}

#[test]
fn hierarchy_errors_and_exit_order() {
    let (tx, rx) = mpsc::channel();
    let app = App::new("test").with_memory_log();
    app.launch(Head { got: tx }).wait();

    // The error was passed up to the caller.
    assert_eq!(rx.recv_timeout(Duration::from_secs(1)).unwrap(), "B|bus stuck");

    let rows = logs(&app);
    // Ordinary message: enqueued by Head › Initialize, dequeued by A › Work.
    assert!(rows.iter().any(|r| r.kind == LogKind::Message
        && r.enq_worker == "Head"
        && r.enq_case == "Initialize"
        && r.deq_worker == "A"
        && r.deq_case == "Work"));
    // Error Handler rows for the unhandled case and the failure.
    assert!(rows.iter().any(|r| r.kind == LogKind::Error && r.deq_worker == "A" && r.message.contains("unhandled case \"Bogus\"")));
    assert!(rows.iter().any(|r| r.kind == LogKind::Error && r.deq_worker == "B" && r.message == "Error 42: bus stuck"));
    // Custom debug message.
    assert!(rows.iter().any(|r| r.kind == LogKind::User && r.message == "hello from Initialize"));
    // Exit sent to sub-workers by the head, Urgent.
    assert!(rows.iter().any(|r| r.enq_worker == "Head" && r.enq_case == EXIT && r.deq_case == EXIT && r.priority == Priority::Urgent));

    // Sub-workers stop before their caller.
    let stops: Vec<u64> = app
        .events()
        .into_iter()
        .filter_map(|e| match e {
            DebugEvent::WorkerState { id, state: WorkerState::Stopped, .. } => Some(id),
            _ => None,
        })
        .collect();
    let ws = app.workers();
    let id = |n: &str| ws.iter().find(|w| w.alias == n).unwrap().id;
    let pos = |i: u64| stops.iter().position(|&s| s == i).unwrap();
    assert!(pos(id("A")) < pos(id("Head")));
    assert!(pos(id("B")) < pos(id("Head")));
    assert!(ws.iter().all(|w| w.state == WorkerState::Stopped));
    assert_eq!(ws.iter().find(|w| w.alias == "A").unwrap().parent, Some(id("Head")));
    assert_eq!(ws.iter().find(|w| w.alias == "A").unwrap().errors, 1);
}

struct Pumped {
    n: u32,
}
impl Worker for Pumped {
    fn alias(&self) -> String {
        "Pumped".into()
    }
    fn initialize(&mut self, ctx: &mut Ctx) -> WResult {
        ctx.start_pump("Tick", Duration::from_millis(5));
        Ok(())
    }
    fn handle(&mut self, ctx: &mut Ctx, msg: Message) -> WResult {
        self.n += 1;
        if self.n == 5 {
            ctx.start_exiting();
        }
        assert_eq!(msg.case, "Tick");
        Ok(())
    }
}

#[test]
fn debug_client_streams_json_lines_to_server() {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = l.local_addr().unwrap().to_string();
    std::env::remove_var("WORKERS_DEBUG");
    let app = App::new("tcp-test").with_debug_server(addr);
    app.launch(Pumped { n: 0 }).wait();

    let (s, _) = l.accept().unwrap();
    s.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    assert!(app.flush(Duration::from_secs(3)));
    let mut kinds = vec![];
    let mut ticks = 0;
    for line in BufReader::new(s).lines() {
        let Ok(line) = line else { break };
        let ev: DebugEvent = serde_json::from_str(&line).unwrap();
        match &ev {
            DebugEvent::Hello { app, .. } => {
                assert_eq!(app, "tcp-test");
                kinds.push("hello")
            }
            DebugEvent::Log(r) if r.deq_case == "Tick" => {
                assert_eq!(r.enq_worker, "Pumped (pump)");
                ticks += 1
            }
            DebugEvent::WorkerState { state: WorkerState::Stopped, .. } => {
                kinds.push("stopped");
                break;
            }
            _ => {}
        }
    }
    assert_eq!(kinds.first(), Some(&"hello"));
    assert_eq!(ticks, 5);
    assert_eq!(kinds.last(), Some(&"stopped"));
}

#[test]
fn send_to_stopped_worker_fails() {
    let app = App::new("stop").with_memory_log();
    let r = app.launch(Pumped { n: 0 });
    let h = r.handle.clone();
    r.wait();
    assert!(!h.is_running());
    let e = h.send("Tick", ()).unwrap_err();
    assert!(e.to_string().contains("has stopped"));
}

struct Echo;
impl Worker for Echo {
    fn alias(&self) -> String {
        "Echo".into()
    }
    fn initialize(&mut self, ctx: &mut Ctx) -> WResult {
        ctx.enqueue("Set Register", (0x90u8, "gain"));
        Ok(())
    }
    fn handle(&mut self, ctx: &mut Ctx, mut msg: Message) -> WResult {
        assert_eq!(msg.data_preview, "(144, \"gain\")");
        let (_a, _b): (u8, &str) = msg.data()?;
        ctx.start_exiting();
        Ok(())
    }
}

#[test]
fn message_data_preview_and_state_events_are_logged() {
    let app = App::new("data").with_memory_log();
    app.launch(Echo).wait();
    let rows = logs(&app);
    let r = rows.iter().find(|r| r.deq_case == "Set Register").unwrap();
    assert_eq!(r.data, "(144, \"gain\")");
    assert_eq!(r.enq_case, "Initialize");
    let states: Vec<WorkerState> = app
        .events()
        .into_iter()
        .filter_map(|e| match e {
            DebugEvent::WorkerState { state, count_sec, .. } => {
                assert!(count_sec > 0.0);
                Some(state)
            }
            _ => None,
        })
        .collect();
    assert_eq!(states, [WorkerState::Running, WorkerState::Exiting, WorkerState::Stopped]);
}
