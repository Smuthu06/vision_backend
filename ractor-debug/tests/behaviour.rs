//! The app has its own filtered logging subscriber here, as a real one would.

use std::time::Duration;

use ractor::concurrency::sleep;
use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort, SupervisionEvent};
use ractor_debug::wire::{ActorState, DebugEvent, LogKind, LogRecord, Via};
use ractor_debug::{SpawnTraced, TracedRef};
use tracing::Instrument;

fn setup() {
    let _ = tracing_subscriber::fmt().with_env_filter("warn").try_init();
    ractor_debug::init_memory();
}

fn rows(actor: &str) -> Vec<LogRecord> {
    let f = |e| match e {
        DebugEvent::Log(r) if r.deq_actor == actor => Some(r),
        _ => None,
    };
    ractor_debug::events().into_iter().filter_map(f).collect()
}
fn row(actor: &str, case: &str) -> LogRecord {
    rows(actor).into_iter().find(|r| r.kind == LogKind::Message && r.deq_case == case).unwrap_or_else(|| panic!("no {actor}/{case}: {:#?}", rows(actor)))
}
/// State changes of each instance called `alias`, in order of start.
fn states(alias: &str) -> Vec<Vec<ActorState>> {
    let mut v: Vec<(u64, Vec<ActorState>)> = vec![];
    for e in ractor_debug::events() {
        match e {
            DebugEvent::ActorStarted { id, alias: a, .. } if a == alias => v.push((id, vec![])),
            DebugEvent::ActorState { id, state, .. } => {
                if let Some(x) = v.iter_mut().find(|x| x.0 == id) {
                    x.1.push(state)
                }
            }
            _ => {}
        }
    }
    v.into_iter().map(|x| x.1).collect()
}

#[derive(Debug)]
enum Msg {
    Work(u8),
    Get(RpcReplyPort<u32>),
    Forward(ActorRef<Msg>),
    ForwardNested(ActorRef<Msg>),
    Ask(ActorRef<Msg>),
    Slow,
    Fail,
    Panic,
}

struct Child;
impl Actor for Child {
    type Msg = Msg;
    type State = u32;
    type Arguments = ();
    async fn pre_start(&self, _: ActorRef<Msg>, _: ()) -> Result<u32, ActorProcessingErr> {
        Ok(0)
    }
    async fn handle(&self, _me: ActorRef<Msg>, m: Msg, n: &mut u32) -> Result<(), ActorProcessingErr> {
        match m {
            Msg::Work(x) => {
                *n += u32::from(x);
                ractor_debug::debug(format!("total {n}"));
            }
            Msg::Get(reply) => reply.send(*n)?,
            Msg::Forward(to) => to.cast(Msg::Work(7))?,
            Msg::ForwardNested(to) => {
                async { to.cast(Msg::Work(8)) }.instrument(tracing::error_span!("app_span")).await?;
            }
            Msg::Ask(to) => {
                ractor::call!(to, Msg::Get)?;
            }
            Msg::Slow => sleep(Duration::from_secs(60)).await,
            Msg::Fail => return Err("bus stuck".into()),
            Msg::Panic => panic!("index out of range"),
        }
        Ok(())
    }
}

async fn child(name: &str) -> (ActorRef<Msg>, ractor::concurrency::JoinHandle<()>) {
    Child::spawn_traced(Some(name.into()), Child, ()).await.unwrap()
}

#[tokio::test]
async fn plain_cast_and_call_know_their_sender() {
    setup();
    let (a, ja) = child("a1").await;
    let (b, jb) = child("b1").await;
    a.cast(Msg::Forward(b.clone())).unwrap();
    a.cast(Msg::Ask(b.clone())).unwrap();
    a.drain_and_wait(None).await.unwrap();
    b.drain_and_wait(None).await.unwrap();
    ja.await.unwrap();
    jb.await.unwrap();

    let r = row("b1", "Work");
    assert_eq!((&*r.enq_actor, &*r.enq_case, &*r.data, r.via), ("a1", "Forward", "7", Via::Cast));
    let r = row("b1", "Get");
    assert_eq!((&*r.enq_actor, &*r.enq_case, &*r.data, r.via), ("a1", "Ask", "reply", Via::Call));
    assert_eq!(row("a1", "Forward").enq_actor, "External");
    // the note belongs to the running case
    let n = rows("b1").into_iter().find(|r| r.kind == LogKind::User).unwrap();
    assert_eq!((&*n.deq_case, &*n.message), ("Work", "total 7"));
    use ActorState::*;
    assert_eq!(states("b1"), [vec![Running, Stopping, Stopped]]);
}

#[tokio::test]
async fn sender_is_found_through_the_apps_own_spans() {
    setup();
    let (a, _) = child("a2").await;
    let (b, _) = child("b2").await;
    a.cast(Msg::ForwardNested(b.clone())).unwrap();
    a.drain_and_wait(None).await.unwrap();
    b.drain_and_wait(None).await.unwrap();
    assert_eq!(row("b2", "Work").enq_actor, "a2");
}

#[tokio::test]
async fn timed_named_and_timer_sends() {
    setup();
    let (a, _) = child("a3").await;
    ractor_debug::as_sender("NATS", || a.cast(Msg::Work(1))).unwrap();
    a.cast_timed(Msg::Work(0)).unwrap();
    a.start_timer(Duration::from_millis(20), || Msg::Work(2));
    sleep(Duration::from_millis(80)).await;
    a.stop(None);
    sleep(Duration::from_millis(50)).await;
    assert_eq!(row("a3", "Work").enq_actor, "NATS");
    assert!(row("a3", "Work").wait_ms.unwrap() >= 0.0);
    assert!(rows("a3").iter().any(|r| r.enq_actor == "a3 (timer)" && r.data == "2"));
}

#[derive(Debug)]
struct Start(&'static str);

/// Restarts its child once when it fails.
struct Sup;
impl Actor for Sup {
    type Msg = Start;
    type State = u32;
    type Arguments = &'static str;
    async fn pre_start(&self, me: ActorRef<Start>, child: &'static str) -> Result<u32, ActorProcessingErr> {
        me.cast(Start(child))?;
        Ok(0)
    }
    async fn handle(&self, me: ActorRef<Start>, m: Start, _: &mut u32) -> Result<(), ActorProcessingErr> {
        Child::spawn_linked_traced(Some(m.0.into()), Child, (), me.get_cell()).await?;
        Ok(())
    }
    async fn handle_supervisor_evt(&self, me: ActorRef<Start>, e: SupervisionEvent, n: &mut u32) -> Result<(), ActorProcessingErr> {
        // the wrapper must not change what a supervisor receives
        if let SupervisionEvent::ActorTerminated(_, Some(mut s), _) = e {
            s.take::<u32>().expect("the child's own state type");
        } else if let SupervisionEvent::ActorFailed(who, _) = e {
            *n += 1;
            let name = if who.get_name().as_deref() == Some("panics") { "panics" } else { "fails" };
            me.cast(Start(name))?;
        }
        Ok(())
    }
}

async fn wait_for(name: &str) -> ActorRef<Msg> {
    for _ in 0..200 {
        if let Some(a) = ActorRef::where_is(name) {
            return a;
        }
        sleep(Duration::from_millis(5)).await;
    }
    panic!("{name} not running")
}

async fn fail_and_restart(sup: &str, name: &'static str, m: Msg, text: &str) {
    setup();
    let (s, _) = Sup::spawn_traced(Some(sup.into()), Sup, name).await.unwrap();
    let c = wait_for(name).await;
    let first = c.get_id();
    c.cast(m).unwrap();
    while ActorRef::<Msg>::where_is(name).is_none_or(|a| a.get_id() == first) {
        sleep(Duration::from_millis(5)).await;
    }
    sleep(Duration::from_millis(50)).await;
    use ActorState::*;
    assert_eq!(states(name), [vec![Running, Failed], vec![Running]]);
    let e = rows(name).into_iter().find(|r| r.kind == LogKind::Error).unwrap();
    assert_eq!(e.message, text);
    let r = row(sup, "ActorFailed");
    assert_eq!((&*r.enq_actor, r.via), (name, Via::Supervision));
    assert_eq!(row(name, "pre_start").enq_actor, sup, "the spawner is the sender of pre_start");
    let info = ractor_debug::actors().into_iter().rfind(|a| a.alias == name).unwrap();
    assert_eq!(info.parent, Some(s.get_id().pid()));
    assert_eq!(info.actor_type, "Child");
    wait_for(name).await.stop_and_wait(None, None).await.unwrap();
    sleep(Duration::from_millis(50)).await;
    s.stop_and_wait(None, None).await.unwrap();
}

#[tokio::test]
async fn an_error_fails_the_actor_and_the_restart_shows() {
    fail_and_restart("sup4", "fails", Msg::Fail, "bus stuck").await;
}

#[tokio::test]
async fn a_panic_is_reported() {
    fail_and_restart("sup5", "panics", Msg::Panic, "panic: index out of range").await;
}

#[tokio::test]
async fn a_kill_midway_is_reported_and_busy_time_shows() {
    setup();
    let (a, j) = child("a6").await;
    a.cast(Msg::Slow).unwrap();
    sleep(Duration::from_millis(60)).await;
    let info = ractor_debug::actors().into_iter().find(|x| x.alias == "a6").unwrap();
    assert_eq!(info.last_case, "Slow");
    assert!(info.busy_ms.unwrap() >= 40.0);
    a.kill();
    j.await.unwrap();
    assert_eq!(row("a6", "Slow").message, "killed while running");
    assert_eq!(states("a6"), [vec![ActorState::Running, ActorState::Killed]]);
}
