//! No subscriber of the app's own, and a Debug Server that starts late.
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::time::Duration;

use ractor::{Actor, ActorProcessingErr, ActorRef};
use ractor_debug::wire::{ActorState, DebugEvent};
use ractor_debug::SpawnTraced;

struct A;
impl Actor for A {
    type Msg = u32;
    type State = ();
    type Arguments = ();
    async fn pre_start(&self, _: ActorRef<u32>, _: ()) -> Result<(), ActorProcessingErr> {
        Ok(())
    }
    async fn handle(&self, me: ActorRef<u32>, n: u32, _: &mut ()) -> Result<(), ActorProcessingErr> {
        if n > 0 { me.cast(n - 1)? } else { me.stop(None) }
        Ok(())
    }
}

#[tokio::test]
async fn events_reach_a_server_that_starts_late() {
    let addr = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    std::env::remove_var("RACTOR_DEBUG");
    assert!(ractor_debug::init("tcp-test", addr.to_string()));
    assert!(!ractor_debug::init("again", addr.to_string()));
    let (a, j) = A::spawn_traced(None, A, ()).await.unwrap();
    a.cast(3).unwrap();
    j.await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    let l = TcpListener::bind(addr).unwrap();
    let reader = std::thread::spawn(move || {
        let (s, _) = l.accept().unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let (mut evs, mut stopped): (Vec<DebugEvent>, bool) = (vec![], false);
        for line in BufReader::new(s).lines() {
            evs.push(serde_json::from_str(&line.unwrap()).unwrap());
            if matches!(evs.last(), Some(DebugEvent::ActorState { state: ActorState::Stopped, .. })) {
                stopped = true;
            }
            if stopped && matches!(evs.last(), Some(DebugEvent::Status { .. })) {
                break;
            }
        }
        evs
    });
    assert!(ractor_debug::flush(Duration::from_secs(5)).await);
    let evs = reader.join().unwrap();
    assert!(matches!(&evs[0], DebugEvent::Hello { app, .. } if app == "tcp-test"));
    // pre_start, post_start, four messages, post_stop
    assert!(matches!(evs.last(), Some(DebugEvent::Status { actors, .. }) if actors[0].handled == 7 && actors[0].actor_type == "A"));
    let from: Vec<String> = evs
        .iter()
        .filter_map(|e| match e {
            DebugEvent::Log(r) if r.deq_case == "u32" => Some(format!("{}:{}", r.enq_actor, r.data)),
            _ => None,
        })
        .collect();
    let me = format!("A#{}", a.get_id().pid());
    assert_eq!(from, ["External:3".to_string(), format!("{me}:2"), format!("{me}:1"), format!("{me}:0")]);
}
