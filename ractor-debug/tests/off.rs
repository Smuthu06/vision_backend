//! Without `init`, a traced actor is just the actor.
use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort};
use ractor_debug::{SpawnTraced, TracedRef};

#[derive(Debug)]
enum M {
    Add(u32),
    Get(RpcReplyPort<u32>),
}
struct A;
impl Actor for A {
    type Msg = M;
    type State = u32;
    type Arguments = u32;
    async fn pre_start(&self, _: ActorRef<M>, n: u32) -> Result<u32, ActorProcessingErr> {
        Ok(n)
    }
    async fn handle(&self, _: ActorRef<M>, m: M, n: &mut u32) -> Result<(), ActorProcessingErr> {
        match m {
            M::Add(x) => *n += x,
            M::Get(r) => r.send(*n)?,
        }
        ractor_debug::debug("ignored");
        Ok(())
    }
}

#[tokio::test]
async fn works_with_debugging_off() {
    let (a, j) = A::spawn_traced(None, A, 1).await.unwrap();
    a.cast_timed(M::Add(2)).unwrap();
    ractor_debug::as_sender("x", || a.cast(M::Add(4))).unwrap();
    assert_eq!(ractor::call!(a, M::Get).unwrap(), 7);
    a.stop(None);
    j.await.unwrap();
    assert!(ractor_debug::events().is_empty() && ractor_debug::actors().is_empty());
    assert!(ractor_debug::flush(std::time::Duration::from_secs(1)).await);
}
