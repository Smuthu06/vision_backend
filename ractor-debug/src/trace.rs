//! The ractor side: a wrapper actor that reports what the wrapped actor does.

use std::any::Any;
use std::fmt::Debug;
use std::future::Future;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use ractor::concurrency::JoinHandle;
use ractor::{Actor, ActorCell, ActorName, ActorProcessingErr, ActorRef, MessagingErr, SpawnErr, SupervisionEvent};
use tracing::Instrument;

use crate::describe::{describe, short_type};
use crate::wire::{epoch_ms, rel_secs, ActorState, DebugEvent, LogKind, LogRecord, Via};
use crate::{current_origin, debugger, origin_span, Debugger, Origin};

/// Wraps an actor so that it reports to the debugger. Message, state and argument types are the
/// wrapped actor's own, so refs, the registry, `call` and supervision work unchanged.
///
/// [`SpawnTraced`] is the easy way to use it.
pub struct Traced<A: Actor> {
    inner: A,
    parent: Option<u64>,
    me: OnceLock<Me>,
}

struct Me {
    id: u64,
    alias: Arc<str>,
}

impl<A: Actor> Traced<A> {
    pub fn new(inner: A) -> Self {
        Traced { inner, parent: None, me: OnceLock::new() }
    }
}

/// An ended actor that did not stop or fail in a callback was killed or cancelled.
impl<A: Actor> Drop for Traced<A> {
    fn drop(&mut self) {
        if let (Some(d), Some(me)) = (debugger(), self.me.get()) {
            d.set_state(me.id, ActorState::Killed);
        }
    }
}

struct Call {
    from: Origin,
    case: String,
    data: String,
    via: Via,
}

/// Writes the Message Log row when the callback ends, also when it is killed midway.
struct RowGuard<'a> {
    d: &'static Debugger,
    me: &'a Me,
    call: Option<Call>,
    t: Instant,
    begun: (f64, u64),
    finished: bool,
}

impl<'a> RowGuard<'a> {
    fn begin(d: &'static Debugger, me: &'a Me, call: Call) -> Self {
        d.registry.begin(me.id, &call.case);
        RowGuard { d, me, call: Some(call), t: Instant::now(), begun: (rel_secs(), epoch_ms()), finished: false }
    }
}

impl Drop for RowGuard<'_> {
    fn drop(&mut self) {
        let Some(c) = self.call.take() else { return };
        self.d.registry.end(self.me.id);
        let (count_sec, epoch_ms) = c.from.sent.unwrap_or(self.begun);
        self.d.emit(DebugEvent::Log(LogRecord {
            kind: LogKind::Message,
            via: c.via,
            epoch_ms,
            count_sec,
            enq_actor: c.from.alias.to_string(),
            enq_case: c.from.case.to_string(),
            deq_actor: self.me.alias.to_string(),
            deq_case: c.case,
            message: if self.finished { String::new() } else { "killed while running".into() },
            data: c.data,
            duration_ms: Some(self.t.elapsed().as_secs_f64() * 1e3),
            wait_ms: c.from.sent.map(|(s, _)| (self.begun.0 - s) * 1e3),
        }));
    }
}

fn panic_text(p: &(dyn Any + Send)) -> &str {
    p.downcast_ref::<&str>().copied().or_else(|| p.downcast_ref::<String>().map(String::as_str)).unwrap_or("(no message)")
}

async fn run<T>(
    d: &'static Debugger,
    me: &Me,
    call: Call,
    fut: impl Future<Output = Result<T, ActorProcessingErr>>,
) -> Result<T, ActorProcessingErr> {
    let case: Arc<str> = call.case.as_str().into();
    let span = origin_span(Origin { id: Some(me.id), alias: me.alias.clone(), case: case.clone(), sent: None });
    let mut row = RowGuard::begin(d, me, call);
    let mut fut = std::pin::pin!(fut.instrument(span));
    let res = std::future::poll_fn(|cx| match catch_unwind(AssertUnwindSafe(|| fut.as_mut().poll(cx))) {
        Ok(p) => p.map(Ok),
        Err(p) => std::task::Poll::Ready(Err(p)),
    })
    .await;
    row.finished = true;
    drop(row);
    let failed = |text: String| {
        d.note(LogKind::Error, Some(me.id), &me.alias, &case, text);
        d.set_state(me.id, ActorState::Failed);
    };
    match res {
        Ok(r) => r.inspect_err(|e| failed(e.to_string())),
        Err(p) => {
            failed(format!("panic: {}", panic_text(&*p)));
            // ractor turns it into ActorFailed, as it would without us.
            resume_unwind(p)
        }
    }
}

#[cfg_attr(feature = "async-trait", ractor::async_trait)]
impl<A> Actor for Traced<A>
where
    A: Actor,
    A::Msg: Debug,
{
    type Msg = A::Msg;
    type State = A::State;
    type Arguments = A::Arguments;

    async fn pre_start(&self, myself: ActorRef<A::Msg>, args: A::Arguments) -> Result<A::State, ActorProcessingErr> {
        let Some(d) = debugger() else { return self.inner.pre_start(myself, args).await };
        let id = myself.get_id().pid();
        let alias: Arc<str> = myself.get_name().unwrap_or_else(|| format!("{}#{id}", short_type::<A>())).into();
        let me = self.me.get_or_init(|| Me { id, alias: alias.clone() });
        d.registry.insert(myself.get_cell(), alias.to_string(), short_type::<A>(), self.parent);
        d.emit(DebugEvent::ActorStarted {
            id,
            parent: self.parent,
            alias: alias.to_string(),
            actor_type: short_type::<A>(),
            epoch_ms: epoch_ms(),
            count_sec: rel_secs(),
        });
        // pre_start runs inside the spawner's task, so the current origin is the spawner.
        let from = current_origin().unwrap_or_else(Origin::external);
        let call = Call { from, case: "pre_start".into(), data: String::new(), via: Via::Lifecycle };
        run(d, me, call, self.inner.pre_start(myself, args)).await
    }

    async fn post_start(&self, myself: ActorRef<A::Msg>, state: &mut A::State) -> Result<(), ActorProcessingErr> {
        let (Some(d), Some(me)) = (debugger(), self.me.get()) else {
            return self.inner.post_start(myself, state).await;
        };
        run(d, me, self.own("post_start"), self.inner.post_start(myself, state)).await?;
        d.set_state(me.id, ActorState::Running);
        Ok(())
    }

    async fn post_stop(&self, myself: ActorRef<A::Msg>, state: &mut A::State) -> Result<(), ActorProcessingErr> {
        let (Some(d), Some(me)) = (debugger(), self.me.get()) else {
            return self.inner.post_stop(myself, state).await;
        };
        d.set_state(me.id, ActorState::Stopping);
        run(d, me, self.own("post_stop"), self.inner.post_stop(myself, state)).await?;
        d.set_state(me.id, ActorState::Stopped);
        Ok(())
    }

    async fn handle(&self, myself: ActorRef<A::Msg>, message: A::Msg, state: &mut A::State) -> Result<(), ActorProcessingErr> {
        let (Some(d), Some(me)) = (debugger(), self.me.get()) else {
            return self.inner.handle(myself, message, state).await;
        };
        let m = describe(&message);
        // ractor runs us in the span that was current where the message was sent.
        let from = current_origin().unwrap_or_else(Origin::external);
        let via = if m.is_call { Via::Call } else { Via::Cast };
        let call = Call { from, case: m.case, data: m.data, via };
        run(d, me, call, self.inner.handle(myself, message, state)).await
    }

    async fn handle_supervisor_evt(
        &self,
        myself: ActorRef<A::Msg>,
        event: SupervisionEvent,
        state: &mut A::State,
    ) -> Result<(), ActorProcessingErr> {
        let (Some(d), Some(me)) = (debugger(), self.me.get()) else {
            return self.inner.handle_supervisor_evt(myself, event, state).await;
        };
        let (case, data) = match &event {
            SupervisionEvent::ActorStarted(_) => ("ActorStarted", String::new()),
            SupervisionEvent::ActorTerminated(_, _, r) => ("ActorTerminated", r.clone().unwrap_or_default()),
            SupervisionEvent::ActorFailed(_, e) => ("ActorFailed", e.to_string()),
            SupervisionEvent::ProcessGroupChanged(_) => ("ProcessGroupChanged", String::new()),
            #[allow(unreachable_patterns)]
            _ => ("SupervisionEvent", String::new()),
        };
        let from = match event.actor_cell() {
            Some(c) => {
                let id = c.get_id();
                let alias = d.registry.alias(id.pid()).or_else(|| c.get_name()).unwrap_or_else(|| format!("actor#{id}"));
                Origin { id: Some(id.pid()), alias: alias.into(), ..Origin::external() }
            }
            None => Origin::external(),
        };
        let call = Call { from, case: case.into(), data, via: Via::Supervision };
        run(d, me, call, self.inner.handle_supervisor_evt(myself, event, state)).await
    }
}

impl<A: Actor> Traced<A> {
    /// A lifecycle callback, drawn as a message from the actor to itself.
    fn own(&self, case: &str) -> Call {
        let me = self.me.get().expect("started");
        let from = Origin { id: Some(me.id), alias: me.alias.clone(), case: "".into(), sent: None };
        Call { from, case: case.into(), data: String::new(), via: Via::Lifecycle }
    }
}

type Spawned<M> = Result<(ActorRef<M>, JoinHandle<()>), SpawnErr>;

/// Traced versions of [`Actor::spawn`] and [`Actor::spawn_linked`], for every actor whose message
/// type is `Debug`.
pub trait SpawnTraced: Actor
where
    Self::Msg: Debug,
{
    fn spawn_traced(name: Option<ActorName>, handler: Self, args: Self::Arguments) -> impl Future<Output = Spawned<Self::Msg>> + Send {
        Actor::spawn(name, Traced::new(handler), args)
    }

    fn spawn_linked_traced(
        name: Option<ActorName>,
        handler: Self,
        args: Self::Arguments,
        supervisor: ActorCell,
    ) -> impl Future<Output = Spawned<Self::Msg>> + Send {
        let mut traced = Traced::new(handler);
        traced.parent = Some(supervisor.get_id().pid());
        Actor::spawn_linked(name, traced, args, supervisor)
    }
}

impl<A: Actor> SpawnTraced for A where A::Msg: Debug {}

/// Optional sends that record more than a plain `cast` can.
pub trait TracedRef<M> {
    /// `cast` that also records when the message was sent, so the log shows how long it waited in
    /// the mailbox.
    #[allow(clippy::result_large_err)]
    fn cast_timed(&self, msg: M) -> Result<(), MessagingErr<M>>;

    /// `send_interval` whose ticks show as this actor's timer instead of "External".
    fn start_timer(&self, period: Duration, msg: impl Fn() -> M + Send + 'static) -> JoinHandle<()>;
}

impl<M: ractor::Message> TracedRef<M> for ActorRef<M> {
    fn cast_timed(&self, msg: M) -> Result<(), MessagingErr<M>> {
        if debugger().is_none() {
            return self.send_message(msg);
        }
        let o = current_origin().unwrap_or_else(Origin::external);
        origin_span(Origin { sent: Some((rel_secs(), epoch_ms())), ..o }).in_scope(|| self.send_message(msg))
    }

    fn start_timer(&self, period: Duration, msg: impl Fn() -> M + Send + 'static) -> JoinHandle<()> {
        let me = self.clone();
        ractor::concurrency::spawn(async move {
            let mut timer = ractor::concurrency::interval(period);
            timer.tick().await; // the first tick is immediate
            loop {
                timer.tick().await;
                let alias = debugger().and_then(|d| d.registry.alias(me.get_id().pid()));
                let sent = match alias {
                    Some(a) => {
                        let o = Origin { alias: format!("{a} (timer)").into(), sent: Some((rel_secs(), epoch_ms())), ..Origin::external() };
                        origin_span(o).in_scope(|| me.send_message(msg()))
                    }
                    None => me.send_message(msg()),
                };
                if sent.is_err() {
                    return;
                }
            }
        })
    }
}
