//! A simulated Vision Studio bench made of ordinary ractor actors, for trying the debug screens.
//! No hardware and no NATS: the I2C, frame and GPIO data are made up.
//!
//! ```text
//! cargo run --release --bin ractor-debug-server             # terminal 1, open http://127.0.0.1:5402
//! cargo run --release --example vision_bench -- --secs 60   # terminal 2
//! ```
//!
//! ```text
//! Vision Studio        supervisor; restarts the I2C actor when it fails
//! ├─ I2C               temperature poll, NACKs, and a stuck bus that fails the actor
//! ├─ Frame Analysis    30 fps, CRC errors
//! │  └─ Preview        encodes every 10th frame
//! └─ GPIO              raises a trigger on a rising edge
//! ```

use std::time::Duration;

use ractor::concurrency::sleep;
use ractor::{Actor, ActorProcessingErr, ActorRef, RpcReplyPort, SupervisionEvent};
use ractor_debug::{SpawnTraced, TracedRef};

type Res<T = ()> = Result<T, ActorProcessingErr>;

// ---------------------------------------------------------------- Vision Studio (supervisor)
#[derive(Debug)]
enum HeadMsg {
    Temperature(f64),
    FrameInfo { fps: f64, frame: u64 },
    Trigger { line: u8 },
    HealthCheck,
    Shutdown,
}

struct Head;
struct HeadState {
    i2c: ActorRef<I2cMsg>,
    stopping: bool,
}

impl Actor for Head {
    type Msg = HeadMsg;
    type State = HeadState;
    type Arguments = ();

    async fn pre_start(&self, me: ActorRef<HeadMsg>, _: ()) -> Res<HeadState> {
        let (i2c, _) = I2c::spawn_linked_traced(Some("I2C".into()), I2c, me.clone(), me.get_cell()).await?;
        FrameAnalysis::spawn_linked_traced(Some("Frame Analysis".into()), FrameAnalysis, me.clone(), me.get_cell()).await?;
        Gpio::spawn_linked_traced(Some("GPIO".into()), Gpio, me.clone(), me.get_cell()).await?;
        Ok(HeadState { i2c, stopping: false })
    }

    async fn handle(&self, me: ActorRef<HeadMsg>, msg: HeadMsg, st: &mut HeadState) -> Res {
        match msg {
            HeadMsg::Temperature(t) if t > 60.0 => ractor_debug::error(format!("sensor over temperature: {t:.1} °C (max 60.0)")),
            HeadMsg::Temperature(_) => {}
            HeadMsg::FrameInfo { fps, frame } if fps < 29.0 => ractor_debug::debug(format!("frame rate low at {frame}: {fps} fps")),
            HeadMsg::FrameInfo { .. } => {}
            HeadMsg::Trigger { line } => {
                ractor_debug::debug(format!("trigger on line {line}, writing 0x0E"));
                st.i2c.cast_timed(I2cMsg::Write { slave: 0x90, reg: 0x2E, value: 0x0E })?;
            }
            HeadMsg::HealthCheck => match ractor::call_t!(st.i2c, I2cMsg::Status, 500) {
                Ok(reads) => ractor_debug::debug(format!("healthy, {reads} I2C reads")),
                Err(e) => ractor_debug::error(format!("I2C did not answer: {e}")),
            },
            HeadMsg::Shutdown => {
                st.stopping = true;
                me.stop_children_and_wait(Some("bench stopped".into()), None).await;
                me.stop(None);
            }
        }
        Ok(())
    }

    async fn handle_supervisor_evt(&self, me: ActorRef<HeadMsg>, ev: SupervisionEvent, st: &mut HeadState) -> Res {
        if let SupervisionEvent::ActorFailed(who, _) = ev {
            if who.get_id() == st.i2c.get_id() && !st.stopping {
                let (i2c, _) = I2c::spawn_linked_traced(Some("I2C".into()), I2c, me.clone(), me.get_cell()).await?;
                st.i2c = i2c;
                ractor_debug::debug("I2C restarted");
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------- I2C
#[derive(Debug)]
enum I2cMsg {
    ReadTemperature,
    Write { slave: u8, reg: u16, value: u8 },
    Status(RpcReplyPort<u64>),
}

struct I2c;
struct I2cState {
    head: ActorRef<HeadMsg>,
    reads: u64,
}

impl Actor for I2c {
    type Msg = I2cMsg;
    type State = I2cState;
    type Arguments = ActorRef<HeadMsg>;

    async fn pre_start(&self, me: ActorRef<I2cMsg>, head: ActorRef<HeadMsg>) -> Res<I2cState> {
        sleep(Duration::from_millis(20)).await; // the init file
        me.start_timer(Duration::from_millis(500), || I2cMsg::ReadTemperature);
        Ok(I2cState { head, reads: 0 })
    }

    async fn handle(&self, _me: ActorRef<I2cMsg>, msg: I2cMsg, st: &mut I2cState) -> Res {
        match msg {
            I2cMsg::ReadTemperature => {
                st.reads += 1;
                sleep(Duration::from_millis(1)).await;
                if st.reads % 20 == 0 {
                    return Err("I2C bus stuck: SDA held low".into()); // the supervisor restarts us
                }
                if st.reads % 9 == 0 {
                    ractor_debug::error("read 0x80/0x0038: NACK from slave");
                } else {
                    st.head.cast(HeadMsg::Temperature(41.0 + (st.reads % 7) as f64 * 0.5))?;
                }
            }
            I2cMsg::Write { slave, reg, value } => {
                sleep(Duration::from_millis(1)).await;
                ractor_debug::debug(format!("write 0x{slave:02X},0x{reg:04X},0x{value:02X} ACK"));
            }
            I2cMsg::Status(reply) => reply.send(st.reads)?,
        }
        Ok(())
    }
}

// ---------------------------------------------------------------- Frame Analysis and Preview
#[derive(Debug)]
struct Frame;

struct FrameAnalysis;
struct FrameState {
    head: ActorRef<HeadMsg>,
    preview: ActorRef<PreviewMsg>,
    n: u64,
}

impl Actor for FrameAnalysis {
    type Msg = Frame;
    type State = FrameState;
    type Arguments = ActorRef<HeadMsg>;

    async fn pre_start(&self, me: ActorRef<Frame>, head: ActorRef<HeadMsg>) -> Res<FrameState> {
        let (preview, _) = Preview::spawn_linked_traced(Some("Preview".into()), Preview, (), me.get_cell()).await?;
        me.start_timer(Duration::from_millis(33), || Frame);
        Ok(FrameState { head, preview, n: 0 })
    }

    async fn handle(&self, _me: ActorRef<Frame>, _: Frame, st: &mut FrameState) -> Res {
        st.n += 1;
        if st.n % 10 == 0 {
            st.preview.cast(PreviewMsg::Encode { frame: st.n })?;
        }
        if st.n % 30 == 0 {
            st.head.cast(HeadMsg::FrameInfo { fps: if st.n % 300 == 0 { 27.8 } else { 30.0 }, frame: st.n })?;
        }
        if st.n % 250 == 0 {
            ractor_debug::error(format!("VC0: CRC error in frame {}", st.n));
        }
        Ok(())
    }
}

#[derive(Debug)]
enum PreviewMsg {
    Encode { frame: u64 },
}

struct Preview;
impl Actor for Preview {
    type Msg = PreviewMsg;
    type State = u64;
    type Arguments = ();

    async fn pre_start(&self, _me: ActorRef<PreviewMsg>, _: ()) -> Res<u64> {
        Ok(0)
    }

    async fn handle(&self, _me: ActorRef<PreviewMsg>, msg: PreviewMsg, last: &mut u64) -> Res {
        let PreviewMsg::Encode { frame } = msg;
        sleep(Duration::from_millis(4)).await;
        *last = frame;
        Ok(())
    }
}

// ---------------------------------------------------------------- GPIO
#[derive(Debug)]
struct Poll;

struct Gpio;
impl Actor for Gpio {
    type Msg = Poll;
    type State = (ActorRef<HeadMsg>, u32);
    type Arguments = ActorRef<HeadMsg>;

    async fn pre_start(&self, me: ActorRef<Poll>, head: ActorRef<HeadMsg>) -> Res<Self::State> {
        me.start_timer(Duration::from_millis(250), || Poll);
        Ok((head, 0))
    }

    async fn handle(&self, _me: ActorRef<Poll>, _: Poll, (head, polls): &mut Self::State) -> Res {
        *polls += 1;
        if *polls % 14 == 0 {
            head.cast(HeadMsg::Trigger { line: 3 })?;
        }
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (mut secs, mut server) = (30u64, format!("127.0.0.1:{}", ractor_debug::wire::DEFAULT_PORT));
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match (a.as_str(), args.next()) {
            ("--secs", Some(v)) => secs = v.parse()?,
            ("--server", Some(v)) => server = v,
            _ => return Err("usage: vision_bench [--secs 30] [--server 127.0.0.1:5401]".into()),
        }
    }

    ractor_debug::init("Vision Studio", server.clone());
    println!("vision_bench: debug events go to {server}, running {secs} s");
    let (head, done) = Head::spawn_traced(Some("Vision Studio".into()), Head, ()).await?;

    // Stands in for NATS requests arriving from the UI.
    let health = head.clone();
    tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(5)).await;
            if ractor_debug::as_sender("NATS", || health.cast(HeadMsg::HealthCheck)).is_err() {
                return;
            }
        }
    });
    sleep(Duration::from_secs(secs)).await;
    ractor_debug::as_sender("NATS", || head.cast(HeadMsg::Shutdown))?;
    done.await?;

    if !ractor_debug::flush(Duration::from_secs(2)).await {
        eprintln!("vision_bench: the Debug Server is not reachable, events were not delivered");
    }
    for a in ractor_debug::actors() {
        println!("  {:<16} {:<9} handled {:>5}  errors {:>2}", a.alias, format!("{:?}", a.state), a.handled, a.errors);
    }
    Ok(())
}
