#![allow(clippy::manual_is_multiple_of)]
//! A simulated Vision Studio bench built from Workers, for trying the Debug Server.
//!
//! ```text
//! cargo run --release --bin workers-debug-server        # terminal 1, then open http://127.0.0.1:5402
//! cargo run --release --example vision_bench -- --secs 60   # terminal 2
//! ```
//!
//! Hierarchy:
//! ```text
//! Vision Studio (head)
//! ├─ I2C Worker            polls sensor temperature, NACKs now and then, bus-stuck fault passed up
//! ├─ FM Worker             frame analysis at 30 fps, frame info to the head every 30 frames
//! │  └─ Preview Encoder    "encodes" a preview every 10 frames
//! └─ GPIO Worker           polls inputs, raises a High-priority Trigger on an edge
//! ```

use std::time::Duration;

use vs_workers::*;

// ----------------------------------------------------------------------------------------------
struct Head {
    secs: u64,
    i2c: Option<WorkerHandle>,
    frames: u64,
    triggers: u64,
}

impl Worker for Head {
    fn alias(&self) -> String {
        "Vision Studio".into()
    }
    fn initialize(&mut self, ctx: &mut Ctx) -> WResult {
        self.i2c = Some(ctx.launch(I2cWorker { channel: "CH0".into(), reads: 0, temp: 41.0 }));
        ctx.launch(FmWorker { channel: "CH0".into(), frame: 0, preview: None });
        ctx.launch(GpioWorker { level: false, polls: 0 });
        ctx.enqueue_after(Duration::from_secs(self.secs), "Shutdown", ());
        ctx.debug(format!("bench started, runs for {} s", self.secs));
        Ok(())
    }
    fn handle(&mut self, ctx: &mut Ctx, mut msg: Message) -> WResult {
        match msg.case.as_str() {
            "Frame Info" => {
                let (fps, counter): (f64, u64) = msg.data()?;
                self.frames = counter;
                if fps < 29.0 {
                    ctx.debug(format!("CH0 frame rate low: {fps:.2} fps"));
                }
                Ok(())
            }
            "Temperature" => {
                let t: f64 = msg.data()?;
                if t > 60.0 {
                    return Err(WorkerError::with_code(6100, format!("CH0 sensor over temperature: {t:.1} °C (max 60.0)")));
                }
                Ok(())
            }
            "Trigger" => {
                self.triggers += 1;
                // An I2C write in response, sent with High priority so it jumps the poll queue.
                if let Some(i2c) = &self.i2c {
                    ctx.send_prio(i2c, "Write Register", (0x90u8, 0x2Eu16, 0x0Eu8), Priority::High)?;
                }
                Ok(())
            }
            ERROR_FROM_SUB_WORKER => {
                let e: WorkerError = msg.data()?;
                ctx.debug(format!("sub-worker reported \"{}\", re-initialising I2C", e.message));
                if let Some(i2c) = &self.i2c {
                    ctx.send(i2c, "Reinitialize", ())?;
                }
                Ok(())
            }
            "Shutdown" => {
                ctx.debug(format!("shutting down: {} frames, {} triggers", self.frames, self.triggers));
                ctx.start_exiting();
                Ok(())
            }
            _ => Err(msg.unhandled()),
        }
    }
}

// ----------------------------------------------------------------------------------------------
struct I2cWorker {
    channel: String,
    reads: u64,
    temp: f64,
}

impl Worker for I2cWorker {
    fn alias(&self) -> String {
        "I2C Worker".into()
    }
    fn initialize(&mut self, ctx: &mut Ctx) -> WResult {
        ctx.debug(format!("{}: deserializer init file sent (42 writes)", self.channel));
        ctx.start_pump("Read Temperature", Duration::from_millis(500));
        Ok(())
    }
    fn handle(&mut self, ctx: &mut Ctx, mut msg: Message) -> WResult {
        match msg.case.as_str() {
            "Read Temperature" => {
                self.reads += 1;
                std::thread::sleep(Duration::from_micros(800)); // the bus transaction
                if self.reads % 9 == 0 {
                    return Err(WorkerError::with_code(7001, "I2C read 0x80/0x0038: NACK from slave"));
                }
                if self.reads % 40 == 0 {
                    return Err(WorkerError::with_code(7002, "I2C bus stuck: SDA held low"));
                }
                self.temp += ((self.reads * 7919) % 11) as f64 / 10.0 - 0.45;
                ctx.send_to_caller("Temperature", (self.temp * 10.0).round() / 10.0)?;
                Ok(())
            }
            "Write Register" => {
                let (slave, reg, val): (u8, u16, u8) = msg.data()?;
                std::thread::sleep(Duration::from_micros(400));
                ctx.debug(format!("write 0x{slave:02X},0x{reg:04X},0x{val:02X} ACK"));
                Ok(())
            }
            "Reinitialize" => {
                std::thread::sleep(Duration::from_millis(20));
                self.temp = 41.0;
                Ok(())
            }
            _ => Err(msg.unhandled()),
        }
    }
    fn on_error(&mut self, _ctx: &mut Ctx, err: &WorkerError) -> OnError {
        // NACKs are retried by the next poll; a stuck bus goes up to the caller.
        if err.code == 7002 {
            OnError::PassToCaller
        } else {
            OnError::Continue
        }
    }
}

// ----------------------------------------------------------------------------------------------
struct FmWorker {
    channel: String,
    frame: u64,
    preview: Option<WorkerHandle>,
}

impl Worker for FmWorker {
    fn alias(&self) -> String {
        "FM Worker".into()
    }
    fn initialize(&mut self, ctx: &mut Ctx) -> WResult {
        self.preview = Some(ctx.launch(PreviewEncoder { encoded: 0 }));
        ctx.start_pump("Acquire Frame", Duration::from_millis(33));
        Ok(())
    }
    fn handle(&mut self, ctx: &mut Ctx, msg: Message) -> WResult {
        match msg.case.as_str() {
            "Acquire Frame" => {
                self.frame += 1;
                std::thread::sleep(Duration::from_micros(300));
                if self.frame % 10 == 0 {
                    if let Some(p) = &self.preview {
                        ctx.send(p, "Encode", self.frame)?;
                    }
                }
                if self.frame % 30 == 0 {
                    let fps = if self.frame % 300 == 0 { 27.8 } else { 30.0 };
                    ctx.send_to_caller("Frame Info", (fps, self.frame))?;
                }
                if self.frame % 450 == 0 {
                    return Err(WorkerError::with_code(
                        8010,
                        format!("{} VC0: CRC error in frame {}", self.channel, self.frame),
                    ));
                }
                Ok(())
            }
            _ => Err(msg.unhandled()),
        }
    }
}

struct PreviewEncoder {
    encoded: u64,
}

impl Worker for PreviewEncoder {
    fn alias(&self) -> String {
        "Preview Encoder".into()
    }
    fn handle(&mut self, _ctx: &mut Ctx, mut msg: Message) -> WResult {
        match msg.case.as_str() {
            "Encode" => {
                let _frame: u64 = msg.data()?;
                std::thread::sleep(Duration::from_millis(4));
                self.encoded += 1;
                Ok(())
            }
            _ => Err(msg.unhandled()),
        }
    }
}

// ----------------------------------------------------------------------------------------------
struct GpioWorker {
    level: bool,
    polls: u64,
}

impl Worker for GpioWorker {
    fn alias(&self) -> String {
        "GPIO Worker".into()
    }
    fn initialize(&mut self, ctx: &mut Ctx) -> WResult {
        ctx.start_pump("Poll Inputs", Duration::from_millis(250));
        Ok(())
    }
    fn handle(&mut self, ctx: &mut Ctx, msg: Message) -> WResult {
        match msg.case.as_str() {
            "Poll Inputs" => {
                self.polls += 1;
                let level = (self.polls / 12) % 2 == 1;
                if level != self.level {
                    self.level = level;
                    if level {
                        ctx.debug("rising edge on line 3");
                        if let Some(c) = ctx.caller() {
                            ctx.send_prio(c, "Trigger", 3u8, Priority::High)?;
                        }
                    }
                }
                Ok(())
            }
            _ => Err(msg.unhandled()),
        }
    }
}

fn main() {
    let mut secs = 30;
    let mut server = format!("127.0.0.1:{}", vs_workers::debug::DEFAULT_PORT);
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--secs" => secs = args.next().and_then(|v| v.parse().ok()).unwrap_or(secs),
            "--server" => server = args.next().unwrap_or(server),
            _ => {}
        }
    }
    let app = App::new("Vision Studio").with_debug_server(server.clone());
    println!("vision_bench: debug events -> {server}, running {secs} s");
    app.launch(Head { secs, i2c: None, frames: 0, triggers: 0 }).wait();
    if !app.flush(Duration::from_secs(2)) {
        eprintln!("vision_bench: Debug Server not reachable, debug events not delivered");
    }
    for w in app.workers() {
        println!("  {:<16} handled {:>6}  errors {:>3}  {:?}", w.alias, w.handled, w.errors, w.state);
    }
}
