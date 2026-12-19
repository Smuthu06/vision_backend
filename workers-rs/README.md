# vs-workers: Workers-for-LabVIEW style workers in Rust

`vs-workers` brings the *Workers for LabVIEW* (Scarfe Controls) pattern to Rust. It is
meant for the Vision Studio backend:

- **Worker** is a message handling loop (MHL). It runs on its own thread, keeps its private data in
  the struct and has named cases (`Initialize`, your cases, `Exit`).
- **Priority message queue**: Low, Normal, High and Urgent. Messages in the same lane come out in order (FIFO).
- **Call-chain hierarchy**: a Worker launches sub-workers. On exit the sub-workers stop first, then the caller's Exit case runs.
- **Error Handler** runs after every case. It logs the error and then does what `on_error` returns:
  `Continue`, `Exit` or `PassToCaller`. `PassToCaller` sends `"Error from Sub-worker"`, which works like Worker Start Exiting.
- **Message pumps** (`ctx.start_pump`) and delayed messages (`ctx.enqueue_after`).

## Debugging, the Workers way

```
your app ── Debug Client (TCP 5401, JSON lines) ──▶ workers-debug-server ──▶ browser UI (http 5402)
```

| Workers for LabVIEW | vs-workers |
|---|---|
| Debug Client Loader.vi in the Launcher | `App::new("Vision Studio").with_debug_server("host:5401")` |
| Debug Server (separate exe, TCP server) | `workers-debug-server` (separate binary, TCP server) |
| Application Manager: Worker tree + status | **Application Manager** tab: tree, state, queue depth, handled, errors, last case, running time |
| Message Log columns | Time/Date, Enque Worker, Enque Case, Deque Worker, Deque Case, Priority, Message, **Count (sec)**, plus Dur (ms) and Queue |
| Error Handler.vi → red rows | every `Err` from a case gives a red **Error** row |
| Send Debugger Message.vi | `ctx.debug("text")` gives a blue **User** row |
| One log per Head Worker alias + IP | Same: an app is keyed `alias@ip`, and restarts keep adding to the same log |
| Live Logging to a delimited file | **Live Logging** button: CSV on the server; **Export CSV** downloads the whole log |

Other UI features: a text filter, Messages/Errors/User toggles, a column picker, Auto-scroll and Pause.
Clicking a Worker in the Application Manager opens the Message Log filtered to that Worker.

The Debug Client never slows the Workers down. Events go into a bounded buffer
(50 000 events). The client reconnects every second and sends the backlog when it reconnects.
Overflow is counted and shown in the Application Manager.
`WORKERS_DEBUG=host:port` overrides the address, and `WORKERS_DEBUG=off` disables it.

## Try it

```bash
cargo run --release --bin workers-debug-server            # then open http://127.0.0.1:5402
cargo run --release --example vision_bench -- --secs 60    # simulated bench: I2C, FM, GPIO workers
```

Server options: `--port 5401 --http 5402 --bind 0.0.0.0 --log-dir DIR --print --max-rows 200000`.
`--print` also writes every row to the console (headless benches).

## Writing a Worker

```rust
use std::time::Duration;
use vs_workers::*;

struct I2cWorker { reads: u64 }

impl Worker for I2cWorker {
    fn alias(&self) -> String { "I2C Worker".into() }

    fn initialize(&mut self, ctx: &mut Ctx) -> WResult {
        ctx.start_pump("Read Temperature", Duration::from_millis(500));
        Ok(())
    }

    fn handle(&mut self, ctx: &mut Ctx, mut msg: Message) -> WResult {
        match msg.case.as_str() {
            "Read Temperature" => {
                self.reads += 1;
                ctx.send_to_caller("Temperature", 41.5_f64)?;
                Ok(())
            }
            "Write Register" => {
                let (slave, reg, val): (u8, u16, u8) = msg.data()?;   // typed message data
                ctx.debug(format!("write 0x{slave:02X},0x{reg:04X},0x{val:02X}"));
                Ok(())
            }
            _ => Err(msg.unhandled()),                                  // default case → Error row
        }
    }

    fn on_error(&mut self, _ctx: &mut Ctx, e: &WorkerError) -> OnError {
        if e.code == 7002 { OnError::PassToCaller } else { OnError::Continue }
    }
}
```

The head (caller) launches it from its `initialize` with `ctx.launch(I2cWorker { reads: 0 })`. The returned
`WorkerHandle` can be cloned and used from any thread, NATS callbacks included:
`handle.send("Write Register", (0x90u8, 0x2Eu16, 0x0Eu8))`.

## Wire format (for other clients)

Each line is one JSON event. `type` is one of `hello`, `worker_started`, `worker_state`, `log` and `status`.
For example:

```json
{"type":"log","kind":"Error","epoch_ms":1797649821083,"count_sec":20.001451,"enq_worker":"I2C Worker","enq_case":"Read Temperature","deq_worker":"I2C Worker","deq_case":"Read Temperature","priority":"High","message":"Error 7002: I2C bus stuck: SDA held low"}
```

A C++ `vs_capture.exe` (or anything else) can therefore send to the same Debug Server.

## Not (yet) like Workers for LabVIEW

- The Debug Server cannot open a Worker's case code (there is no LabVIEW block diagram to jump to).
- The Debug Server is read-only and does not send commands to the app.
- Workers are OS threads, not async tasks, to match LabVIEW's parallel loops and the backend's DMA threads.
