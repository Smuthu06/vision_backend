# ractor-debug

Workers-for-LabVIEW style debugging for [ractor](https://github.com/slawlor/ractor) actors: a live actor tree,
a message log, a UML sequence diagram and state transitions, in a browser.

```
your app (ractor actors) ── TCP 5401, JSON lines ──▶ ractor-debug-server ──▶ browser, http 5402
```

## Try it

```bash
cargo run --release --bin ractor-debug-server             # then open http://127.0.0.1:5402
cargo run --release --example vision_bench -- --secs 60   # in a second terminal; simulated, no hardware
```

## Use it in your app

Actors stay ordinary ractor actors. Three changes:

```rust
use ractor_debug::SpawnTraced;

#[derive(Debug)]                                             // 1. messages are Debug
enum I2cMsg { Write { slave: u8, reg: u16, value: u8 }, Status(RpcReplyPort<u64>) }

ractor_debug::init("Vision Studio", "127.0.0.1:5401");       // 2. once, after your own tracing setup

let (i2c, join) = I2c::spawn_linked_traced(                  // 3. instead of Actor::spawn_linked
    Some("I2C".into()), I2c, args, me.get_cell()).await?;
```

`cast`, `call!`, supervision, the registry and `ActorRef`s work as before. `RACTOR_DEBUG=host:port` overrides the
address and `RACTOR_DEBUG=off` turns debugging off; traced actors then just pass everything through.

| Optional | What it adds |
|---|---|
| `ractor_debug::debug("text")` | A blue note under the running actor and case |
| `ractor_debug::error("text")` | A red error row, **without** failing the actor |
| `actor.cast_timed(msg)` | `cast` that also records how long the message waited in the mailbox |
| `actor.start_timer(period, \|\| Msg::Tick)` | `send_interval` whose ticks show as that actor's timer |
| `ractor_debug::as_sender("NATS", \|\| actor.cast(msg))` | Names a sender that is not an actor |
| `ractor_debug::flush(timeout).await` | Sends what is left before the program ends |

## Screens

- **Application Manager:** the supervision tree with state, messages handled, errors, last case, and how long a case
  that is still running has been busy (finds stuck handlers).
- **Hierarchy:** the same tree as a UML class-style diagram. Each box has the actor's name and Rust type, its live values,
  and the messages it has handled so far. A filled diamond joins a parent to the actors it supervises. Restarts share one
  box. Click a box title for its message flow, Shift+click for its state transitions.
  **Message flow** adds an arrow per direction between actors, with message names and counts, and a moving dot for each new
  message (red if handling it logged an error). Dots appear about half a second after the message was handled, and a busy
  path shows at most 8 at a time; the counts are always complete for the loaded log. Timer ticks are not drawn.
- **Message Log:** Time, Enque Actor/Case, Deque Actor/Case, Via, Message, Data, Dur, Wait, Count. Filter, column
  picker, Pause, Live Logging to CSV, Export CSV.
- **Message Flow › Sequence diagram:** a lifeline per actor and an arrow per message. Blue = cast, purple = call,
  dashed amber = supervision event, dashed grey = lifecycle callback. A restarted actor continues in the same column.
- **Message Flow › State transitions:** lifecycle state machine (Starting, Running, Stopping, Stopped, Failed, Killed),
  a timeline of all actors, and which case followed which.

## Good to know

- **An `Err` or a panic ends the actor.** That is ractor's rule; it shows as Failed, and the supervisor gets
  `ActorFailed`. Use `ractor_debug::error` for errors the actor should survive.
- **Children of a stopping actor are killed by ractor**, without `post_stop`. Call `stop_children_and_wait` first if they
  need to clean up.
- **A sender shows as "External"** when the message comes from outside a traced actor: `main`, a callback, a
  `tokio::spawn`ed task, or ractor's own `send_interval` / `send_after`.
- **Not shown:** messages an actor never got to handle, mailbox length (ractor does not expose it), the reply of a `call`
  as an arrow of its own, and who asked an actor to stop.
- **`cast` has no send time**, so its row shows when handling began. Use `cast_timed` for the send time.
- **Message contents are cut to 200 characters**, and formatting stops early, so a message holding a frame is cheap to log.
- **The server has no login** and listens on this computer only. `--bind 0.0.0.0` opens it, with all message contents, to
  the network.
- **Subscribers:** sender tracking uses `tracing`. If your app sets up a subscriber, do that before `init`; it must be
  based on `tracing_subscriber`, which `fmt()` is.
- If something in your build turns on ractor's `async-trait` feature, turn on this crate's `async-trait` feature too.

Server options: `--port 5401 --http 5402 --bind 127.0.0.1 --log-dir DIR --print --max-rows 200000`.
