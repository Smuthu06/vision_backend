# asio-debug

Workers-for-LabVIEW style debugging for C++ [Asio](https://think-async.com/Asio/) programs: a live object tree, a UML
hierarchy, a message log, a sequence diagram and state changes, in a browser. It is the C++ counterpart of
[`ractor-debug`](../ractor-debug) and uses the same Debug Server.

```
your app (Asio) ── TCP 5401, JSON lines ──▶ ractor-debug-server ──▶ browser, http 5402
```

One header, `include/asio_debug.hpp`. C++17; the coroutine parts need C++20. Standalone Asio, or Boost.Asio with
`ASIO_DEBUG_USE_BOOST` defined.

## Try it

```bash
cd ractor-debug && cargo run --release --bin ractor-debug-server    # then open http://127.0.0.1:5402
cd asio-debug   && cmake -B build && cmake --build build            # in a second terminal
build/vision_bench --secs 60                                        # simulated, no hardware
```

Add `-DASIO_INCLUDE_DIR=/path/to/asio/include` if the compiler does not find `asio.hpp`, or
`-DASIO_DEBUG_USE_BOOST=ON` for Boost. In your own CMake project: `add_subdirectory(asio-debug)` and link
`asio_debug::asio_debug`.

## Use it in your app

Asio has no actors, so there is no framework to adopt here. A class that handles messages owns an `asio_debug::actor`,
and wraps the handlers it gives to Asio. Strands, timers, sockets and `co_spawn` stay as they are.

```cpp
#include "asio_debug.hpp"

class I2c {
public:
    I2c(asio::any_io_executor ex, const asio_debug::actor* parent)
        : strand_(asio::make_strand(ex)), timer_(strand_), dbg_(this, "I2C", parent) {}      // 1. one per object

    void write(int reg, int value) {
        asio::post(strand_, dbg_.cast("Write", [this, reg, value] { /* .. */ },              // 2. wrap the handler
                                      asio_debug::arg("reg", reg), asio_debug::arg("value", value)));
    }
    void poll() {
        timer_.expires_after(std::chrono::milliseconds(500));
        timer_.async_wait(dbg_.timer("ReadTemperature", [this](asio::error_code ec) { if (!ec) poll(); }));
    }
private:
    asio::strand<asio::any_io_executor> strand_;
    asio::steady_timer timer_;
    asio_debug::actor dbg_;
};

int main() {
    asio_debug::init("Vision Studio", "127.0.0.1:5401");                                     // 3. once, before the objects
    // ...
    asio_debug::flush(std::chrono::seconds(2));                                              // before the program ends
}
```

The sender (object and case) is found by itself: it is whatever traced handler is running when `cast` is called.
`ASIO_DEBUG=host:port` overrides the address and `ASIO_DEBUG=off` turns debugging off; the wrapped handlers then just run.

### Handlers

| Wrap with | Shows as |
|---|---|
| `dbg.cast("Case", handler, data...)` | A message from the running object (blue) |
| `dbg.call("Case", handler, data...)` | A request (purple) |
| `dbg.timer("Case", handler)` | A tick of the object's own timer |
| `dbg.io("Case", "FPGA", handler)` | A message from something outside: a device, a socket, NATS |
| `dbg.from_child(child, "Failed", handler)` | A supervision event (amber) |

### Coroutines

| Write | For |
|---|---|
| `co_spawn(dbg.executor(strand), run(), dbg.detached())` | A long-running loop. `detached()` logs an exception that ends it; Asio's own `detached` loses it |
| `auto m = dbg.handle_tick("Poll");` | One message inside that loop, until the end of the scope |
| `auto m = dbg.handle(msg.from, "Encode", data...);` | The same for a message from a channel. The sender puts `asio_debug::sender::here()` in the message |
| `n = co_await i2c.dbg.co_call(i2c.strand, "Status", i2c.status());` | Run a coroutine of another object as one message and wait for the result |
| `i2c.dbg.co_cast(i2c.strand, "Write", i2c.write(..));` | The same without waiting. An exception is logged |

### Notes, errors, state

| Write | For |
|---|---|
| `asio_debug::debug("text")` | A blue note under the running object and case |
| `asio_debug::error("text")` | A red error row |
| `dbg.failed("reason")` | State Failed. Create a new object with the same name to continue on the same lifeline |
| `dbg.stopping()`, `dbg.stopped()` | Those states. Destroying the `actor` reports Stopped |
| `actor(this, "I2C", parent, asio_debug::starting)`, then `dbg.running()` | A slow start-up |
| `asio_debug::as_sender("NATS", [&] { obj.start(); })` | Names the sender for a callback outside any object |

Logged by itself: an exception that leaves a handler (it still leaves `io_context::run()`), an `error_code` given to a
handler (a cancelled operation and end-of-file are shown, but not as errors), and a message whose handler was destroyed
before it ran.

## Good to know

- **Only wrapped handlers show.** A sender shows as "External" when the message comes from `main` or a plain handler.
- **`handle` and `handle_tick` need the coroutine on `dbg.executor(..)`**, or its messages show as "External".
- **`a() && b()`** runs both branches in one context. If both have a case open, notes go to the one that opened last.
- **Wait** is the time from `cast` to the start of the handler, so it shows a busy strand or thread pool. For `timer` and
  `io` it is empty.
- **Failed is something you report.** An exception in Asio does not end an object, so it only counts as an error.
- **Killed** exists for ractor only.
- **Data is formatted when the message is sent**, and only if debugging is on. It is cut to 200 characters, and formatting
  a container stops there, so passing a whole frame is cheap. Types need `operator<<`; otherwise the type name shows.
- **Cost:** about 0.6 µs per message with one argument while debugging (measured on Linux, GCC 13, `-O2`).
- **Never blocks a handler.** Events wait in a buffer of 50 000; when it is full, new ones are dropped and counted.
- **The server has no login** and listens on this computer only, unless started with `--bind`.

Tested on Linux with GCC 13 and Clang 18, Asio 1.28 and 1.40, Boost 1.83, and the address, undefined-behaviour and thread
sanitizers. The Windows code paths are written but have not been compiled with MSVC yet.
