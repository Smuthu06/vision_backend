// A simulated Vision Studio bench made of ordinary Asio classes, for trying the debug screens.
// No hardware and no NATS: the I2C, frame and GPIO data are made up.
//
//   Vision Studio        owns the others; replaces the I2C object when it fails   (callbacks)
//   ├─ I2C               temperature poll, NACKs, and a stuck bus that fails it   (coroutines)
//   ├─ Frame Analysis    30 fps from a simulated driver callback, CRC errors      (callbacks)
//   │  └─ Preview        encodes every 10th frame, read from an Asio channel      (coroutine)
//   └─ GPIO              raises a trigger on a rising edge                        (timer)
//
//   vision_bench [--secs 30] [--server 127.0.0.1:5401]
#include <cmath>
#include <cstdio>
#include <iostream>

#include "asio_debug.hpp"
#if defined(ASIO_DEBUG_USE_BOOST)
#include <boost/asio/experimental/concurrent_channel.hpp>
#else
#include <asio/experimental/concurrent_channel.hpp>
#endif

namespace net = asio_debug::net;
using asio_debug::arg;
using asio_debug::error_code;
using net::awaitable;
using net::use_awaitable;
using namespace std::chrono_literals;
using Strand = net::strand<net::any_io_executor>;

static std::string hex(unsigned v) {
    char b[16];
    std::snprintf(b, sizeof b, "0x%02X", v);
    return b;
}

class Head;

// ---------------------------------------------------------------- I2C: coroutines
class I2c : public std::enable_shared_from_this<I2c> {
public:
    I2c(net::any_io_executor ex, Head& head, const asio_debug::actor* parent)
        : strand_(net::make_strand(ex)), poll_(strand_), head_(head), dbg(this, "I2C", parent) {}

    void start() { net::co_spawn(dbg.executor(strand_), poll(shared_from_this()), dbg.detached()); }
    void stop() {
        net::post(strand_, dbg.cast("Stop", [self = shared_from_this()] { self->stopped_ = true; self->poll_.cancel(); }));
    }
    void write(std::uint8_t slave, std::uint16_t reg, std::uint8_t value) {
        dbg.co_cast(strand_, "Write", do_write(shared_from_this(), slave, reg, value), arg("slave", slave), arg("reg", reg), arg("value", value));
    }
    awaitable<std::uint64_t> status() { return dbg.co_call(strand_, "Status", do_status(shared_from_this())); }

private:
    awaitable<void> poll(std::shared_ptr<I2c>);
    static awaitable<void> bus_time() {
        net::steady_timer t(co_await net::this_coro::executor, 1ms);
        co_await t.async_wait(use_awaitable);
    }
    static awaitable<void> do_write(std::shared_ptr<I2c>, unsigned slave, unsigned reg, unsigned value) {
        co_await bus_time();
        asio_debug::debug("write " + hex(slave) + "," + hex(reg) + "," + hex(value) + " ACK");
    }
    static awaitable<std::uint64_t> do_status(std::shared_ptr<I2c> self) { co_return self->reads_; }

    Strand strand_;
    net::steady_timer poll_;
    Head& head_;
    std::uint64_t reads_ = 0;
    bool stopped_ = false;

public:
    asio_debug::actor dbg;
};

// ---------------------------------------------------------------- Preview: reads a channel
class Preview {
public:
    struct Frame {
        asio_debug::sender from;
        std::uint64_t number;
    };
    Preview(net::any_io_executor ex, const asio_debug::actor* parent) : dbg_(this, "Preview", parent), frames_(ex, 4) {
        net::co_spawn(dbg_.executor(ex), run(), dbg_.detached());
    }
    void encode(std::uint64_t frame) {
        if (!frames_.try_send(error_code{}, Frame{asio_debug::sender::here(), frame})) dbg_.error("preview queue full");
    }
    void stop() { frames_.close(); }

private:
    awaitable<void> run() {
        for (;;) {
            auto [ec, f] = co_await frames_.async_receive(net::as_tuple(use_awaitable));
            if (ec) co_return;
            auto m = dbg_.handle(f.from, "Encode", arg("frame", f.number));
            net::steady_timer t(co_await net::this_coro::executor, 4ms);
            co_await t.async_wait(use_awaitable);
        }
    }
    asio_debug::actor dbg_;
    net::experimental::concurrent_channel<void(error_code, Frame)> frames_;
};

// ---------------------------------------------------------------- Frame Analysis: driver callbacks
class FrameAnalysis {
public:
    FrameAnalysis(net::any_io_executor ex, Head& head, const asio_debug::actor* parent)
        : strand_(net::make_strand(ex)), driver_(strand_), head_(head), dbg_(this, "Frame Analysis", parent), preview_(ex, &dbg_) {
        next();
    }
    void stop() {
        net::post(strand_, dbg_.cast("Stop", [this] { stopped_ = true; driver_.cancel(); preview_.stop(); }));
    }

private:
    void next() {
        driver_.expires_after(33ms);
        driver_.async_wait(dbg_.io("Frame", "FPGA", [this](error_code ec) {
            if (!ec && !stopped_) on_frame();
        }));
    }
    void on_frame();

    Strand strand_;
    net::steady_timer driver_; // stands in for the DMA interrupt
    Head& head_;
    std::uint64_t n_ = 0;
    bool stopped_ = false;
    asio_debug::actor dbg_;
    Preview preview_;
};

// ---------------------------------------------------------------- GPIO
class Gpio {
public:
    Gpio(net::any_io_executor ex, Head& head, const asio_debug::actor* parent)
        : strand_(net::make_strand(ex)), timer_(strand_), head_(head), dbg_(this, "GPIO", parent) {
        next();
    }
    void stop() {
        net::post(strand_, dbg_.cast("Stop", [this] { stopped_ = true; timer_.cancel(); }));
    }

private:
    void next() {
        timer_.expires_after(250ms);
        timer_.async_wait(dbg_.timer("Poll", [this](error_code ec) {
            if (!ec && !stopped_) on_poll();
        }));
    }
    void on_poll();

    Strand strand_;
    net::steady_timer timer_;
    Head& head_;
    std::uint32_t polls_ = 0;
    bool stopped_ = false;
    asio_debug::actor dbg_;
};

// ---------------------------------------------------------------- Vision Studio: owns the others
class Head {
public:
    explicit Head(net::any_io_executor ex)
        : ex_(ex), strand_(net::make_strand(ex)), timer_(strand_), dbg_(this, "Vision Studio"),
          i2c_(std::make_shared<I2c>(ex, *this, &dbg_)), frames_(ex, *this, &dbg_), gpio_(ex, *this, &dbg_) {
        i2c_->start();
        next_check();
    }

    void temperature(double t) {
        net::post(strand_, dbg_.cast("Temperature", [t] {
            if (t > 60) asio_debug::error("sensor over temperature");
        }, t));
    }
    void frame_info(double fps, std::uint64_t frame) {
        net::post(strand_, dbg_.cast("FrameInfo", [=] {
            if (fps < 29) asio_debug::debug("frame rate low at " + std::to_string(frame));
        }, arg("fps", fps), arg("frame", frame)));
    }
    void trigger(int line) {
        net::post(strand_, dbg_.cast("Trigger", [this] {
            asio_debug::debug("writing 0x0E");
            i2c_->write(0x90, 0x2E, 0x0E);
        }, arg("line", line)));
    }
    void i2c_failed(const I2c& who) {
        net::post(strand_, dbg_.from_child(who.dbg, "Failed", [this] {
            if (stopping_) return;
            i2c_ = std::make_shared<I2c>(ex_, *this, &dbg_);
            i2c_->start();
            asio_debug::debug("I2C restarted");
        }));
    }
    void start_recording(std::string file) {
        net::post(strand_, dbg_.call("StartRecording", [] {}, arg("file", file)));
    }
    void shutdown() {
        net::post(strand_, dbg_.cast("Shutdown", [this] {
            stopping_ = true;
            dbg_.stopping();
            timer_.cancel();
            i2c_->stop();
            frames_.stop();
            gpio_.stop();
        }));
    }

private:
    void next_check() {
        timer_.expires_after(2s);
        timer_.async_wait([this](error_code ec) {
            if (ec || stopping_) return;
            net::co_spawn(dbg_.executor(strand_), check(), dbg_.detached());
            next_check();
        });
    }
    awaitable<void> check() {
        auto m = dbg_.handle_tick("HealthCheck");
        const auto reads = co_await i2c_->status();
        asio_debug::debug("healthy, " + std::to_string(reads) + " I2C reads");
    }

    net::any_io_executor ex_;
    Strand strand_;
    net::steady_timer timer_;
    bool stopping_ = false;
    asio_debug::actor dbg_;
    std::shared_ptr<I2c> i2c_;
    FrameAnalysis frames_;
    Gpio gpio_;
};

awaitable<void> I2c::poll(std::shared_ptr<I2c>) {
    while (!stopped_) {
        poll_.expires_after(500ms);
        co_await poll_.async_wait(net::as_tuple(use_awaitable));
        if (stopped_) co_return;
        auto m = dbg.handle_tick("ReadTemperature");
        ++reads_;
        co_await bus_time();
        if (reads_ % 20 == 0) {
            dbg.failed("I2C bus stuck: SDA held low");
            head_.i2c_failed(*this);
            co_return;
        }
        if (reads_ % 9 == 0) asio_debug::error("read 0x80/0x0038: NACK from slave");
        else head_.temperature(41.0 + static_cast<double>(reads_ % 7) * 0.5);
    }
}

void FrameAnalysis::on_frame() {
    ++n_;
    if (n_ % 10 == 0) preview_.encode(n_);
    if (n_ % 30 == 0) head_.frame_info(n_ % 300 == 0 ? 27.8 : 30.0, n_);
    if (n_ % 250 == 0) asio_debug::error("VC0: CRC error in frame " + std::to_string(n_));
    next();
}

void Gpio::on_poll() {
    if (++polls_ % 14 == 0) head_.trigger(3);
    next();
}

int main(int argc, char** argv) {
    int secs = 30;
    std::string server = "127.0.0.1:5401";
    for (int i = 1; i + 1 < argc; i += 2) {
        const std::string a = argv[i];
        if (a == "--secs") secs = std::atoi(argv[i + 1]);
        else if (a == "--server") server = argv[i + 1];
    }
    asio_debug::init("Vision Studio (Asio)", server);
    std::cout << "running for " << secs << " s, sending to " << server << "\n";

    net::thread_pool pool(2);
    {
        Head head(pool.get_executor());
        for (int s = 0; s < secs; ++s) {
            std::this_thread::sleep_for(1s);
            if (s % 5 == 1) asio_debug::as_sender("NATS", [&] { head.start_recording("run_" + std::to_string(s) + ".mf4"); });
        }
        asio_debug::as_sender("NATS", [&] { head.shutdown(); });
        pool.join();
    }
    if (!asio_debug::flush(2s)) std::cout << "the Debug Server did not get everything (is it running?)\n";
}
