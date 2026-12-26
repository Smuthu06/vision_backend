// Coroutines: the current case has to survive co_await, thread changes and other coroutines.
#include "check.hpp"
#if defined(ASIO_DEBUG_USE_BOOST)
#include <boost/asio/experimental/channel.hpp>
#else
#include <asio/experimental/channel.hpp>
#endif

using asio_debug::actor;
using net::awaitable;
using net::use_awaitable;
using Strand = net::strand<net::any_io_executor>;

awaitable<void> nap(std::chrono::milliseconds d) {
    net::steady_timer t(co_await net::this_coro::executor, d);
    co_await t.async_wait(use_awaitable);
}

struct I2c {
    I2c(net::any_io_executor ex, const actor* parent) : strand(net::make_strand(ex)), dbg(this, "I2C", parent) {}
    awaitable<int> status() {
        CHECK(strand.running_in_this_thread());
        co_await nap(5ms);
        asio_debug::debug("reads: 7");
        co_return 7;
    }
    awaitable<void> bad() {
        co_await nap(1ms);
        throw std::runtime_error("SDA held low");
    }
    Strand strand;
    actor dbg;
};

struct Head {
    explicit Head(net::any_io_executor ex) : strand(net::make_strand(ex)), dbg(this, "Head"), i2c(ex, &dbg) {}
    awaitable<void> run() {
        for (int i = 0; i < 20; ++i) {
            co_await nap(1ms);
            auto m = dbg.handle_tick("Health", i);
            CHECK(strand.running_in_this_thread());
            const int n = co_await i2c.dbg.co_call(i2c.strand, "Status", i2c.status());
            CHECK(n == 7);
            CHECK(strand.running_in_this_thread());
            asio_debug::debug("healthy");
        }
        try {
            co_await i2c.dbg.co_call(i2c.strand, "Bad", i2c.bad(), asio_debug::arg("reg", 1));
            CHECK(false);
        } catch (const std::runtime_error&) {
        }
        asio_debug::debug("between cases");
        i2c.dbg.co_cast(i2c.strand, "Later", i2c.bad());
        throw std::runtime_error("head gave up");
    }
    Strand strand;
    actor dbg;
    I2c i2c;
};

void calls() {
    net::thread_pool pool(4);
    {
        Head h(pool.get_executor());
        net::co_spawn(h.dbg.executor(h.strand), h.run(), h.dbg.detached());
        pool.join();
    }
    const auto head = rows("Head"), i2c = rows("I2C");
    CHECK(head.size() == 20 * 2 + 2);
    CHECK_EQ(head[0], "#Health: healthy");
    CHECK_EQ(head[1], "Head (timer)> -> Health(0)");
    CHECK_EQ(head[40], "#: between cases");
    CHECK_EQ(head[41], "!: exception: head gave up");
    CHECK(i2c.size() == 20 * 2 + 4);
    CHECK_EQ(i2c[38], "#Status: reads: 7");
    CHECK_EQ(i2c[39], "Head>Health -> Status()");
    CHECK_EQ(i2c[40], "Head> -> Bad({ reg: 1 })");
    CHECK_EQ(i2c[41], "!Bad: exception: SDA held low");
    CHECK_EQ(i2c[42], "Head> -> Later()");
    CHECK_EQ(i2c[43], "!Later: exception: SDA held low");
}

// A plain coroutine calls a traced one: the callee's case must not stick to the caller.
void untraced_caller() {
    net::io_context io;
    actor dbg{&io, "Callee"};
    net::co_spawn(io, [&]() -> awaitable<void> {
        co_await dbg.co_call(io.get_executor(), "Work", nap(1ms));
        dbg.debug("after");
        co_return;
    }, net::detached);
    io.run();
    CHECK_EQ(join(rows("Callee")), "External> -> Work() | #: after");
}

// Messages through an Asio channel keep their sender.
void channel() {
    net::io_context io;
    struct Msg {
        asio_debug::sender from;
        int value;
    };
    net::experimental::channel<void(error_code, Msg)> ch(io, 8);
    actor p{&io, "Producer"}, c{&io, "Consumer"};
    net::co_spawn(c.executor(io.get_executor()), [&]() -> awaitable<void> {
        for (int i = 0; i < 2; ++i) {
            Msg msg = co_await ch.async_receive(use_awaitable);
            auto m = c.handle(msg.from, "Value", msg.value);
        }
    }, c.detached());
    net::post(io, p.cast("Make", [&] {
        ch.try_send(error_code{}, Msg{asio_debug::sender::here(), 1});
        ch.try_send(error_code{}, Msg{asio_debug::sender::here(), 2});
    }));
    io.run();
    CHECK_EQ(join(rows("Consumer")), "Producer>Make -> Value(1) | Producer>Make -> Value(2)");
}

// Two coroutines of one actor take turns while both are inside a case.
void interleaved() {
    net::io_context io;
    actor d{&io, "Two"};
    auto loop = [&](const char* name, std::chrono::milliseconds t) -> awaitable<void> {
        for (int i = 0; i < 10; ++i) {
            auto m = d.handle_tick(name);
            co_await nap(t);
            asio_debug::debug(name);
        }
    };
    net::co_spawn(d.executor(io.get_executor()), loop("X", 1ms), d.detached());
    net::co_spawn(d.executor(io.get_executor()), loop("Y", 2ms), d.detached());
    io.run();
    int notes = 0;
    for (const auto& e : asio_debug::events())
        if (e.log.kind == asio_debug::kind::User && e.log.deq_actor == "Two") {
            ++notes;
            CHECK(e.log.message == e.log.deq_case);
        }
    CHECK(notes == 20);
}

// The io_context goes away while coroutines wait inside a case.
void torn_down() {
    actor d{&d, "Torn"};
    {
        net::io_context io;
        net::co_spawn(d.executor(io.get_executor()), [&]() -> awaitable<void> {
            auto m = d.handle_tick("Wait");
            co_await nap(1h);
        }, d.detached());
        d.co_cast(io.get_executor(), "Long", nap(1h));
        io.run_for(20ms);
        CHECK(info("Torn").busy_ms);
        CHECK_EQ(info("Torn").last_case, "Wait");
    }
    auto r = rows("Torn");
    std::sort(r.begin(), r.end());
    CHECK_EQ(join(r), "External> -> Long() [destroyed while running] | Torn (timer)> -> Wait() [destroyed while running]");
    CHECK(!info("Torn").busy_ms);
}

int main() {
    CHECK(asio_debug::init_memory());
    calls();
    untraced_caller();
    channel();
    interleaved();
    torn_down();
    CHECK(asio_debug::detail::current() == nullptr);
    std::puts("ok");
}
