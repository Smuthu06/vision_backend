// Plain handlers (C++17): who sent what, data, errors, state, and that Asio's own rules still hold.
#include "check.hpp"

using asio_debug::actor;
using asio_debug::arg;

struct Widget {};
enum class Level : std::uint8_t { low = 3 };

struct Node {
    explicit Node(std::string name, const actor* parent = nullptr) : dbg(this, std::move(name), parent) {}
    actor dbg;
};

void preview() {
    using asio_debug::detail::describe;
    const std::uint8_t reg = 0x90;
    CHECK_EQ(describe(), "");
    CHECK_EQ(describe(arg("slave", reg), arg("ok", true)), "{ slave: 144, ok: true }");
    CHECK_EQ(describe(41.5, "gain", std::string("x"), 'c', Level::low, 250ms), "41.5, \"gain\", \"x\", 'c', 3, 250 ms");
    CHECK_EQ(describe(std::vector<std::uint8_t>{1, 2, 3}, std::optional<int>{}, Widget{}), "[1, 2, 3], none, <Widget>");
    const std::vector<std::uint8_t> frame(50'000'000, 7);
    const auto t = std::chrono::steady_clock::now();
    const std::string cut = describe(frame);
    CHECK(std::chrono::steady_clock::now() - t < 100ms);
    CHECK(cut.size() == 200 + 3); // 200 characters and an ellipsis
    std::string deg;
    for (int i = 0; i < 500; ++i) deg += "°";
    CHECK(describe(deg).size() == 1 + 199 * 2 + 3);

    asio_debug::detail::json j;
    j.str("k", "a\"\\\n\xB0 °");
    CHECK_EQ(j.s, "\"k\":\"a\\\"\\\\\\u000a\xEF\xBF\xBD °\"");
    asio_debug::detail::json n;
    n.num("v", -0.0125);
    CHECK_EQ(n.s, "\"v\":-0.012500");
}

void senders() {
    net::io_context io;
    auto strand = net::make_strand(io);
    Node head("Head"), i2c("I2C", &head.dbg);
    int ran = 0;

    asio_debug::as_sender("NATS", [&] {
        net::post(io, head.dbg.cast("Start", [&] {
            asio_debug::debug("starting");
            net::post(strand, i2c.dbg.call("Write", [&] {
                ++ran;
                CHECK(strand.running_in_this_thread());
                asio_debug::error("NACK");
            }, arg("reg", 46)));
        }));
    });
    net::post(io, [&] { net::post(strand, i2c.dbg.cast("Plain", [&] { ++ran; })); });
    io.run();

    CHECK(ran == 2);
    CHECK_EQ(join(rows("Head")), "#Start: starting | NATS> -> Start()");
    CHECK_EQ(join(rows("I2C")), "!Write: NACK | Head>Start -> Write({ reg: 46 }) | External> -> Plain()");
    CHECK(info("I2C").errors == 1 && info("I2C").handled == 2);
    CHECK(info("I2C").parent == info("Head").id);
    CHECK_EQ(info("I2C").actor_type, "Node");
    for (const auto& e : asio_debug::events())
        if (e.log.deq_case == "Write" && e.log.kind == asio_debug::kind::Message) {
            CHECK(e.log.via == asio_debug::via::Call);
            CHECK(e.log.wait_ms && *e.log.wait_ms >= 0 && e.log.duration_ms);
        }
}

void completions() {
    net::io_context io;
    Node n("Timers");
    net::steady_timer t(io);
    t.expires_after(1ms);
    t.async_wait(n.dbg.timer("Tick", [](error_code) {}));
    io.run();
    io.restart();
    t.expires_after(1h);
    t.async_wait(n.dbg.timer("Tick", [](error_code ec) { CHECK(ec == net::error::operation_aborted); }));
    t.cancel();
    io.run();
    io.restart();

    // A closed port: the error reaches the handler and the log.
    net::ip::tcp::socket s(io);
    net::ip::tcp::endpoint ep;
    {
        net::ip::tcp::acceptor a(io, {net::ip::address_v4::loopback(), 0});
        ep = a.local_endpoint();
    }
    error_code got;
    s.async_connect(ep, n.dbg.io("Connected", "Camera", [&](error_code ec) { got = ec; }));
    io.run();
    CHECK(got);
    CHECK_EQ(join(rows("Timers")), "Timers (timer)> -> Tick() | Timers (timer)> -> Tick() [" +
                                       error_code(net::error::operation_aborted).message() +
                                       "] | Camera> -> Connected() | !Connected: " + got.message());
}

void handler_rules() {
    net::io_context io;
    auto strand = net::make_strand(io);
    Node n("Rules");

    // The executor bound to the inner handler is used, and a move-only handler works.
    net::steady_timer t(io);
    bool on_strand = false;
    auto bound = net::bind_executor(strand, [&, p = std::make_unique<int>(1)](error_code) { on_strand = strand.running_in_this_thread(); });
    t.expires_after(0ms);
    t.async_wait(n.dbg.timer("Bound", std::move(bound)));
    io.run();
    io.restart();
    CHECK(on_strand);

    // Cancellation slots go through.
    net::cancellation_signal sig;
    error_code got;
    t.expires_after(1h);
    t.async_wait(n.dbg.timer("Slot", net::bind_cancellation_slot(sig.slot(), [&](error_code ec) { got = ec; })));
    sig.emit(net::cancellation_type::all);
    io.run();
    io.restart();
    CHECK(got == net::error::operation_aborted);

    // An exception still comes out of run(), and the thread is left clean.
    net::post(io, n.dbg.cast("Boom", [] { throw std::runtime_error("bus stuck"); }));
    bool thrown = false;
    try {
        io.run();
    } catch (const std::runtime_error&) {
        thrown = true;
    }
    CHECK(thrown);
    CHECK(asio_debug::detail::current() == nullptr);
    const auto r = rows("Rules");
    CHECK_EQ(r[r.size() - 2], "External> -> Boom()");
    CHECK_EQ(r.back(), "!Boom: exception: bus stuck");

    // dispatch() nests: afterwards the outer case is current again.
    io.restart();
    net::post(io, n.dbg.cast("Outer", [&] {
        net::dispatch(io, n.dbg.cast("Inner", [] {}));
        asio_debug::debug("back");
    }));
    io.run();
    CHECK_EQ(join({rows("Rules").end()[-3], rows("Rules").end()[-2]}), "Rules>Outer -> Inner() | #Outer: back");

    {
        net::io_context gone;
        net::post(gone, n.dbg.cast("Lost", [] {}));
    }
    CHECK_EQ(rows("Rules").back(), "External> -> Lost() [never handled]");
}

void states() {
    std::uint64_t head_id;
    {
        Node head("Boss");
        head_id = info("Boss").id;
        auto child = std::make_unique<Node>("Kid", &head.dbg);
        child->dbg.failed("bus stuck");
        CHECK(info("Kid").state == asio_debug::state::Failed);
        net::io_context io;
        net::post(io, head.dbg.from_child(child->dbg, "Failed", [&] { child = std::make_unique<Node>("Kid", &head.dbg); }));
        io.run();
        CHECK(info("Kid").state == asio_debug::state::Running && info("Kid").parent == head_id);
        CHECK_EQ(join(rows("Boss")), "Kid> -> Failed()");
        head.dbg.stopping();
    }
    std::string s;
    for (const auto& e : asio_debug::events())
        if (e.what == asio_debug::event::type::state && e.actor.alias == "Boss") s += std::string(asio_debug::detail::name(e.actor.state)) + " ";
    CHECK_EQ(s, "Running Stopping Stopped ");
    CHECK(info("Kid").state == asio_debug::state::Stopped);
}

void many_threads() {
    net::thread_pool pool(4);
    Node a("A"), b("B");
    std::atomic<int> n{0};
    for (int i = 0; i < 5000; ++i)
        net::post(pool, a.dbg.cast("Go", [&, i] { net::post(pool, b.dbg.cast("Work", [&] { ++n; }, i)); }));
    pool.join();
    CHECK(n == 5000);
    CHECK(info("A").handled == 5000 && info("B").handled == 5000);
    for (const auto& r : rows("B")) CHECK(r.rfind("A>Go -> Work(", 0) == 0);
}

int main() {
    CHECK(asio_debug::init_memory());
    CHECK(!asio_debug::init_memory());
    preview();
    senders();
    completions();
    handler_rules();
    states();
    many_threads();
    std::puts("ok");
}
