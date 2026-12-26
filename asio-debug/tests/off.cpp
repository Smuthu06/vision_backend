// ASIO_DEBUG=off: everything runs as if it were not wrapped.
#include "check.hpp"

int main() {
#if defined(_WIN32)
    _putenv_s("ASIO_DEBUG", "off");
#else
    setenv("ASIO_DEBUG", "off", 1);
#endif
    CHECK(!asio_debug::init("off"));
    net::io_context io;
    asio_debug::actor a{&io, "A"}, b{&io, "B", &a};
    int ran = 0;
    net::post(io, a.cast("X", [&] { ++ran; }, 1));
    net::steady_timer t(io, 1ms);
    t.async_wait(a.timer("T", [&](error_code) { ++ran; }));
    net::post(io, a.from_child(b, "Failed", [&] { ++ran; }));
    asio_debug::as_sender("NATS", [&] { net::post(io, a.io("Y", "NATS", [&] { ++ran; })); });
    net::co_spawn(a.executor(io.get_executor()), [&]() -> net::awaitable<void> {
        auto m = a.handle(asio_debug::sender::here(), "H");
        auto five = []() -> net::awaitable<int> { co_return 5; };
        ran += co_await b.co_call(io.get_executor(), "C", five());
        b.co_cast(io.get_executor(), "D", [](int& r) -> net::awaitable<void> { ++r; co_return; }(ran));
    }, a.detached());
    asio_debug::error("nobody hears this");
    a.failed("nor this");
    io.run();
    CHECK(ran == 10);
    CHECK(asio_debug::events().empty() && asio_debug::actors().empty());
    CHECK(asio_debug::flush(1ms));
    std::puts("ok");
}
