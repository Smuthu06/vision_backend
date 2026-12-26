// The Debug Client against a server that starts late, and against one that never answers.
#include "check.hpp"

int main() {
    net::io_context io;
    net::ip::tcp::endpoint ep;
    {
        net::ip::tcp::acceptor a(io, {net::ip::address_v4::loopback(), 0});
        ep = a.local_endpoint();
    }
#if defined(_WIN32)
    _putenv_s("ASIO_DEBUG", "");
#else
    unsetenv("ASIO_DEBUG");
#endif
    CHECK(asio_debug::init("tcp-test", "127.0.0.1:" + std::to_string(ep.port())));
    CHECK(!asio_debug::init("again"));
    {
        asio_debug::actor a{&io, "A"};
        for (int i = 0; i < 3; ++i) net::post(io, a.cast("N", [] {}, i));
        io.run();
    }
    CHECK(!asio_debug::flush(200ms)); // no server yet

    net::ip::tcp::acceptor acc(io, ep);
    std::string all;
    std::thread server([&] {
        net::ip::tcp::socket s(io);
        acc.accept(s);
        error_code ec;
        while (all.find("\"data\":\"2\"") == all.npos || all.rfind("\"status\"") < all.rfind("\"data\":\"2\"")) {
            char b[4096];
            const std::size_t n = s.read_some(net::buffer(b), ec);
            if (ec) break;
            all.append(b, n);
        }
    });
    CHECK(asio_debug::flush(5s));
    server.join();
    CHECK(all.rfind("{\"type\":\"hello\",\"app\":\"tcp-test\"", 0) == 0);
    for (int i = 0; i < 3; ++i) CHECK(all.find("\"data\":\"" + std::to_string(i) + "\"") != all.npos);
    CHECK(all.find("\"state\":\"Stopped\"") != all.npos);
    CHECK(all.find("\"handled\":3") != all.npos);
    std::puts("ok");
}
