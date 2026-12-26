#pragma once
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

#include "asio_debug.hpp"

namespace net = asio_debug::net;
using asio_debug::error_code;
using namespace std::chrono_literals;

#define CHECK(x) \
    do { \
        if (!(x)) { \
            std::printf("%s:%d: failed: %s\n", __FILE__, __LINE__, #x); \
            std::exit(1); \
        } \
    } while (0)

inline void check_eq(const std::string& got, const std::string& want, int line) {
    if (got == want) return;
    std::printf("line %d:\n   got: %s\n  want: %s\n", line, got.c_str(), want.c_str());
    std::exit(1);
}
#define CHECK_EQ(a, b) check_eq((a), (b), __LINE__)

/// The rows of one actor as "from>case -> case(data) [message]"; errors start with '!', notes with '#'.
inline std::vector<std::string> rows(const std::string& actor) {
    std::vector<std::string> out;
    for (const auto& e : asio_debug::events()) {
        if (e.what != asio_debug::event::type::log || e.log.deq_actor != actor) continue;
        const auto& r = e.log;
        if (r.kind != asio_debug::kind::Message) {
            out.push_back((r.kind == asio_debug::kind::Error ? "!" : "#") + r.deq_case + ": " + r.message);
            continue;
        }
        out.push_back(r.enq_actor + ">" + r.enq_case + " -> " + r.deq_case + "(" + r.data + ")" +
                      (r.message.empty() ? "" : " [" + r.message + "]"));
    }
    return out;
}
inline std::string join(const std::vector<std::string>& v) {
    std::string s;
    for (const auto& x : v) s += (s.empty() ? "" : " | ") + x;
    return s;
}
inline asio_debug::actor_info info(const std::string& alias) {
    asio_debug::actor_info last;
    for (auto& a : asio_debug::actors())
        if (a.alias == alias) last = a;
    return last;
}
