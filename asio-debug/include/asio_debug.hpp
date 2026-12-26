// asio-debug: Workers-for-LabVIEW style debugging for C++ Asio programs.
//
// Your classes keep using ordinary Asio (strands, timers, sockets, co_spawn). Each one owns an
// asio_debug::actor, and the handlers it gives to Asio are wrapped with it. The program
// `ractor-debug-server` then shows the object tree, the message log, a UML sequence diagram and
// the state changes. See README.md.
//
// Standalone Asio by default; define ASIO_DEBUG_USE_BOOST for Boost.Asio.
// C++17; the coroutine parts need C++20.
#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <exception>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#if defined(ASIO_DEBUG_USE_BOOST)
#include <boost/asio.hpp>
#if defined(BOOST_ASIO_HAS_CO_AWAIT)
#define ASIO_DEBUG_HAS_CO_AWAIT 1
#endif
#else
#include <asio.hpp>
#if defined(ASIO_HAS_CO_AWAIT)
#define ASIO_DEBUG_HAS_CO_AWAIT 1
#endif
#endif

#if defined(_WIN32)
#include <process.h>
#else
#include <unistd.h>
#endif

namespace asio_debug {

#if defined(ASIO_DEBUG_USE_BOOST)
namespace net = boost::asio;
using error_code = boost::system::error_code;
#else
namespace net = ::asio;
using error_code = ::asio::error_code;
#endif

inline constexpr const char* version = "0.1.0";

// ------------------------------------------------------------------------------ what is sent
enum class state { Starting, Running, Stopping, Stopped, Failed };
enum class kind { Message, Error, User };
enum class via { Cast, Call, Supervision, Lifecycle };

/// One Message Log row.
struct log_record {
    asio_debug::kind kind = kind::Message;
    asio_debug::via via = via::Cast;
    std::uint64_t epoch_ms = 0;
    double count_sec = 0;
    std::string enq_actor, enq_case, deq_actor, deq_case, message, data;
    std::optional<double> duration_ms, wait_ms;
};

/// One Application Manager row.
struct actor_info {
    std::uint64_t id = 0;
    std::optional<std::uint64_t> parent;
    std::string alias, actor_type;
    asio_debug::state state = state::Starting;
    std::uint64_t handled = 0, errors = 0;
    std::string last_case;
    std::optional<double> busy_ms;
    std::uint64_t started_ms = 0;
    std::optional<std::uint64_t> stopped_ms;
};

struct event {
    enum class type { started, state, log, status } what = type::log;
    log_record log;       // log
    actor_info actor;     // started, state
    std::uint64_t epoch_ms = 0;
    double count_sec = 0;
};

namespace detail {

using steady = std::chrono::steady_clock;

inline double rel_secs(steady::time_point t = steady::now()) {
    static const steady::time_point t0 = steady::now();
    return (std::max)(0.0, std::chrono::duration<double>(t - t0).count());
}
inline std::uint64_t epoch_ms() {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());
}
inline double ms_since(steady::time_point t) {
    return std::chrono::duration<double, std::milli>(steady::now() - t).count();
}

inline const char* name(state s) {
    static const char* const n[] = {"Starting", "Running", "Stopping", "Stopped", "Failed"};
    return n[static_cast<int>(s)];
}
inline const char* name(kind k) {
    static const char* const n[] = {"Message", "Error", "User"};
    return n[static_cast<int>(k)];
}
inline const char* name(via v) {
    static const char* const n[] = {"Cast", "Call", "Supervision", "Lifecycle"};
    return n[static_cast<int>(v)];
}
inline bool is_final(state s) { return s == state::Stopped || s == state::Failed; }

// Length of the valid UTF-8 sequence at s[i], or 0.
inline std::size_t utf8_len(std::string_view s, std::size_t i) {
    auto b = [&](std::size_t k) { return k < s.size() ? static_cast<unsigned char>(s[k]) : 0u; };
    auto cont = [&](std::size_t k) { return (b(k) & 0xC0u) == 0x80u; };
    const unsigned c = b(i);
    if (c < 0x80) return 1;
    if (c >= 0xC2 && c <= 0xDF) return cont(i + 1) ? 2 : 0;
    if (c >= 0xE0 && c <= 0xEF) {
        const unsigned d = b(i + 1);
        if ((c == 0xE0 && d < 0xA0) || (c == 0xED && d > 0x9F)) return 0;
        return cont(i + 1) && cont(i + 2) ? 3 : 0;
    }
    if (c >= 0xF0 && c <= 0xF4) {
        const unsigned d = b(i + 1);
        if ((c == 0xF0 && d < 0x90) || (c == 0xF4 && d > 0x8F)) return 0;
        return cont(i + 1) && cont(i + 2) && cont(i + 3) ? 4 : 0;
    }
    return 0;
}

// ------------------------------------------------------------------------------ JSON
class json {
public:
    std::string s;
    json& key(const char* k) {
        if (!s.empty() && s.back() != '{' && s.back() != '[') s += ',';
        s += '"';
        s += k;
        s += "\":";
        return *this;
    }
    void str(const char* k, std::string_view v) {
        key(k);
        s += '"';
        for (std::size_t i = 0; i < v.size();) {
            const std::size_t n = utf8_len(v, i);
            const auto c = static_cast<unsigned char>(v[i]);
            if (n == 0) {
                s += "\xEF\xBF\xBD"; // not UTF-8 (Latin-1 text, raw bytes): U+FFFD
                ++i;
                continue;
            }
            if (c == '"' || c == '\\') {
                s += '\\';
                s += v[i];
            } else if (c < 0x20) {
                char b[8];
                std::snprintf(b, sizeof b, "\\u%04x", c);
                s += b;
            } else {
                s.append(v.data() + i, n);
            }
            i += n;
        }
        s += '"';
    }
    void num(const char* k, std::uint64_t v) { key(k).s += std::to_string(v); }
    void num(const char* k, double v) {
        // Built from integers: printf's decimal point depends on the C locale.
        const bool neg = v < 0;
        const auto u = static_cast<std::uint64_t>((neg ? -v : v) * 1e6 + 0.5);
        std::string f = std::to_string(u % 1000000);
        key(k);
        if (neg) s += '-';
        s += std::to_string(u / 1000000) + '.' + std::string(6 - f.size(), '0') + f;
    }
    template <class T>
    void opt(const char* k, const std::optional<T>& v) {
        if (v) num(k, *v);
        else key(k).s += "null";
    }
};

inline void to_json(json& j, const actor_info& a) {
    j.s += '{';
    j.num("id", a.id);
    j.opt("parent", a.parent);
    j.str("alias", a.alias);
    j.str("actor_type", a.actor_type);
    j.str("state", name(a.state));
    j.num("handled", a.handled);
    j.num("errors", a.errors);
    j.str("last_case", a.last_case);
    j.opt("busy_ms", a.busy_ms);
    j.num("started_ms", a.started_ms);
    j.opt("stopped_ms", a.stopped_ms);
    j.s += '}';
}

inline std::string status_json(const std::vector<actor_info>& actors, std::uint64_t dropped) {
    json j;
    j.s = "{";
    j.str("type", "status");
    j.key("actors").s += '[';
    bool first = true;
    for (const auto& a : actors) {
        if (!first) j.s += ',';
        first = false;
        to_json(j, a);
    }
    j.s += ']';
    j.num("dropped_events", dropped);
    return std::move(j.s) + "}\n";
}

inline std::string to_line(const event& e) {
    json j;
    j.s = "{";
    if (e.what == event::type::log) {
        const log_record& r = e.log;
        j.str("type", "log");
        j.str("kind", name(r.kind));
        j.str("via", name(r.via));
        j.num("epoch_ms", r.epoch_ms);
        j.num("count_sec", r.count_sec);
        j.str("enq_actor", r.enq_actor);
        j.str("enq_case", r.enq_case);
        j.str("deq_actor", r.deq_actor);
        j.str("deq_case", r.deq_case);
        j.str("message", r.message);
        j.str("data", r.data);
        if (r.duration_ms) j.num("duration_ms", *r.duration_ms);
        if (r.wait_ms) j.num("wait_ms", *r.wait_ms);
    } else {
        const bool started = e.what == event::type::started;
        j.str("type", started ? "actor_started" : "actor_state");
        j.num("id", e.actor.id);
        if (started) {
            j.opt("parent", e.actor.parent);
            j.str("alias", e.actor.alias);
            j.str("actor_type", e.actor.actor_type);
        } else {
            j.str("state", name(e.actor.state));
        }
        j.num("epoch_ms", e.epoch_ms);
        j.num("count_sec", e.count_sec);
    }
    return std::move(j.s) + "}\n";
}

// ------------------------------------------------------------------------------ type names
template <class T>
constexpr std::string_view raw_type_name() {
#if defined(_MSC_VER) && !defined(__clang__)
    std::string_view n = __FUNCSIG__;
    n.remove_prefix(n.find("raw_type_name<") + 14);
    return n.substr(0, n.rfind(">(void)"));
#else
    std::string_view n = __PRETTY_FUNCTION__;
    n.remove_prefix(n.find("T = ") + 4);
    return n.substr(0, n.find_first_of(";]"));
#endif
}

/// `bench::I2c<X>` -> `I2c`
template <class T>
std::string short_type() {
    std::string_view n = raw_type_name<T>();
    n = n.substr(0, n.find('<'));
    if (const auto p = n.rfind(':'); p != n.npos) n.remove_prefix(p + 1);
    if (const auto p = n.rfind(' '); p != n.npos) n.remove_prefix(p + 1);
    return std::string(n);
}

// ------------------------------------------------------------------------------ data preview
inline constexpr std::size_t preview_max = 200; // characters

struct preview {
    std::string s;
    bool full = false;
    void add(std::string_view x) {
        constexpr std::size_t raw_max = 4 * preview_max + 4;
        const std::size_t room = raw_max - (std::min)(raw_max, s.size());
        if (x.size() > room) full = true;
        s.append(x.substr(0, room));
    }
    std::string finish() && {
        std::size_t i = 0, chars = 0;
        while (i < s.size() && chars < preview_max) {
            i += (std::max)(std::size_t{1}, utf8_len(s, i));
            ++chars;
        }
        if (i < s.size() || full) {
            s.resize((std::min)(i, s.size()));
            s += "\xE2\x80\xA6"; // …
        }
        return std::move(s);
    }
};

template <class T, class = void>
struct streamable : std::false_type {};
template <class T>
struct streamable<T, std::void_t<decltype(std::declval<std::ostream&>() << std::declval<const T&>())>> : std::true_type {};
template <class T, class = void>
struct is_range : std::false_type {};
template <class T>
struct is_range<T, std::void_t<decltype(std::begin(std::declval<const T&>())), decltype(std::end(std::declval<const T&>()))>>
    : std::true_type {};
template <class T>
struct is_optional : std::false_type {};
template <class T>
struct is_optional<std::optional<T>> : std::true_type {};
template <class T>
struct is_duration : std::false_type {};
template <class R, class P>
struct is_duration<std::chrono::duration<R, P>> : std::true_type {};

inline void show_double(preview& p, double v) {
    char b[40];
    std::snprintf(b, sizeof b, "%.6g", v);
    p.add(b);
}

template <class T>
void show(preview& p, const T& v) {
    if (p.full) return;
    if constexpr (std::is_same_v<T, bool>) {
        p.add(v ? "true" : "false");
    } else if constexpr (std::is_floating_point_v<T>) {
        show_double(p, static_cast<double>(v));
    } else if constexpr (std::is_same_v<T, char>) {
        p.add("'");
        p.add(std::string_view(&v, 1));
        p.add("'");
    } else if constexpr (std::is_integral_v<T>) {
        p.add(std::to_string(+v)); // uint8_t as a number
    } else if constexpr (std::is_convertible_v<const T&, const char*>) {
        const char* c = v;
        p.add("\"");
        p.add(c ? std::string_view(c) : std::string_view("(null)"));
        p.add("\"");
    } else if constexpr (std::is_convertible_v<const T&, std::string_view>) {
        p.add("\"");
        p.add(v);
        p.add("\"");
    } else if constexpr (std::is_same_v<T, error_code>) {
        p.add(v.message());
    } else if constexpr (is_optional<T>::value) {
        if (v) show(p, *v);
        else p.add("none");
    } else if constexpr (is_duration<T>::value) {
        show_double(p, std::chrono::duration<double, std::milli>(v).count());
        p.add(" ms");
    } else if constexpr (streamable<T>::value) {
        std::ostringstream o;
        o << v;
        p.add(o.str());
    } else if constexpr (std::is_enum_v<T>) {
        p.add(std::to_string(+static_cast<std::underlying_type_t<T>>(v)));
    } else if constexpr (is_range<T>::value) {
        p.add("[");
        bool first = true;
        for (const auto& x : v) {
            if (p.full) return; // a whole frame stays cheap to log
            if (!first) p.add(", ");
            first = false;
            show(p, x);
        }
        p.add("]");
    } else {
        p.add("<");
        p.add(short_type<T>());
        p.add(">");
    }
}

} // namespace detail

/// Names a logged value: `arg("reg", reg)`.
template <class T>
struct named_arg {
    const char* name;
    const T& value;
};
template <class T>
named_arg<T> arg(const char* name, const T& value) {
    return {name, value};
}

namespace detail {

template <class T>
struct is_named : std::false_type {};
template <class T>
struct is_named<named_arg<T>> : std::true_type {};

template <class T>
void show_arg(preview& p, bool& first, const T& v) {
    if (!first) p.add(", ");
    first = false;
    if constexpr (is_named<T>::value) {
        p.add(v.name);
        p.add(": ");
        show(p, v.value);
    } else {
        show(p, v);
    }
}

template <class... A>
std::string describe(const A&... a) {
    if constexpr (sizeof...(A) == 0) {
        return {};
    } else {
        constexpr bool named = (is_named<A>::value && ...);
        preview p;
        bool first = true;
        if (named) p.add("{ ");
        (show_arg(p, first, a), ...);
        if (named) p.add(" }");
        return std::move(p).finish();
    }
}

// ------------------------------------------------------------------------------ live state
class core {
public:
    core(std::uint64_t id, std::optional<std::uint64_t> parent, std::string alias, std::string type) {
        info_.id = id;
        info_.parent = parent;
        info_.alias = std::move(alias);
        info_.actor_type = std::move(type);
        info_.started_ms = epoch_ms();
    }
    // Neither changes after construction.
    const std::string& alias() const { return info_.alias; }
    std::uint64_t id() const { return info_.id; }

    std::uint64_t begin(const std::string& c) {
        std::lock_guard g(m_);
        info_.last_case = c;
        running_.push_back({++next_, c, steady::now()});
        return next_;
    }
    void end(std::uint64_t slot) {
        std::lock_guard g(m_);
        ++info_.handled;
        running_.erase(std::remove_if(running_.begin(), running_.end(), [&](auto& r) { return r.slot == slot; }), running_.end());
    }
    void error() {
        std::lock_guard g(m_);
        ++info_.errors;
    }
    bool ended() {
        std::lock_guard g(m_);
        return is_final(info_.state);
    }
    /// Calls `emit` under the lock, so that state events leave in order.
    template <class F>
    void set_state(state s, F emit) {
        std::lock_guard g(m_);
        if (is_final(info_.state) || info_.state == s) return;
        info_.state = s;
        if (is_final(s)) info_.stopped_ms = epoch_ms();
        emit(info_);
    }
    actor_info snapshot() {
        std::lock_guard g(m_);
        actor_info i = info_;
        // Coroutines can have several cases open; show the oldest.
        if (!running_.empty() && !is_final(i.state)) {
            i.last_case = running_.front().name;
            i.busy_ms = ms_since(running_.front().since);
        }
        return i;
    }

private:
    struct open_case {
        std::uint64_t slot;
        std::string name;
        steady::time_point since;
    };
    std::mutex m_;
    actor_info info_;
    std::vector<open_case> running_;
    std::uint64_t next_ = 0;
};
using core_ptr = std::shared_ptr<core>;

// ------------------------------------------------------------------------------ Debug Client
/// Streams events to the Debug Server from its own thread. Never blocks a handler: events go into
/// a bounded buffer and overflow is counted.
class debugger {
public:
    static constexpr std::size_t pending_cap = 50'000;
    static constexpr std::size_t keep_ended = 500;

    debugger(std::string app, std::string addr, bool memory) : app_(std::move(app)), addr_(std::move(addr)), memory_(memory) {}

    void start() {
        if (!memory_) std::thread([this] { run(); }).detach(); // the debugger is never destroyed
    }

    void emit(event e) {
        std::lock_guard g(m_);
        if (!memory_ && queue_.size() >= pending_cap) {
            ++dropped_;
            return;
        }
        queue_.push_back(std::move(e));
    }

    core_ptr add(std::optional<std::uint64_t> parent, std::string alias, std::string type) {
        core_ptr c;
        {
            std::lock_guard g(rm_);
            const std::uint64_t id = ++next_id_;
            if (alias.empty()) alias = type + "#" + std::to_string(id);
            c = std::make_shared<core>(id, parent, std::move(alias), std::move(type));
            actors_.emplace(id, c);
            prune();
        }
        event e;
        e.what = event::type::started;
        e.actor = c->snapshot();
        e.epoch_ms = epoch_ms();
        e.count_sec = rel_secs();
        emit(std::move(e));
        return c;
    }

    void set_state(core& c, state s) {
        c.set_state(s, [&](const actor_info& i) {
            event e;
            e.what = event::type::state;
            e.actor = i;
            e.epoch_ms = epoch_ms();
            e.count_sec = rel_secs();
            emit(std::move(e));
        });
    }

    void note(kind k, core* c, const std::string& alias, const std::string& in_case, std::string text) {
        if (k == kind::Error && c) c->error();
        event e;
        e.log.kind = k;
        e.log.via = via::Lifecycle;
        e.log.epoch_ms = epoch_ms();
        e.log.count_sec = rel_secs();
        e.log.enq_actor = e.log.deq_actor = alias;
        e.log.enq_case = e.log.deq_case = in_case;
        e.log.message = std::move(text);
        emit(std::move(e));
    }

    std::vector<actor_info> snapshot() {
        std::vector<core_ptr> all;
        {
            std::lock_guard g(rm_);
            for (auto& [id, c] : actors_) all.push_back(c);
        }
        std::vector<actor_info> out;
        out.reserve(all.size());
        for (auto& c : all) out.push_back(c->snapshot());
        return out;
    }

    std::vector<event> events() {
        std::lock_guard g(m_);
        return {queue_.begin(), queue_.end()};
    }

    bool flush(std::chrono::milliseconds timeout) {
        if (memory_) return true;
        std::unique_lock l(m_);
        const std::uint64_t want = ++flush_wanted_;
        wake_.notify_all();
        return drained_.wait_for(l, timeout, [&] { return flush_done_ >= want; });
    }

private:
    void prune() {
        std::size_t ended = 0;
        for (auto& [id, c] : actors_) ended += c->ended();
        for (auto it = actors_.begin(); it != actors_.end() && ended > keep_ended;) {
            if (it->second->ended()) {
                it = actors_.erase(it);
                --ended;
            } else {
                ++it;
            }
        }
    }

    // Runs one asynchronous operation with a deadline; false (and a closed socket) if it failed.
    template <class Start>
    static bool timed(net::io_context& io, net::ip::tcp::socket& s, std::chrono::milliseconds limit, Start start) {
        std::optional<error_code> result;
        start([&](const error_code& ec) { result = ec; });
        io.restart();
        io.run_for(limit);
        const bool ok = result && !*result;
        if (!ok) {
            error_code ignored;
            s.close(ignored);
            io.restart();
            io.run(); // let the cancelled operation finish
        }
        return ok;
    }

    static bool send(net::io_context& io, net::ip::tcp::socket& s, const std::string& text) {
        return timed(io, s, std::chrono::seconds(2), [&](auto done) {
            net::async_write(s, net::buffer(text), [done](const error_code& ec, std::size_t) { done(ec); });
        });
    }

    bool connect(net::io_context& io, net::ip::tcp::socket& s) {
        const auto colon = addr_.rfind(':');
        const std::string host = addr_.substr(0, colon), port = colon == addr_.npos ? "5401" : addr_.substr(colon + 1);
        error_code ec;
        net::ip::tcp::resolver resolver(io);
        const auto found = resolver.resolve(host, port, ec);
        if (ec) return false;
        const bool ok = timed(io, s, std::chrono::milliseconds(500), [&](auto done) {
            net::async_connect(s, found, [done](const error_code& e, const net::ip::tcp::endpoint&) { done(e); });
        });
        if (!ok) return false;
        s.set_option(net::ip::tcp::no_delay(true), ec);
        json j;
        j.s = "{";
        j.str("type", "hello");
        j.str("app", app_);
        std::string h = net::ip::host_name(ec);
        j.str("host", ec ? "unknown" : h);
#if defined(_WIN32)
        j.num("pid", static_cast<std::uint64_t>(::_getpid()));
#else
        j.num("pid", static_cast<std::uint64_t>(::getpid()));
#endif
        j.str("version", version);
        j.str("client", "asio-debug");
        return send(io, s, std::move(j.s) + "}\n" + status());
    }

    std::string status() {
        std::uint64_t dropped;
        {
            std::lock_guard g(m_);
            dropped = dropped_;
        }
        return status_json(snapshot(), dropped);
    }

    void run() {
        net::io_context io;
        net::ip::tcp::socket sock(io);
        bool connected = false;
        auto next_try = steady::now(), next_status = steady::now();
        for (;;) {
            std::deque<event> batch;
            std::uint64_t flushing;
            {
                std::unique_lock l(m_);
                wake_.wait_for(l, std::chrono::milliseconds(50), [&] { return flush_wanted_ > flush_done_; });
            }
            if (!connected) {
                if (steady::now() < next_try) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(20));
                    continue;
                }
                next_try = steady::now() + std::chrono::seconds(1);
                connected = connect(io, sock);
                if (!connected) continue;
            }
            {
                std::lock_guard g(m_);
                batch.swap(queue_);
                flushing = flush_wanted_;
            }
            std::size_t unsent = batch.size();
            std::string text;
            std::size_t in_text = 0;
            for (const event& e : batch) {
                text += to_line(e);
                ++in_text;
                if (text.size() > 256 * 1024) {
                    connected = send(io, sock, text);
                    if (!connected) break;
                    unsent -= in_text;
                    in_text = 0;
                    text.clear();
                }
            }
            if (connected) {
                if (steady::now() >= next_status || flushing > flush_done_) {
                    next_status = steady::now() + std::chrono::seconds(1);
                    text += status();
                }
                if (!text.empty()) connected = send(io, sock, text);
                if (connected) unsent = 0;
            }
            std::lock_guard g(m_);
            // How much of a failed write arrived is unknown; resending could duplicate rows.
            dropped_ += unsent;
            if (connected) {
                flush_done_ = flushing;
                drained_.notify_all();
            }
        }
    }

    const std::string app_, addr_;
    const bool memory_;

    std::mutex m_; // queue, counters
    std::deque<event> queue_;
    std::uint64_t dropped_ = 0, flush_wanted_ = 0, flush_done_ = 0;
    std::condition_variable wake_, drained_;

    std::mutex rm_; // actors
    std::map<std::uint64_t, core_ptr> actors_;
    std::uint64_t next_id_ = 0;
};

inline std::atomic<debugger*>& instance() {
    static std::atomic<debugger*> d{nullptr};
    return d;
}
inline debugger* dbg() { return instance().load(std::memory_order_acquire); }

inline bool start(std::string app, std::string addr, bool memory) {
    rel_secs();
    auto d = std::make_unique<debugger>(std::move(app), std::move(addr), memory);
    debugger* none = nullptr;
    if (!instance().compare_exchange_strong(none, d.get())) return false;
    d.release()->start(); // lives until the process ends, so late handlers can still log
    return true;
}

// ------------------------------------------------------------------------------ who is running
struct origin {
    core_ptr who; // null outside any actor
    std::string alias = "External", in_case;
};

/// What the current handler or coroutine is doing. A coroutine takes its context with it from
/// thread to thread; see traced_executor.
class context : public std::enable_shared_from_this<context> {
public:
    std::uint64_t push(origin o) {
        std::lock_guard g(m_);
        open_.push_back({++next_, std::move(o)});
        return next_;
    }
    void pop(std::uint64_t slot) {
        std::lock_guard g(m_);
        open_.erase(std::remove_if(open_.begin(), open_.end(), [&](auto& x) { return x.first == slot; }), open_.end());
    }
    origin top() {
        std::lock_guard g(m_);
        return open_.empty() ? origin{} : open_.back().second;
    }

private:
    std::mutex m_; // `a() && b()` runs two branches of a coroutine in one context
    std::vector<std::pair<std::uint64_t, origin>> open_;
    std::uint64_t next_ = 0;
};

inline context*& current() {
    thread_local context* c = nullptr;
    return c;
}
inline origin current_origin() {
    context* c = current();
    return c ? c->top() : origin{};
}

class enter {
public:
    explicit enter(context* c) : before_(std::exchange(current(), c)) {}
    ~enter() { current() = before_; }
    enter(const enter&) = delete;
    enter& operator=(const enter&) = delete;

private:
    context* before_;
};

// ------------------------------------------------------------------------------ one message
struct message {
    core_ptr to;
    asio_debug::via via = via::Cast;
    std::string from, from_case, in_case, data;
    std::optional<steady::time_point> sent;
    std::uint64_t sent_epoch = 0;
    std::atomic<bool> begun{false};

    message() = default;
    message(const message&) = delete;
    message& operator=(const message&) = delete;
    ~message() {
        // Posted, but the handler was destroyed without running (io_context gone, queue dropped).
        if (!to || begun || !sent) return;
        if (debugger* d = dbg()) d->emit(row("never handled", steady::now(), std::nullopt));
    }

    event row(std::string text, steady::time_point started, std::optional<double> ms) const {
        event e;
        log_record& r = e.log;
        r.via = via;
        r.count_sec = rel_secs(sent.value_or(started));
        r.epoch_ms = sent ? sent_epoch : epoch_ms() - static_cast<std::uint64_t>(ms.value_or(0));
        r.enq_actor = from;
        r.enq_case = from_case;
        r.deq_actor = to->alias();
        r.deq_case = in_case;
        r.message = std::move(text);
        r.data = data;
        r.duration_ms = ms;
        if (sent && ms) r.wait_ms = std::chrono::duration<double, std::milli>(started - *sent).count();
        return e;
    }
};
using message_ptr = std::shared_ptr<message>;

/// Writes the Message Log row when the case ends, however it ends.
class running {
public:
    running(message_ptr m, context& c) : m_(std::move(m)), ctx_(&c), t_(steady::now()) {
        m_->begun = true;
        slot_ = c.push({m_->to, m_->to->alias(), m_->in_case});
        case_ = m_->to->begin(m_->in_case);
    }
    ~running() { finish("destroyed while running"); }
    running(const running&) = delete;
    running& operator=(const running&) = delete;

    void finish(std::string text = {}) {
        if (std::exchange(done_, true)) return;
        const double ms = ms_since(t_);
        m_->to->end(case_);
        ctx_->pop(slot_);
        if (debugger* d = dbg()) d->emit(m_->row(std::move(text), t_, ms));
    }
    void failed(std::string text) {
        finish();
        if (debugger* d = dbg()) d->note(kind::Error, m_->to.get(), m_->to->alias(), m_->in_case, std::move(text));
    }

private:
    message_ptr m_;
    context* ctx_;
    steady::time_point t_;
    std::uint64_t slot_ = 0, case_ = 0;
    bool done_ = false;
};

inline std::string exception_text(const std::exception_ptr& p) {
    try {
        std::rethrow_exception(p);
    } catch (const std::exception& e) {
        return std::string("exception: ") + e.what();
    } catch (...) {
        return "exception of unknown type";
    }
}

/// An Asio error that is a normal way for an operation to end.
inline bool is_expected(const error_code& ec) { return ec == net::error::operation_aborted || ec == net::error::eof; }

inline error_code first_error() { return {}; }
template <class A, class... Rest>
error_code first_error(const A& a, const Rest&...) {
    if constexpr (std::is_same_v<A, error_code>) return a;
    else return {};
}

#if defined(ASIO_DEBUG_HAS_CO_AWAIT)
template <class T>
struct is_awaitable : std::false_type {};
template <class T, class E>
struct is_awaitable<net::awaitable<T, E>> : std::true_type {};
#endif

/// A handler that reports to the debugger. Keeps the executor, allocator and cancellation slot of
/// the handler inside.
template <class F>
class traced_handler {
public:
    traced_handler(F f, message_ptr m) : f_(std::move(f)), m_(std::move(m)) {}

    template <class... A, class = std::enable_if_t<std::is_invocable_v<F&, A...> || std::is_invocable_v<F&&, A...>>>
    void operator()(A&&... a) {
        if (!m_) return call(std::forward<A>(a)...);
        const error_code ec = first_error(a...);
        context ctx;
        running r(m_, ctx);
        try {
            enter in(&ctx);
            call(std::forward<A>(a)...);
        } catch (...) {
            r.failed(exception_text(std::current_exception()));
            throw; // out of io_context::run(), as without us
        }
        if (ec && !is_expected(ec)) r.failed(ec.message());
        else r.finish(ec ? ec.message() : std::string());
    }

    const F& inner() const noexcept { return f_; }

private:
    template <class... A>
    void call(A&&... a) {
        if constexpr (std::is_invocable_v<F&, A...>) {
#if defined(ASIO_DEBUG_HAS_CO_AWAIT)
            static_assert(!is_awaitable<std::invoke_result_t<F&, A...>>::value,
                          "this handler is a coroutine: use co_cast / co_call instead of cast / call");
#endif
            f_(std::forward<A>(a)...);
        } else {
            std::move(f_)(std::forward<A>(a)...);
        }
    }
    F f_;
    message_ptr m_;
};

// ------------------------------------------------------------------------------ executor
/// Runs everything on `Inner`, and restores the coroutine's context each time it is resumed.
template <class Inner>
class traced_executor {
public:
    traced_executor(Inner e, std::shared_ptr<context> c) noexcept : inner_(std::move(e)), ctx_(std::move(c)) {}

    const Inner& get_inner_executor() const noexcept { return inner_; }

    template <class P, class = std::enable_if_t<net::can_query<const Inner&, P>::value>>
    decltype(auto) query(const P& p) const noexcept(net::is_nothrow_query<const Inner&, P>::value) {
        return net::query(inner_, p);
    }
    template <class P, class = std::enable_if_t<net::can_require<const Inner&, P>::value &&
                                                !std::is_convertible_v<P, net::execution::blocking_t::always_t>>>
    auto require(const P& p) const {
        return rebind(net::require(inner_, p));
    }
    template <class P, class = std::enable_if_t<net::can_prefer<const Inner&, P>::value &&
                                                !std::is_convertible_v<P, net::execution::blocking_t::always_t>>, class = void>
    auto prefer(const P& p) const {
        return rebind(net::prefer(inner_, p));
    }

    template <class F>
    void execute(F&& f) const {
        inner_.execute([ctx = ctx_, f = std::decay_t<F>(std::forward<F>(f))]() mutable {
            if (!ctx) return std::move(f)();
            enter in(ctx.get());
            // Destroyed inside the context too: that is where a finished coroutine's locals go.
            auto g = std::move(f);
            std::move(g)();
        });
    }

    friend bool operator==(const traced_executor& a, const traced_executor& b) noexcept {
        return a.inner_ == b.inner_ && a.ctx_ == b.ctx_;
    }
    friend bool operator!=(const traced_executor& a, const traced_executor& b) noexcept { return !(a == b); }

private:
    template <class E>
    traced_executor<std::decay_t<E>> rebind(E&& e) const {
        return {std::forward<E>(e), ctx_};
    }
    Inner inner_;
    std::shared_ptr<context> ctx_;
};

} // namespace detail

// ================================================================================ public API

/// Start debugging and stream to a Debug Server (`host:port`). Call once, before creating actors.
/// The environment variable ASIO_DEBUG=host:port overrides the address; ASIO_DEBUG=off leaves
/// debugging off. False if it is off or was already started.
inline bool init(std::string app, std::string server = "127.0.0.1:5401") {
#if defined(_MSC_VER)
#pragma warning(suppress : 4996)
#endif
    if (const char* v = std::getenv("ASIO_DEBUG"); v && *v) {
        if (std::string_view(v) == "off") return false;
        server = v;
    }
    return detail::start(std::move(app), std::move(server), false);
}

/// Start debugging into memory, for tests; read it with events().
inline bool init_memory() { return detail::start({}, {}, true); }
inline std::vector<event> events() {
    detail::debugger* d = detail::dbg();
    return d ? d->events() : std::vector<event>{};
}
/// The traced actors and their current state.
inline std::vector<actor_info> actors() {
    detail::debugger* d = detail::dbg();
    return d ? d->snapshot() : std::vector<actor_info>{};
}

/// Wait until everything so far has been sent. Call before the program ends, not from a handler.
inline bool flush(std::chrono::milliseconds timeout) {
    detail::debugger* d = detail::dbg();
    return !d || d->flush(timeout);
}

namespace detail {
inline void note_here(kind k, std::string text) {
    if (debugger* d = dbg()) {
        const origin o = current_origin();
        d->note(k, o.who.get(), o.alias, o.in_case, std::move(text));
    }
}
} // namespace detail

/// A blue note under the actor and case that is running now.
inline void debug(std::string text) { detail::note_here(kind::User, std::move(text)); }
/// A red error row under the actor and case that is running now.
inline void error(std::string text) { detail::note_here(kind::Error, std::move(text)); }

/// Name the sender of what `f` posts from outside any actor, such as a NATS or driver callback.
template <class F>
decltype(auto) as_sender(std::string name, F&& f) {
    if (!detail::dbg()) return std::forward<F>(f)();
    detail::context c;
    c.push({nullptr, std::move(name), {}});
    detail::enter in(&c);
    return std::forward<F>(f)();
}

/// Who sent a message and when. Put one in a message that goes through a queue or an Asio channel,
/// and give it to actor::handle on the other side.
class sender {
public:
    sender() = default;
    /// The actor and case that is running now.
    static sender here() {
        sender s;
        if (detail::dbg()) {
            detail::origin o = detail::current_origin();
            s.alias_ = std::move(o.alias);
            s.case_ = std::move(o.in_case);
            s.sent_ = detail::steady::now();
            s.epoch_ = detail::epoch_ms();
        }
        return s;
    }
    /// Something that is not an actor: a device, a socket, NATS.
    static sender named(std::string name) {
        sender s;
        s.alias_ = std::move(name);
        return s;
    }

private:
    friend class actor;
    std::string alias_ = "External", case_;
    std::optional<detail::steady::time_point> sent_;
    std::uint64_t epoch_ = 0;
};

/// Constructor tag: stay in Starting until running() is called.
struct starting_t {};
inline constexpr starting_t starting{};

/// One box in the debugger: a class that handles messages. Make it a member of that class.
/// Destroying it reports Stopped. All members may be called from any thread.
class actor {
public:
    /// `actor dbg{this, "I2C", &parent};` The type shown is the class of `this`.
    template <class Owner>
    actor(const Owner*, std::string name, const actor* parent = nullptr)
        : actor(detail::short_type<Owner>(), std::move(name), parent) {
        running();
    }
    /// For slow start-up: call running() when ready.
    template <class Owner>
    actor(const Owner*, std::string name, const actor* parent, starting_t)
        : actor(detail::short_type<Owner>(), std::move(name), parent) {}

    ~actor() { stopped(); }
    actor(const actor&) = delete;
    actor& operator=(const actor&) = delete;

    // ---- handlers. `h` can be any completion handler; the values after it are logged as data.

    /// A message sent now: `asio::post(strand, dbg.cast("Write", [=] { .. }, reg, value));`
    template <class F, class... A>
    auto cast(std::string_view name, F&& h, const A&... data) const {
        return wrap(std::forward<F>(h), sent(via::Cast, name, data...));
    }
    /// Like cast, drawn as a request that the sender expects an answer to.
    template <class F, class... A>
    auto call(std::string_view name, F&& h, const A&... data) const {
        return wrap(std::forward<F>(h), sent(via::Call, name, data...));
    }
    /// A tick of this actor's own timer: `timer.async_wait(dbg.timer("Poll", [](error_code) { .. }));`
    template <class F, class... A>
    auto timer(std::string_view name, F&& h, const A&... data) const {
        return wrap(std::forward<F>(h), received(ticker(), via::Cast, name, data...));
    }
    /// Completion of an operation on something outside the actors, shown as sent by `source`:
    /// `socket.async_read_some(buf, dbg.io("Bytes", "UART", [](error_code, size_t) { .. }));`
    template <class F, class... A>
    auto io(std::string_view name, std::string source, F&& h, const A&... data) const {
        return wrap(std::forward<F>(h), received(sender::named(std::move(source)), via::Cast, name, data...));
    }
    /// This actor is told about one it owns, for example that it failed.
    template <class F, class... A>
    auto from_child(const actor& child, std::string_view name, F&& h, const A&... data) const {
        detail::message_ptr m = core_ ? make(via::Supervision, name, data...) : nullptr;
        if (m && child.core_) m->from = child.core_->alias();
        return wrap(std::forward<F>(h), std::move(m));
    }

    // ---- state
    void running() const { set(state::Running); }
    void stopping() const { set(state::Stopping); }
    void stopped() const { set(state::Stopped); }
    /// Logs the reason and shows the actor as Failed. A new actor with the same name continues on
    /// the same lifeline.
    void failed(std::string reason) const {
        error(std::move(reason));
        set(state::Failed);
    }

    // ---- notes, for code that does not run inside a traced handler
    void debug(std::string text) const { note(kind::User, std::move(text)); }
    void error(std::string text) const { note(kind::Error, std::move(text)); }

    /// Marks one message inside a loop; it ends with the scope:
    /// `for (;;) { co_await timer.async_wait(use_awaitable); auto m = dbg.handle_tick("Poll"); .. }`
    /// For coroutines, spawn the loop on dbg.executor(..), or its sends show as "External".
    class handling;
    template <class... A>
    [[nodiscard]] handling handle(const sender& from, std::string_view name, const A&... data) const;
    template <class... A>
    [[nodiscard]] handling handle_tick(std::string_view name, const A&... data) const;

#if defined(ASIO_DEBUG_HAS_CO_AWAIT)
    /// `ex` for a coroutine that belongs to this actor: `co_spawn(dbg.executor(strand), run(), dbg.detached());`
    template <class Ex>
    detail::traced_executor<Ex> executor(const Ex& ex) const {
        std::shared_ptr<detail::context> c;
        if (core_) {
            c = std::make_shared<detail::context>();
            c->push({core_, core_->alias(), {}});
        }
        return {ex, std::move(c)};
    }

    /// Like asio::detached, but an exception that ends the coroutine is logged instead of lost.
    auto detached() const {
        return [c = core_](std::exception_ptr p, auto&&...) {
            detail::debugger* d = detail::dbg();
            if (p && c && d) d->note(kind::Error, c.get(), c->alias(), {}, detail::exception_text(p));
        };
    }

    /// Run a coroutine of this actor on `ex` as one message, and wait for its result:
    /// `auto n = co_await i2c.dbg.co_call(i2c.strand, "Status", i2c.status());`
    template <class T, class Ex, class... A>
    [[nodiscard]] net::awaitable<T> co_call(const Ex& ex, std::string_view name, net::awaitable<T> body, const A&... data) const {
        return await_on(net::any_io_executor(ex), sent(via::Call, name, data...), std::move(body));
    }
    /// The same without waiting. An exception is logged.
    template <class T, class Ex, class... A>
    void co_cast(const Ex& ex, std::string_view name, net::awaitable<T> body, const A&... data) const {
        auto c = std::make_shared<detail::context>();
        net::co_spawn(detail::traced_executor<Ex>(ex, c), as_message(sent(via::Cast, name, data...), c, std::move(body)),
                      [](std::exception_ptr, auto&&...) {});
    }
#endif

private:
    actor(std::string type, std::string name, const actor* parent) {
        if (detail::debugger* d = detail::dbg()) {
            std::optional<std::uint64_t> p;
            if (parent && parent->core_) p = parent->core_->id();
            core_ = d->add(p, std::move(name), std::move(type));
        }
    }

    void set(state s) const {
        detail::debugger* d = detail::dbg();
        if (core_ && d) d->set_state(*core_, s);
    }
    void note(kind k, std::string text) const {
        detail::debugger* d = detail::dbg();
        if (!core_ || !d) return;
        const detail::origin o = detail::current_origin();
        d->note(k, core_.get(), core_->alias(), o.who == core_ ? o.in_case : std::string(), std::move(text));
    }

    sender ticker() const { return sender::named(core_ ? core_->alias() + " (timer)" : std::string()); }

    template <class... A>
    detail::message_ptr make(via v, std::string_view name, const A&... data) const {
        auto m = std::make_shared<detail::message>();
        m->to = core_;
        m->via = v;
        m->in_case = name;
        m->data = detail::describe(data...);
        return m;
    }
    template <class... A>
    detail::message_ptr received(const sender& s, via v, std::string_view name, const A&... data) const {
        if (!core_) return nullptr;
        auto m = make(v, name, data...);
        m->from = s.alias_;
        m->from_case = s.case_;
        m->sent = s.sent_;
        m->sent_epoch = s.epoch_;
        return m;
    }
    template <class... A>
    detail::message_ptr sent(via v, std::string_view name, const A&... data) const {
        return core_ ? received(sender::here(), v, name, data...) : nullptr;
    }
    template <class F>
    static detail::traced_handler<std::decay_t<F>> wrap(F&& h, detail::message_ptr m) {
        return {std::forward<F>(h), std::move(m)};
    }

#if defined(ASIO_DEBUG_HAS_CO_AWAIT)
    template <class T>
    static net::awaitable<T> as_message(detail::message_ptr m, std::shared_ptr<detail::context> c, net::awaitable<T> body) {
        if (!m) co_return co_await std::move(body);
        detail::running r(std::move(m), *c);
        try {
            if constexpr (std::is_void_v<T>) {
                co_await std::move(body);
                r.finish();
                co_return;
            } else {
                T v = co_await std::move(body);
                r.finish();
                co_return v;
            }
        } catch (...) {
            r.failed(detail::exception_text(std::current_exception()));
            throw;
        }
    }
    template <class T>
    static net::awaitable<T> await_on(net::any_io_executor ex, detail::message_ptr m, net::awaitable<T> body) {
        auto c = std::make_shared<detail::context>();
        co_return co_await net::co_spawn(detail::traced_executor<net::any_io_executor>(ex, c),
                                         as_message(std::move(m), c, std::move(body)), net::use_awaitable);
    }
#endif

    detail::core_ptr core_;
};

class actor::handling {
public:
    ~handling() {
        if (!run_) return;
        // A coroutine that is destroyed while it waits is not running in its own context.
        if (keep_ && detail::current() != keep_.get()) return;
        run_->finish(std::uncaught_exceptions() > exceptions_ ? "left by an exception" : "");
    }
    handling(const handling&) = delete;
    handling& operator=(const handling&) = delete;

private:
    friend class actor;
    explicit handling(detail::message_ptr m) {
        if (!m) return;
        detail::context* c = detail::current();
        if (c) keep_ = c->weak_from_this().lock();
        run_.emplace(std::move(m), c ? *c : own_);
    }
    detail::context own_; // outside any traced handler
    std::shared_ptr<detail::context> keep_;
    std::optional<detail::running> run_;
    int exceptions_ = std::uncaught_exceptions();
};

template <class... A>
actor::handling actor::handle(const sender& from, std::string_view name, const A&... data) const {
    return handling(received(from, via::Cast, name, data...));
}
template <class... A>
actor::handling actor::handle_tick(std::string_view name, const A&... data) const {
    return handling(received(ticker(), via::Cast, name, data...));
}

} // namespace asio_debug

// Executor, allocator, cancellation slot: whatever the wrapped handler has.
#if defined(ASIO_DEBUG_USE_BOOST)
namespace boost {
#endif
namespace asio {
template <template <class, class> class Associator, class F, class Default>
struct associator<Associator, asio_debug::detail::traced_handler<F>, Default> : Associator<F, Default> {
    static typename Associator<F, Default>::type get(const asio_debug::detail::traced_handler<F>& h) noexcept {
        return Associator<F, Default>::get(h.inner());
    }
    static auto get(const asio_debug::detail::traced_handler<F>& h, const Default& d) noexcept
        -> decltype(Associator<F, Default>::get(h.inner(), d)) {
        return Associator<F, Default>::get(h.inner(), d);
    }
};
} // namespace asio
#if defined(ASIO_DEBUG_USE_BOOST)
} // namespace boost
#endif
