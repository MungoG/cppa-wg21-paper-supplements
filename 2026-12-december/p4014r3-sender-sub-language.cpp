// The Sender Sub-Language For Beginners - P4014R3 Verification Suite
//
// Compiles and executes the sender, task, composition, and plain-C++
// equivalent examples from P4014R3 (Sections 2 through 13.3) against
// NVIDIA/stdexec (main, commit 208476fc or later).
//
// Dedicated to the public domain under CC0 1.0 Universal:
// https://creativecommons.org/publicdomain/zero/1.0/
//
// Build (GCC 14+):
//   g++ -std=c++23 -fcoroutines -pthread -I<stdexec>/include
//       p4014r3-sender-sub-language.cpp
//
// Build (Clang 19+):
//   clang++ -std=c++23 -pthread -I<stdexec>/include
//       p4014r3-sender-sub-language.cpp

#ifndef _GLIBCXX_USE_TBB_PAR_BACKEND
#define _GLIBCXX_USE_TBB_PAR_BACKEND 0
#endif

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <chrono>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <cstdio>
#include <exception>
#include <execution>
#include <future>
#include <latch>
#include <memory>
#include <memory_resource>
#include <optional>
#include <stop_token>
#include <string>
#include <system_error>
#include <thread>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

#include <stdexec/execution.hpp>
#include <exec/any_sender_of.hpp>
#include <exec/function.hpp>
#include <exec/receiver_adaptor.hpp>
#include <exec/static_thread_pool.hpp>
#include <exec/variant_sender.hpp>

// Map NVIDIA/stdexec into the C++26 standard namespaces assumed by
// Section 2 of P4014R3 (plus P4453R1 get_scheduler_allocator and
// P4223R2 function / get_frame_allocator).
namespace p4014_std_shim {

struct get_scheduler_allocator_t {
    template <class Env>
        requires requires(Env const& e) {
            { e.query(std::declval<get_scheduler_allocator_t>()) } noexcept;
        }
    constexpr decltype(auto) operator()(Env const& e) const noexcept {
        return e.query(*this);
    }

    template <class Env>
        requires (!requires(Env const& e) {
            e.query(std::declval<get_scheduler_allocator_t>());
        }) && requires(Env const& e) {
            { stdexec::get_allocator(e) } noexcept;
        }
    constexpr decltype(auto) operator()(Env const& e) const noexcept {
        return stdexec::get_allocator(e);
    }

    static consteval bool query(stdexec::forwarding_query_t) noexcept {
        return true;
    }
};

} // namespace p4014_std_shim

namespace std {

using stdexec::get_allocator;
using stdexec::get_stop_token;
using p4014_std_shim::get_scheduler_allocator_t;
inline constexpr get_scheduler_allocator_t get_scheduler_allocator{};

namespace this_thread {

using stdexec::sync_wait;
using stdexec::sync_wait_with_variant;

} // namespace this_thread

namespace execution {

using stdexec::affine;
using stdexec::associate;
using stdexec::bulk;
using stdexec::bulk_chunked;
using stdexec::bulk_unchunked;
using stdexec::completion_signatures;
using stdexec::completion_signatures_of_t;
using stdexec::connect;
using stdexec::connect_result_t;
using stdexec::continues_on;
using stdexec::counting_scope;
using stdexec::env;
using stdexec::env_of_t;
using stdexec::get_completion_domain;
using stdexec::get_completion_scheduler;
using stdexec::get_env;
using stdexec::get_scheduler;
using stdexec::get_start_scheduler;
using stdexec::inline_scheduler;
using stdexec::into_variant;
using stdexec::just;
using stdexec::just_error;
using stdexec::just_stopped;
using stdexec::let_error;
using stdexec::let_stopped;
using stdexec::let_value;
using stdexec::on;
using stdexec::operation_state_tag;
using stdexec::prop;
using stdexec::read_env;
using stdexec::receiver_tag;
using stdexec::schedule;
using stdexec::schedule_from;
using stdexec::scheduler;
using stdexec::scheduler_tag;
using stdexec::sender;
using stdexec::sender_tag;
using stdexec::set_error;
using stdexec::set_error_t;
using stdexec::set_stopped;
using stdexec::set_stopped_t;
using stdexec::set_value;
using stdexec::set_value_t;
using stdexec::simple_counting_scope;
using stdexec::spawn;
using stdexec::spawn_future;
using stdexec::start;
using stdexec::starts_on;
using stdexec::stopped_as_error;
using stdexec::stopped_as_optional;
using stdexec::task;
using stdexec::task_scheduler;
using stdexec::then;
using stdexec::unstoppable;
using stdexec::upon_error;
using stdexec::upon_stopped;
using stdexec::when_all;
using stdexec::when_all_with_variant;
using stdexec::with_error;
using stdexec::with_stopped;
using stdexec::write_env;

using exec::function;
using exec::get_frame_allocator;

} // namespace execution
} // namespace std

#if defined(__clang__)
#pragma clang diagnostic ignored "-Wunused-parameter"
#pragma clang diagnostic ignored "-Wunused-variable"
#pragma clang diagnostic ignored "-Wunused-but-set-variable"
#elif defined(__GNUC__)
#pragma GCC diagnostic ignored "-Wunused-parameter"
#pragma GCC diagnostic ignored "-Wunused-variable"
#pragma GCC diagnostic ignored "-Wunused-but-set-variable"
#endif

// Section 2 preamble assumptions:
using namespace std::execution;
using std::this_thread::sync_wait;
using std::this_thread::sync_wait_with_variant;

// =====================================================================
// Illustrative domain primitives (Section 2 preamble and Section 5)
// =====================================================================
namespace domain {

inline exec::static_thread_pool*& active_thread_pool() noexcept {
    static exec::static_thread_pool* p = nullptr;
    return p;
}

struct pool_t {
    auto get_scheduler() const {
        return active_thread_pool()->get_scheduler();
    }

    template <class F>
    void post(F&& f) const {
        std::forward<F>(f)();
    }
};

struct caller_ex_t {
    bool running_in_this_thread() const noexcept { return true; }

    template <class F>
    void post(F&& f) const {
        std::forward<F>(f)();
    }
};

struct source_ctx_t {
    template <class F>
    void on_complete(F&& f) const {
        std::forward<F>(f)(7);
    }
};

struct target_ex_t {
    template <class F>
    void post(F&& f) const {
        std::forward<F>(f)();
    }
};

struct caller_env_t {
    pool_t scheduler{};
};

struct socket_t {};
struct buffer_t {};
struct endpoint_t {};
struct stmt_t {};
struct row { int id = 7; };
struct item_type { int v = 9; };
struct work_queue_t {};
struct db_t {};
struct txn_t {};
struct user_t { int id = 1; };
struct orders_t { int count = 2; };
struct prefs_t { bool dark_mode = true; };
struct profile_type { int total = 0; };
struct json_t { int code = 200; };
struct bin_t { std::size_t len = 64; };
struct combined_t { int ok = 1; };
struct record_t { int id = 0; int score = 0; };
struct batch_t { int id = 0; };
struct conn_t { int fd = 0; };
struct data_key_t { int k = 1; };
struct url {};
struct response_t {
    std::string body() const { return "payload"; }
};

struct request {
    int id = 10;
    bool valid_flag = true;
    bool canceled_flag = false;

    bool valid() const noexcept { return valid_flag; }
    bool cancelled() const noexcept { return canceled_flag; }
};

struct raw_data { int sample = 3; };
struct sensor_handle_t { int kind = 0; };
struct lidar_t { int v = 1; };
struct radar_t { int v = 2; };
struct camera_t { int v = 3; };
struct sensor_data { int fused = 6; };
struct vehicle_state { int speed = 25; };

struct obstacle_set {
    int sev = 2;
    bool imminent() const noexcept { return sev > 0; }
    int severity() const noexcept { return sev; }
};

struct brake_cmd {
    int sev = 0;
    static brake_cmd none() noexcept { return brake_cmd{0}; }
    static brake_cmd emergency() noexcept { return brake_cmd{100}; }
    int severity() const noexcept { return sev; }
};

struct actuator_result {
    int tag = 0;
    static actuator_result applied(brake_cmd c) noexcept {
        return actuator_result{c.severity()};
    }
    static actuator_result none() noexcept { return actuator_result{0}; }
    static actuator_result emergency() noexcept {
        return actuator_result{-1};
    }
};

struct channel_t {};

struct brake_controller {
    channel_t ch{};
    auto realtime_ctx() const {
        return active_thread_pool()->get_scheduler();
    }
    channel_t& channel() noexcept { return ch; }
};

struct sensor_array {
    auto lidar_ctx() const {
        return active_thread_pool()->get_scheduler();
    }
    auto radar_ctx() const {
        return active_thread_pool()->get_scheduler();
    }
    auto camera_ctx() const {
        return active_thread_pool()->get_scheduler();
    }
    sensor_handle_t lidar() const noexcept { return {1}; }
    sensor_handle_t radar() const noexcept { return {2}; }
    sensor_handle_t camera() const noexcept { return {3}; }
};

namespace tree {

struct Node {
    int value = 0;
    Node const* left_ = nullptr;
    Node const* right_ = nullptr;

    Node const* left() const noexcept { return left_; }
    Node const* right() const noexcept { return right_; }
};

using NodePtr = Node const*;

} // namespace tree

inline pool_t pool{};
inline pool_t io_ctx{};
inline caller_ex_t caller_ex{};
inline source_ctx_t source_ctx{};
inline target_ex_t target_ex{};
inline caller_env_t caller_env{};
inline socket_t socket{};
inline buffer_t buf{};
inline endpoint_t endpoint{};
inline stmt_t stmt{};
inline work_queue_t work_queue{};
inline db_t db{};
inline txn_t txn{};
inline int user_id = 42;
inline std::string url_a = "https://example.org/a.json";
inline std::string url_b = "https://example.org/b.bin";
inline std::string path = "config.json";
inline std::allocator<std::byte> pool_alloc{};
inline std::chrono::milliseconds deadline{25};
inline url my_url{};

inline auto query_database(stmt_t) {
    using v_sndr = exec::variant_sender<
        decltype(just(row{})),
        decltype(just(0))>;
    return v_sndr{just(row{7})};
}

inline std::optional<int> try_compute() { return std::nullopt; }
inline std::optional<std::string> try_compute_str() {
    return std::nullopt;
}
inline std::string recover_str() { return "recovered"; }

inline int handle_request() { return 200; }
inline int handle(request r) { return r.id + 1; }

inline auto async_read(socket_t, buffer_t) {
    return just(raw_data{11});
}
inline auto async_read(sensor_handle_t h) {
    return just(raw_data{h.kind});
}
template <class Cb>
void async_read(socket_t, buffer_t, Cb&& cb) {
    std::forward<Cb>(cb)(raw_data{11});
}

inline auto async_write(socket_t, int) { return just(); }
inline auto async_write(channel_t&, brake_cmd) { return just(); }
inline auto async_connect(socket_t, endpoint_t) {
    return just_error(
        std::make_error_code(std::errc::connection_refused));
}

inline int parse(raw_data d) { return d.sample * 2; }
inline int parse(buffer_t) { return 22; }

inline auto some_operation() { return just(99); }
template <class Cb>
void async_some_operation(Cb&& cb) {
    std::forward<Cb>(cb)(99);
}

template <class T>
void deliver(T&&) {}

template <class T>
auto stage_to_host(T&& x) {
    return std::forward<T>(x);
}

inline int load_config() { return 1; }

inline auto process_file(std::string const&) {
    return read_env(std::get_allocator)
         | then([](auto) { return 1; });
}
inline int process_file(
        std::string const&,
        std::allocator<std::byte>) {
    return 1;
}

inline auto commit_transaction(db_t, txn_t) {
    return read_env(std::get_stop_token)
         | then([](auto tok) { return !tok.stop_possible(); });
}
inline void commit_transaction(db_t, txn_t, std::stop_token) {}

inline auto fetch_user(int id) { return just(user_t{id}); }
inline user_t fetch_user(int id, std::stop_token) { return {id}; }

inline auto fetch_orders(int) { return just(orders_t{3}); }
inline orders_t fetch_orders(int, std::stop_token) { return {3}; }

inline auto fetch_preferences(int) { return just(prefs_t{true}); }
inline prefs_t fetch_preferences(int, std::stop_token) {
    return {true};
}

inline profile_type build_profile(
        user_t u,
        orders_t o,
        prefs_t p) {
    return profile_type{u.id + o.count + (p.dark_mode ? 1 : 0)};
}

inline auto fetch_json(std::string const&) {
    using v_sndr = exec::variant_sender<
        decltype(just(json_t{})),
        decltype(just(0))>;
    return v_sndr{just(json_t{200})};
}
inline auto fetch_binary(std::string const&) {
    using v_sndr = exec::variant_sender<
        decltype(just(bin_t{})),
        decltype(just(0))>;
    return v_sndr{just(bin_t{64})};
}

inline std::variant<std::tuple<json_t>, std::tuple<int>>
fetch_json_variant(std::string const&) {
    return std::tuple<json_t>{json_t{200}};
}
inline std::variant<std::tuple<bin_t>, std::tuple<int>>
fetch_binary_variant(std::string const&) {
    return std::tuple<bin_t>{bin_t{64}};
}

template <class A, class B>
combined_t combine(A const&, B const&) {
    return combined_t{1};
}

inline auto dequeue(work_queue_t) { return just(item_type{5}); }

inline auto timed_operation(std::chrono::milliseconds) {
    return just_stopped();
}

inline int compute_score(record_t const& r) { return r.id * 10; }
inline int transform(int x) { return x + 1; }
inline int apply_filter(int x) { return x * 2; }

inline auto process_batch(batch_t) { return just(); }
inline auto handle_connection(conn_t&) { return just(); }
inline auto fetch_data(data_key_t k) { return just(k.k * 21); }

inline int process(int d) { return d * 2; }
inline void process(buffer_t) {}
inline void process(buffer_t, std::size_t) {}
inline void cleanup(std::size_t) {}
inline auto async_op() { return just(); }

template <class... Args>
void log(char const*, Args&&...) {}

inline auto async_fetch(url) { return just(response_t{}); }
inline std::string compress(std::string s) { return s + ".gz"; }
inline bool store(std::string const& s) { return !s.empty(); }

inline lidar_t decode_lidar(raw_data r) { return {r.sample}; }
inline radar_t decode_radar(raw_data r) { return {r.sample}; }
inline camera_t decode_camera(raw_data r) { return {r.sample}; }
inline sensor_data fuse(lidar_t l, radar_t r, camera_t c) {
    return {l.v + r.v + c.v};
}
inline obstacle_set detect_obstacles(
        sensor_data d,
        vehicle_state const& s) {
    return {d.fused + (s.speed > 0 ? 1 : 0)};
}

} // namespace domain

using namespace domain;

// =====================================================================
// Section 2: Value Lifting (just, just_error, just_stopped,
//            sync_wait, sync_wait_with_variant)
// =====================================================================
namespace sec2 {

std::optional<std::variant<std::tuple<row>, std::tuple<int>>>
query_database_sync(stmt_t) {
    return std::variant<std::tuple<row>, std::tuple<int>>{
        std::tuple<row>{row{7}}};
}

void run() {
    // 2.1 just
    {
        auto sndr = just(42);
        auto [v_out] = sync_wait(std::move(sndr)).value();
        int v = 42;
        assert(v_out == v);
    }

    // 2.2 just_error
    {
        auto sndr = just_error(
            std::make_error_code(
                std::errc::invalid_argument));
        using maybe_int_sender = exec::variant_sender<
            decltype(just(0)),
            decltype(sndr)>;
        bool caught_sender = false;
        try {
            (void)sync_wait(maybe_int_sender{std::move(sndr)});
        } catch (std::system_error const& e) {
            caught_sender =
                (e.code() == std::errc::invalid_argument);
        }
        assert(caught_sender);

        bool caught_equiv = false;
        try {
            throw std::system_error(
                std::make_error_code(
                    std::errc::invalid_argument));
        } catch (std::system_error const& e) {
            caught_equiv =
                (e.code() == std::errc::invalid_argument);
        }
        assert(caught_equiv);
    }

    // 2.3 just_stopped
    {
        auto sndr = just_stopped();
        using maybe_int_sender = exec::variant_sender<
            decltype(just(0)),
            decltype(sndr)>;
        auto out = sync_wait(maybe_int_sender{std::move(sndr)});
        assert(!out.has_value());
        assert(!try_compute().has_value());
    }

    // 2.4 sync_wait
    {
        auto [result] =
            sync_wait(just(42)).value();
        assert(result == 42);
        {
            int result = 42;
            assert(result == 42);
        }
    }

    // 2.5 sync_wait_with_variant
    {
        auto result = sync_wait_with_variant(
            query_database(stmt));
        assert(result.has_value());
        {
            std::optional<
                std::variant<std::tuple<row>,
                             std::tuple<int>>>
                result = query_database_sync(stmt);
            assert(result.has_value());
        }
    }
}

} // namespace sec2

// =====================================================================
// Section 3: Transformation (then, upon_error, upon_stopped)
// =====================================================================
namespace sec3 {

void run() {
    // 3.1 then
    {
        auto sndr = just(3, 4)
                  | then([](int a, int b) {
                        return a * a + b * b;
                    });
        auto [val] = sync_wait(std::move(sndr)).value();
        int result = 3 * 3 + 4 * 4;
        assert(val == 25 && val == result);
    }

    // 3.2 upon_error
    {
        auto sndr = just_error(
                std::make_error_code(
                    std::errc::connection_reset))
              | upon_error([](std::error_code ec) {
                    return -1;
                });
        auto [val] = sync_wait(std::move(sndr)).value();

        int result;
        try {
            throw std::system_error(
                std::make_error_code(
                    std::errc::connection_reset));
        } catch (std::system_error const&) {
            result = -1;
        }
        assert(val == -1 && val == result);
    }

    // 3.3 upon_stopped
    {
        auto sndr = just_stopped()
                  | upon_stopped([] {
                        return 0;
                    });
        auto [val] = sync_wait(std::move(sndr)).value();

        std::optional<int> maybe = try_compute();
        int result = maybe.value_or(0);
        assert(val == 0 && val == result);
    }
}

} // namespace sec3

// =====================================================================
// Section 4: Monadic Composition (let_value, let_error, let_stopped)
// =====================================================================
namespace sec4 {

void run() {
    // 4.1 let_value
    {
        auto sndr = just(std::string("hello"))
                  | let_value([](std::string s) {
                        return just(s + " world")
                             | then([](std::string r) {
                                   return r.size();
                               });
                    });
        auto [val] = sync_wait(std::move(sndr)).value();

        std::string s = "hello";
        s += " world";
        std::size_t result = s.size();
        assert(val == 11 && val == result);
    }

    // 4.2 let_error
    {
        auto sndr = just_error(
                std::make_error_code(
                    std::errc::timed_out))
              | let_error([](std::error_code ec) {
                    return just(ec.message());
                });
        auto [val] = sync_wait(std::move(sndr)).value();

        std::string result;
        try {
            throw std::system_error(
                std::make_error_code(
                    std::errc::timed_out));
        } catch (std::system_error const& e) {
            result = e.code().message();
        }
        assert(val == result);
    }

    // 4.3 let_stopped
    {
        auto sndr = just_stopped()
                  | let_stopped([] {
                        return just(
                            std::string("recovered"));
                    });
        auto [val] = sync_wait(std::move(sndr)).value();

        std::optional<std::string> maybe =
            try_compute_str();
        std::string result = maybe
            ? *maybe
            : recover_str();
        assert(val == "recovered" && val == result);
    }
}

} // namespace sec4

// =====================================================================
// Section 5: Execution Contexts (schedule, starts_on, continues_on,
//            on, affine, schedule_from)
// =====================================================================
namespace sec5 {

void run() {
    domain::pool_t pool{};
    domain::caller_ex_t caller_ex{};
    domain::request request{10};

    // 5.1 schedule
    {
        auto sndr = schedule(pool.get_scheduler())
                  | then([] {
                        return handle_request();
                    });
        auto [v] = sync_wait(std::move(sndr)).value();
        assert(v == 200);

        pool.post([&] {
            handle_request();
        });
    }

    // 5.2 starts_on
    {
        auto sndr = starts_on(
            pool.get_scheduler(),
            just(request) | then([](auto req) {
                return handle(req);
            }));
        auto [v] = sync_wait(std::move(sndr)).value();
        assert(v == 11);

        pool.post([request] {
            auto result = handle(request);
        });
    }

    // 5.3 continues_on
    {
        auto sndr =
            starts_on(io_ctx.get_scheduler(),
                      async_read(socket, buf))
          | continues_on(pool.get_scheduler())
          | then([](auto data) {
                return parse(data);
            });
        auto [v] = sync_wait(std::move(sndr)).value();
        assert(v == 22);

        async_read(socket, buf,
            [&pool](auto data) {
                pool.post(
                    [d = std::move(data)] {
                        auto result = parse(d);
                    });
            });
    }

    // 5.4 on (both direct and pipeable closure forms)
    {
        auto sndr = on(
            pool.get_scheduler(),
            just(request) | then([](auto req) {
                return handle(req);
            }));
        auto [v] = sync_wait(std::move(sndr)).value();
        assert(v == 11);

        auto sndr_closure =
            schedule(io_ctx.get_scheduler())
          | on(pool.get_scheduler(),
               then([] { return handle_request(); }));
        auto [v2] = sync_wait(std::move(sndr_closure)).value();
        assert(v2 == 200);

        pool.post([request, caller_ex] {
            auto result = handle(request);
            caller_ex.post([result] {
                deliver(result);
            });
        });
    }

    // 5.5 affine
    {
        auto sndr = some_operation()
                  | affine;
        auto [v] = sync_wait(std::move(sndr)).value();
        assert(v == 99);

        async_some_operation([caller_ex](auto res) {
            if (caller_ex.running_in_this_thread())
                deliver(std::move(res));
            else
                caller_ex.post(
                    [r = std::move(res)]() mutable {
                        deliver(std::move(r));
                    });
        });
    }

    // 5.6 schedule_from
    {
        auto sndr = schedule_from(
            async_read(socket, buf));
        auto [d] = sync_wait(std::move(sndr)).value();
        assert(d.sample == 11);

        source_ctx.on_complete(
            [&](auto&& outcome) {
                auto host_copy =
                    stage_to_host(outcome);
                target_ex.post(
                    [h = std::move(host_copy)] {
                        deliver(h);
                    });
            });
    }
}

} // namespace sec5

// =====================================================================
// Section 6: Environment (read_env, write_env, unstoppable)
// =====================================================================
namespace sec6 {

void run() {
    // 6.1 read_env
    {
        auto sndr = read_env(get_scheduler)
                  | let_value([](auto sch) {
                        return schedule(sch)
                             | then([] {
                                   return load_config();
                               });
                    });
        auto [v] = sync_wait(std::move(sndr)).value();
        assert(v == 1);

        auto sch = caller_env.scheduler;
        sch.post([] {
            auto config = load_config();
        });
    }

    // 6.2 write_env
    {
        auto sndr = write_env(
            process_file(path),
            prop(std::get_allocator,
                 pool_alloc));
        auto [v] = sync_wait(std::move(sndr)).value();
        auto result = process_file(path, pool_alloc);
        assert(v == 1 && v == result);
    }

    // 6.3 unstoppable
    {
        auto sndr = unstoppable(
            commit_transaction(db, txn));
        auto [shielded] = sync_wait(std::move(sndr)).value();
        assert(shielded);

        commit_transaction(db, txn, std::stop_token{});
    }
}

} // namespace sec6

// =====================================================================
// Section 7: Structured Concurrency (when_all, when_all_with_variant)
// =====================================================================
namespace sec7 {

void run() {
    // 7.1 when_all
    {
        auto sndr = when_all(
            fetch_user(user_id),
            fetch_orders(user_id),
            fetch_preferences(user_id))
          | then([](auto user, auto orders,
                    auto prefs) {
                return build_profile(
                    user, orders, prefs);
            });
        auto [prof] = sync_wait(std::move(sndr)).value();

        std::stop_source stop;
        auto f_user = std::async(
            std::launch::async, [&] {
                return fetch_user(
                    user_id, stop.get_token());
            });
        auto f_orders = std::async(
            std::launch::async, [&] {
                return fetch_orders(
                    user_id, stop.get_token());
            });
        auto f_prefs = std::async(
            std::launch::async, [&] {
                return fetch_preferences(
                    user_id, stop.get_token());
            });
        profile_type profile;
        try {
            profile = build_profile(
                f_user.get(),
                f_orders.get(),
                f_prefs.get());
        } catch (...) {
            stop.request_stop();
            throw;
        }
        assert(prof.total == profile.total);
    }

    // 7.2 when_all_with_variant
    {
        auto sndr = when_all_with_variant(
            fetch_json(url_a),
            fetch_binary(url_b))
          | then([](auto json_var, auto bin_var) {
                return combine(json_var, bin_var);
            });
        auto [comb] = sync_wait(std::move(sndr)).value();

        auto f_json = std::async(
            std::launch::async, [&] {
                return fetch_json_variant(url_a);
            });
        auto f_bin = std::async(
            std::launch::async, [&] {
                return fetch_binary_variant(
                    url_b);
            });
        auto result = combine(
            f_json.get(), f_bin.get());
        assert(comb.ok == result.ok);
    }
}

} // namespace sec7

// =====================================================================
// Section 8: Signal Adaptation (into_variant, stopped_as_optional,
//            stopped_as_error)
// =====================================================================
namespace sec8 {

std::variant<std::tuple<row>, std::tuple<int>>
query_database_sync(stmt_t) {
    return std::tuple<row>{row{7}};
}

namespace equiv_8_2 {
struct sync_queue_t {};
inline sync_queue_t work_queue{};
std::optional<item_type> dequeue(sync_queue_t) {
    return item_type{5};
}
void check() {
    auto item = dequeue(work_queue);
    assert(item.has_value() && item->v == 5);
}
} // namespace equiv_8_2

namespace equiv_8_3 {
std::optional<int> timed_operation(std::chrono::milliseconds) {
    return std::nullopt;
}
void check() {
    bool threw = false;
    try {
        auto result = timed_operation(deadline);
        if (!result)
            throw std::system_error(
                std::make_error_code(
                    std::errc::timed_out));
    } catch (std::system_error const& e) {
        threw = (e.code() == std::errc::timed_out);
    }
    assert(threw);
}
} // namespace equiv_8_3

void run() {
    // 8.1 into_variant
    {
        auto sndr = query_database(stmt)
                  | into_variant;
        auto [v] = sync_wait(std::move(sndr)).value();
        std::variant<std::tuple<row>, std::tuple<int>>
            result = query_database_sync(stmt);
        assert(std::holds_alternative<std::tuple<row>>(v) &&
            std::holds_alternative<std::tuple<row>>(result));
    }

    // 8.2 stopped_as_optional
    {
        auto sndr = dequeue(work_queue)
                  | stopped_as_optional;
        auto [opt] = sync_wait(std::move(sndr)).value();
        assert(opt.has_value() && opt->v == 5);

        using stoppable_item_sender = exec::variant_sender<
            decltype(just(item_type{0})),
            decltype(just_stopped())>;
        auto stopped_sndr =
            stoppable_item_sender{just_stopped()}
          | stopped_as_optional;
        auto [empty_opt] =
            sync_wait(std::move(stopped_sndr)).value();
        assert(!empty_opt.has_value());

        equiv_8_2::check();
    }

    // 8.3 stopped_as_error
    {
        auto sndr = timed_operation(deadline)
                  | stopped_as_error(
                        std::make_error_code(
                            std::errc::timed_out));
        auto recovered = std::move(sndr)
            | upon_error([](auto e) {
                  if constexpr (std::same_as<
                          decltype(e), std::error_code>)
                      return e == std::errc::timed_out ? 1 : 0;
                  else
                      return 0;
              });
        auto [ok] = sync_wait(std::move(recovered)).value();
        assert(ok == 1);

        equiv_8_3::check();
    }
}

} // namespace sec8

// =====================================================================
// Section 9: Data Parallelism (bulk, bulk_chunked, bulk_unchunked)
// =====================================================================
namespace sec9 {

void run() {
    // 9.1 bulk
    {
        std::vector<record_t> records{{1, 0}, {2, 0}, {3, 0}, {4, 0}};
        auto sndr = just(records)
                  | bulk(
                        std::execution::par,
                        records.size(),
                        [](std::size_t i,
                           auto& recs) {
                            recs[i].score =
                                compute_score(
                                    recs[i]);
                        });
        auto [out] = sync_wait(std::move(sndr)).value();

        std::for_each(std::execution::par,
            records.begin(), records.end(),
            [](auto& r) {
                r.score = compute_score(r);
            });
        assert(out[3].score == 40 && records[3].score == 40);
    }

    // 9.2 bulk_chunked
    {
        std::vector<int> data{1, 2, 3, 4};
        auto sndr = just(data)
                  | bulk_chunked(
                        std::execution::par,
                        data.size(),
                        [](std::size_t begin,
                           std::size_t end,
                           auto& d) {
                            for (std::size_t i =
                                     begin;
                                 i < end; ++i)
                                d[i] =
                                    transform(d[i]);
                        });
        auto [out] = sync_wait(std::move(sndr)).value();

        std::for_each(std::execution::par,
            data.begin(), data.end(),
            [](auto& x) { x = transform(x); });
        assert(out == data);
    }

    // 9.3 bulk_unchunked
    {
        std::vector<int> pixels{2, 4, 6, 8};
        auto sndr = just(pixels)
                  | bulk_unchunked(
                        std::execution::par,
                        pixels.size(),
                        [](std::size_t i,
                           auto& px) {
                            px[i] =
                                apply_filter(px[i]);
                        });
        auto [out] = sync_wait(std::move(sndr)).value();

        std::for_each(std::execution::par,
            pixels.begin(), pixels.end(),
            [](auto& p) { p = apply_filter(p); });
        assert(out == pixels);
    }
}

} // namespace sec9

// =====================================================================
// Section 10: Async Scopes (associate, spawn, spawn_future)
// =====================================================================
namespace sec10 {

struct scope_guard_mock {
    void release() noexcept {}
};

struct sync_scope_mock {
    scope_guard_mock acquire_guard() noexcept { return {}; }
    void wait_all() noexcept {}
};

template <class F1, class F2>
void run_and_join(F1&& f1, F2&& f2) {
    std::forward<F1>(f1)();
    std::forward<F2>(f2)();
}

namespace equiv_10_3 {
struct sync_key_t { int k = 2; };
int fetch_data(sync_key_t k) { return k.k * 21; }
int check() {
    sync_key_t key{2};
    auto future = std::async(
        std::launch::async,
        [&] { return fetch_data(key); });
    auto result = process(future.get());
    return result;
}
} // namespace equiv_10_3

void run() {
    batch_t a{1}, b{2};
    std::vector<conn_t> accepted_connections{{10}, {11}, {12}};
    data_key_t key{2};

    // 10.1 associate
    {
        counting_scope scope;
        auto token = scope.get_token();

        auto task_a = associate(
            starts_on(pool.get_scheduler(),
                      process_batch(a)),
            token);
        auto task_b = associate(
            starts_on(pool.get_scheduler(),
                      process_batch(b)),
            token);
        sync_wait(when_all(
            std::move(task_a),
            std::move(task_b)));
        sync_wait(scope.join());

        {
            sync_scope_mock scope;
            auto guard_a = scope.acquire_guard();
            auto guard_b = scope.acquire_guard();
            run_and_join(
                [&] { process_batch(a); guard_a.release(); },
                [&] { process_batch(b); guard_b.release(); });
            scope.wait_all();
        }
    }

    // 10.2 spawn
    {
        counting_scope scope;
        auto token = scope.get_token();

        for (auto& conn : accepted_connections) {
            spawn(
                starts_on(pool.get_scheduler(),
                          handle_connection(conn)),
                token);
        }
        sync_wait(scope.join());

        std::latch done(
            accepted_connections.size());
        for (auto& conn : accepted_connections)
            pool.post([&conn, &done] {
                handle_connection(conn);
                done.count_down();
            });
        done.wait();
    }

    // 10.3 spawn_future
    {
        counting_scope scope;
        auto token = scope.get_token();

        auto sndr = spawn_future(
            starts_on(pool.get_scheduler(),
                      fetch_data(key)),
            token)
          | then([](auto data) {
                return process(data);
            });
        auto [val] = sync_wait(std::move(sndr)).value();
        sync_wait(scope.join());

        auto result = equiv_10_3::check();
        assert(val == 84 && val == result);
    }
}

} // namespace sec10

// =====================================================================
// Section 11: The task Coroutine Type
// =====================================================================
namespace sec11 {

// 11.1 task<T>
namespace sec11_1 {
task<int> the_answer() {
    co_return 42;
}

int main() {
    auto [v] =
        sync_wait(the_answer()).value();
    // v == 42
    assert(v == 42);
    return 0;
}
} // namespace sec11_1

// 11.2 co_await a Sender
task<int> add_one() {
    int v = co_await just(41);
    co_return v + 1;
}

// 11.3 task_scheduler
namespace sec11_3 {
task<void> work() {
    co_await async_read(socket, buf);
    // resumes on the task's scheduler
    process(buf);
}

int main() {
    (void)sync_wait(
        starts_on(pool.get_scheduler(),
                  work()));
    return 0;
}
} // namespace sec11_3

// 11.4 inline_scheduler
struct no_affinity {
    using start_scheduler_type = inline_scheduler;
};

task<void, no_affinity> fast_path() {
    co_await async_op();
}

// 11.5 Scheduler Affinity
task<void> affine_demo() {
    co_await async_read(socket, buf);
    auto result = parse(buf);
    co_await async_write(socket, result);
}

// 11.6 Allocator Support
namespace sec11_6 {
struct alloc_ctx {
    using allocator_type =
        std::pmr::polymorphic_allocator<
            std::byte>;
};

task<int, alloc_ctx> allocated_work(
        std::allocator_arg_t,
        std::pmr::polymorphic_allocator<
            std::byte>,
        int input) {
    co_return input * 2;
}

std::pmr::monotonic_buffer_resource pool;
auto sndr = allocated_work(
    std::allocator_arg,
    std::pmr::polymorphic_allocator<
        std::byte>{&pool},
    21);
} // namespace sec11_6

// 11.7 co_yield with_error(e) and Terminal co_return
struct error_env {
    using error_types =
        completion_signatures<
            set_error_t(std::error_code),
            set_error_t(
                std::exception_ptr)>;
};

task<void, error_env> validate(
        request const& req) {
    if (!req.valid())
        co_yield with_error(
            std::make_error_code(
                std::errc::invalid_argument));
    co_return;
}

#if !STDEXEC_NO_STDCPP_COROUTINE_RETURN_VOID_AND_VALUE()
task<void, error_env> validate_cpp29(
        request const& req) {
    if (req.cancelled())
        co_return with_stopped();
    if (!req.valid())
        co_return with_error(
            std::make_error_code(
                std::errc::invalid_argument));
    co_return;
}
#endif

// Non-void P4282R3 terminal co_return check (active today in C++23)
task<int, error_env> validate_cpp29_value(
        request const& req) {
    if (req.cancelled())
        co_return with_stopped();
    if (!req.valid())
        co_return with_error(
            std::make_error_code(
                std::errc::invalid_argument));
    co_return req.id;
}

// 11.8 Cancellation
task<void> check_cancel() {
    auto token = co_await
        read_env(std::get_stop_token);
    if (token.stop_requested())
        co_await just_stopped();
    co_return;
}

// 11.9 Error Channel Mapping
task<void> error_mapping_demo() {
    try {
        co_await async_connect(
            socket, endpoint);
    } catch (std::system_error const& e) {
        log("connect failed: {}",
            e.code().message());
    }
}

// 11.10 Compound Results
namespace compound {

struct compound_socket_t {};
struct compound_buffer_t {};
inline compound_socket_t socket{};
inline compound_buffer_t buf{};

inline auto async_read(compound_socket_t, compound_buffer_t) {
    return just(
        std::make_error_code(std::errc::connection_reset),
        std::size_t{32});
}
inline void process(compound_buffer_t, std::size_t) {}

task<void> read_with_status() {
    auto [ec, n] = co_await
        async_read(socket, buf);
    if (!ec) {
        process(buf, n);
    } else if (
            ec ==
            std::errc::connection_reset) {
        cleanup(n);
    }
}

struct io_result {
    std::error_code ec;
    std::size_t bytes;
};

struct io_error_env {
    using error_types =
        completion_signatures<
            set_error_t(io_result),
            set_error_t(
                std::exception_ptr)>;
};

task<void, io_error_env>
bundled_error() {
    auto [ec, n] = co_await
        async_read(socket, buf);
    if (ec)
        co_yield with_error(
            io_result{ec, n});
    process(buf, n);
}

} // namespace compound

// 11.11 Pipelines Inside Coroutines
task<std::string> fetch_and_transform(
        url u) {
    auto result = co_await (
        async_fetch(u)
      | then([](auto resp) {
            return resp.body();
        })
      | then([](auto body) {
            return compress(body);
        }));
    co_return result;
}

void run() {
    {
        assert(sec11_1::main() == 0);
    }
    {
        auto [v] = sync_wait(add_one()).value();
        assert(v == 42);
    }
    {
        assert(sec11_3::main() == 0);
    }
    {
        assert(sync_wait(fast_path()).has_value());
    }
    {
        assert(sync_wait(
            starts_on(pool.get_scheduler(),
                      affine_demo())).has_value());
    }
    {
        auto [v] = sync_wait(std::move(sec11_6::sndr)).value();
        assert(v == 42);
    }
    {
        request ok_req{10, true, false};
        assert(sync_wait(validate(ok_req)).has_value());

        request bad_req{10, false, false};
        auto recovered = validate(bad_req)
            | upon_error([](auto e) {
                  if constexpr (std::same_as<
                          decltype(e), std::error_code>)
                      assert(e == std::errc::invalid_argument);
              });
        assert(sync_wait(std::move(recovered)).has_value());

        request canceled_req{10, true, true};
        auto stopped_out =
            sync_wait(validate_cpp29_value(canceled_req));
        assert(!stopped_out.has_value());
    }
    {
        assert(sync_wait(check_cancel()).has_value());
        assert(sync_wait(error_mapping_demo()).has_value());
        assert(sync_wait(compound::read_with_status()).has_value());

        auto bundled = compound::bundled_error()
            | upon_error([](auto err) {
                  if constexpr (std::same_as<
                          decltype(err), compound::io_result>)
                      assert(err.bytes == 32);
              });
        assert(sync_wait(std::move(bundled)).has_value());
    }

    // 11.12 Tasks as Senders
    {
        auto sndr = fetch_and_transform(my_url)
                  | then([](std::string compressed) {
                        return store(compressed);
                    });
        auto [stored] =
            sync_wait(std::move(sndr)).value();
        assert(stored);
    }
}

} // namespace sec11

// =====================================================================
// Section 12: Composition (4-layer sensor/brake controller + equivalent)
// =====================================================================
namespace sec12 {

// 12.1 Sensor Fusion
task<sensor_data> read_sensors(
        sensor_array const& sensors) {
    auto [lidar, radar, camera] = co_await
        when_all(
            starts_on(
                sensors.lidar_ctx(),
                async_read(
                    sensors.lidar()))
            | then([](raw_data raw) {
                  return decode_lidar(raw);
              }),
            starts_on(
                sensors.radar_ctx(),
                async_read(
                    sensors.radar()))
            | then([](raw_data raw) {
                  return decode_radar(raw);
              }),
            starts_on(
                sensors.camera_ctx(),
                async_read(
                    sensors.camera()))
            | then([](raw_data raw) {
                  return decode_camera(raw);
              }));
    co_return fuse(lidar, radar, camera);
}

// 12.2 Collision Detection
auto collision_pipeline(
        sensor_array const& sensors,
        vehicle_state const& state) {
    return read_sensors(sensors)
         | then([state](
                    sensor_data data) {
               return detect_obstacles(
                   data, state);
           })
         | let_value(
               [](obstacle_set obstacles) {
                   if (obstacles.imminent())
                       return just(brake_cmd{
                           obstacles.severity()});
                   return just(
                       brake_cmd::none());
               });
}

// 12.3 Actuator Command
task<actuator_result> actuate_brakes(
        sensor_array const& sensors,
        vehicle_state const& state,
        brake_controller& brakes) {
    auto cmd = co_await
        collision_pipeline(sensors, state);
    if (cmd.severity() > 0) {
        co_await starts_on(
            brakes.realtime_ctx(),
            async_write(
                brakes.channel(), cmd));
        co_return
            actuator_result::applied(cmd);
    }
    co_return actuator_result::none();
}

// 12.4 Failover
auto safety_controller(
        sensor_array const& sensors,
        vehicle_state const& state,
        brake_controller& brakes,
        counting_scope& scope) {
    return associate(
        actuate_brakes(
            sensors, state, brakes)
      | let_error(
            [&brakes](std::exception_ptr) {
            return starts_on(
                brakes.realtime_ctx(),
                async_write(
                    brakes.channel(),
                    brake_cmd::emergency()))
              | then([] {
                    log("sensor failure, "
                        "emergency brake "
                        "applied");
                    return actuator_result
                        ::emergency();
                });
        })
      | upon_stopped([] {
            log("controller stopped");
            return
                actuator_result::none();
        }),
        scope.get_token());
}

// 12.5 The Equivalent Program
namespace equiv {

task<actuator_result> safety_controller(
        sensor_array const& sensors,
        vehicle_state const& state,
        brake_controller& brakes) {
    try {
        auto data = co_await
            read_sensors(sensors);
        auto obs =
            detect_obstacles(data, state);
        if (obs.imminent()) {
            auto cmd =
                brake_cmd{obs.severity()};
            co_await starts_on(
                brakes.realtime_ctx(),
                async_write(
                    brakes.channel(), cmd));
            co_return
                actuator_result::applied(
                    cmd);
        }
        co_return actuator_result::none();
    } catch (...) {}
    // co_await cannot appear in catch
    co_await starts_on(
        brakes.realtime_ctx(),
        async_write(
            brakes.channel(),
            brake_cmd::emergency()));
    log("sensor failure, "
        "emergency brake applied");
    co_return
        actuator_result::emergency();
}

} // namespace equiv

void run() {
    sensor_array sensors{};
    vehicle_state state{30};
    brake_controller brakes{};
    counting_scope scope;

    auto [res1] = sync_wait(
        safety_controller(
            sensors, state, brakes, scope)).value();
    sync_wait(scope.join());

    auto [res2] = sync_wait(
        equiv::safety_controller(
            sensors, state, brakes)).value();
    assert(res1.tag > 0 && res1.tag == res2.tag);
}

} // namespace sec12

// =====================================================================
// Section 13: Real-World Examples (Backtracker, retry, P4223R2 function)
// =====================================================================
namespace sec13_1 {

template <class... Sigs>
using any_sender_of =
    exec::any_sender<
        exec::any_receiver<
            completion_signatures<
                Sigs...>>>;

using any_node_sender = any_sender_of<
    set_value_t(tree::NodePtr),
    set_stopped_t(),
    set_error_t(std::exception_ptr)>;

auto search_tree(
        auto test,
        tree::NodePtr tree,
        scheduler auto sch,
        any_node_sender&& fail)
    -> any_node_sender {
    if (tree == nullptr)
        return std::move(fail);
    if (test(tree))
        return just(tree);
    return schedule(sch)
      | let_value(
            [=, fail = std::move(fail)]()
                mutable {
            return search_tree(
                test,
                tree->left(),
                sch,
                schedule(sch)
                  | let_value(
                        [=, fail =
                            std::move(fail)]()
                            mutable {
                        return search_tree(
                            test,
                            tree->right(),
                            sch,
                            std::move(fail));
                    }));
        });
}

namespace equiv {

auto search_tree(auto test,
        tree::NodePtr node)
    -> tree::NodePtr {
    if (node == nullptr)
        return nullptr;
    if (test(node))
        return node;
    if (auto found = search_tree(
            test, node->left()))
        return found;
    return search_tree(
        test, node->right());
}

} // namespace equiv

void run() {
    tree::Node n4{4, nullptr, nullptr};
    tree::Node n5{5, nullptr, nullptr};
    tree::Node n6{6, nullptr, nullptr};
    tree::Node n7{7, nullptr, nullptr};
    tree::Node n2{2, &n4, &n5};
    tree::Node n3{3, &n6, &n7};
    tree::Node root{1, &n2, &n3};

    auto pred = [](tree::NodePtr p) {
        return p != nullptr && p->value == 6;
    };

    auto sch = pool.get_scheduler();
    any_node_sender not_found =
        schedule(sch) | then([]() -> tree::NodePtr { return nullptr; });

    auto [found_async] = sync_wait(
        search_tree(pred, &root, sch, std::move(not_found))).value();
    auto found_sync = equiv::search_tree(pred, &root);

    assert(found_async == &n6);
    assert(found_sync == &n6);
}

} // namespace sec13_1

namespace sec13_2 {

template <class Fun>
    requires std::is_nothrow_move_constructible_v<
        Fun>
struct _conv {
    Fun f_;
    explicit _conv(Fun f) noexcept
        : f_(static_cast<Fun&&>(f)) {}
    operator std::invoke_result_t<Fun>() && {
        return static_cast<Fun&&>(f_)();
    }
};

template <class S, class R>
struct _op;

template <class S, class R>
struct _retry_receiver
    : exec::receiver_adaptor<
          _retry_receiver<S, R>> {
    _op<S, R>* o_;

    auto base() && noexcept -> R&& {
        return static_cast<R&&>(o_->r_);
    }
    auto base() const& noexcept
        -> R const& {
        return o_->r_;
    }
    explicit _retry_receiver(
        _op<S, R>* o) : o_(o) {}

    template <class Error>
    void set_error(Error&&) && noexcept {
        o_->_retry();
    }
};

template <class S, class R>
struct _op {
    using operation_state_concept =
        stdexec::operation_state_tag;
    S s_;
    R r_;
    std::optional<connect_result_t<
        S&, _retry_receiver<S, R>>> o_;

    _op(S s, R r)
        : s_(static_cast<S&&>(s))
        , r_(static_cast<R&&>(r))
        , o_{_connect()} {}
    _op(_op&&) = delete;

    auto _connect() noexcept {
        return _conv{[this] {
            return stdexec::connect(
                s_,
                _retry_receiver<S, R>{
                    this});
        }};
    }

    void _retry() noexcept {
        STDEXEC_TRY {
            o_.emplace(_connect());
            stdexec::start(*o_);
        }
        STDEXEC_CATCH_ALL {
            stdexec::set_error(
                static_cast<R&&>(r_),
                std::current_exception());
        }
    }

    void start() & noexcept {
        stdexec::start(*o_);
    }
};

template <class S>
struct _retry_sender {
    using sender_concept =
        stdexec::sender_tag;
    S s_;

    explicit _retry_sender(S s)
        : s_(static_cast<S&&>(s)) {}

    template <class... Args>
    using _error =
        completion_signatures<>;
    template <class... Args>
    using _value =
        completion_signatures<
            set_value_t(Args...)>;

    template <class Self, class... Env>
    static consteval auto
    get_completion_signatures()
        -> stdexec::__transform_completion_signatures_t<
            completion_signatures_of_t<
                S&, Env...>,
            completion_signatures<
                set_error_t(
                    std::exception_ptr)>,
            _value, _error> {
        return {};
    }

    template <class R>
    auto connect(R r) &&
        -> _op<S, R> {
        return {
            static_cast<S&&>(s_),
            static_cast<R&&>(r)};
    }

    auto get_env() const noexcept
        -> env_of_t<S const&> {
        return stdexec::get_env(s_);
    }
};

template <class S>
auto retry(S s) -> sender auto {
    return _retry_sender{
        static_cast<S&&>(s)};
}

namespace equiv {

template <class T, class F>
auto retry(F make_sender) -> task<T> {
    for (;;) {
        auto sndr = make_sender();
        try {
            if constexpr (
                std::is_void_v<T>) {
                co_await std::move(sndr);
                co_return;
            } else {
                co_return co_await
                    std::move(sndr);
            }
        } catch (...) {}
    }
}

} // namespace equiv

struct flaky_sender {
    using sender_concept = sender_tag;
    using completion_signatures =
        std::execution::completion_signatures<
            set_value_t(int),
            set_error_t(std::error_code)>;

    int* attempts;

    template <class R>
    struct op {
        using operation_state_concept = operation_state_tag;
        int* attempts;
        R rcvr;

        void start() & noexcept {
            if (++(*attempts) < 3) {
                set_error(
                    std::move(rcvr),
                    std::make_error_code(std::errc::timed_out));
            } else {
                set_value(std::move(rcvr), 77);
            }
        }
    };

    template <class R>
    op<R> connect(R r) const& noexcept {
        return {attempts, std::move(r)};
    }

    template <class R>
    op<R> connect(R r) && noexcept {
        return {attempts, std::move(r)};
    }
};

void run() {
    int attempts_a = 0;
    auto [v1] = sync_wait(
        retry(flaky_sender{&attempts_a})).value();
    assert(attempts_a == 3 && v1 == 77);

    int attempts_b = 0;
    auto [v2] = sync_wait(
        equiv::retry<int>([&] {
            return flaky_sender{&attempts_b};
        })).value();
    assert(attempts_b == 3 && v2 == 77);
}

} // namespace sec13_2

namespace sec13_3 {

struct kv_store {
    virtual ~kv_store() = default;
    virtual function<
        sender_tag(std::string) const &,
        completion_signatures<
            set_value_t(
                std::optional<
                    std::string>),
            set_error_t(
                std::exception_ptr),
            set_stopped_t()>>
    get(std::string key) const = 0;
};

auto lookup_in(
    kv_store const& store,
    std::string key,
    std::pmr::memory_resource& frames)
{
    return write_env(
        store.get(std::move(key)),
        prop(
            get_frame_allocator,
            std::pmr::polymorphic_allocator<>{
                &frames}));
}

class mem_kv_store final : public kv_store {
    std::string hit_key_ = "alpha";
    std::string hit_val_ = "bravo";

    using get_fn = function<
        sender_tag(std::string) const &,
        completion_signatures<
            set_value_t(std::optional<std::string>),
            set_error_t(std::exception_ptr),
            set_stopped_t()>>;

public:
    get_fn get(std::string key) const override {
        return get_fn{
            *this,
            std::move(key),
            [](mem_kv_store const& self, std::string k) {
                return schedule(pool.get_scheduler())
                     | then([&self, k = std::move(k)]()
                           -> std::optional<std::string> {
                           if (k == self.hit_key_)
                               return self.hit_val_;
                           return std::nullopt;
                       });
            }};
    }
};

void run() {
    std::array<std::byte, 4096> arena{};
    std::pmr::monotonic_buffer_resource frames{
        arena.data(), arena.size(), std::pmr::null_memory_resource()};

    mem_kv_store store_impl;
    auto [hit] = sync_wait(
        lookup_in(store_impl, "alpha", frames)).value();
    auto [miss] = sync_wait(
        lookup_in(store_impl, "missing", frames)).value();

    assert(hit.has_value() && *hit == "bravo");
    assert(!miss.has_value());
}

} // namespace sec13_3

int main() {
    exec::static_thread_pool tp{2};
    domain::active_thread_pool() = &tp;

    sec2::run();
    sec3::run();
    sec4::run();
    sec5::run();
    sec6::run();
    sec7::run();
    sec8::run();
    sec9::run();
    sec10::run();
    sec11::run();
    sec12::run();
    sec13_1::run();
    sec13_2::run();
    sec13_3::run();

    domain::active_thread_pool() = nullptr;
    std::printf(
        "All P4014R3 sections (2 through 13.3) compiled and passed.\n");
    return 0;
}




