// P4513R0 Verification Suite: One Continuation Handle at the Reactor Boundary
//
// Compiles and executes all code examples and static_assert checks in P4513R0
// against RobertLeahy/stdexec (branch jm_20261205, commit 272bc3c),
// Boost.Capy (commit f32b0d1), and Boost.Corosio (commit d9c558c).
//
// Build on Linux (kernel >= 6.11 headers, >= 6.6 runtime, liburing >= 2.5):
//   g++ -std=c++23 -O2 -pthread -DBOOST_COROSIO_HAVE_LIBURING=1
//       -I<stdexec>/include -I<corosio>/include -I<capy>/include
//       -I<corosio>/example/execution p4513r0-reactor-continuations.cpp
//       <build>/libboost_corosio.a <build>/_deps/capy/libboost_capy.a -luring
//
//   clang++ -std=c++23 -O2 -pthread -DBOOST_COROSIO_HAVE_LIBURING=1
//       -I<stdexec>/include -I<corosio>/include -I<capy>/include
//       -I<corosio>/example/execution p4513r0-reactor-continuations.cpp
//       <build>/libboost_corosio.a <build>/_deps/capy/libboost_capy.a -luring

#include <corosio_exec.hpp>

#include <boost/capy.hpp>
#include <boost/capy/ex/immediate.hpp>
#include <boost/capy/ex/recycling_memory_resource.hpp>
#include <boost/capy/io/any_read_stream.hpp>
#include <boost/capy/io/any_stream.hpp>
#include <boost/capy/io/read.hpp>
#include <boost/corosio/backend.hpp>
#include <boost/corosio/local_connect_pair.hpp>
#include <boost/corosio/local_stream_socket.hpp>
#include <boost/corosio/tls_stream.hpp>

#include <exec/completion_behavior.hpp>
#include <exec/env.hpp>
#include <exec/exit_scope_sender.hpp>
#include <exec/function.hpp>
#include <exec/get_frame_allocator.hpp>
#include <exec/io_uring/context.hpp>
#include <exec/io_uring/file_descriptor.hpp>
#include <exec/io_uring/read.hpp>
#include <exec/io_uring/read_some.hpp>
#include <exec/io_uring/socket_object.hpp>
#include <exec/io_uring/write.hpp>
#include <exec/io_uring/write_some.hpp>
#include <exec/lifetime.hpp>
#include <exec/object.hpp>
#include <exec/repeat_until.hpp>
#include <exec/started_by.hpp>
#include <exec/stopped_by.hpp>
#include <exec/sync_object.hpp>
#include <exec/variant_sender.hpp>
#include <stdexec/execution.hpp>

#include <array>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <memory_resource>
#include <new>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#if defined(__clang__)
#  define P4513_MUSTTAIL [[clang::musttail]]
#  define P4513_NOINLINE [[gnu::noinline]]
#else
#  define P4513_MUSTTAIL [[gnu::musttail]]
#  define P4513_NOINLINE [[gnu::noinline]]
#endif

namespace capy = boost::capy;
namespace corosio = boost::corosio;
namespace ex = STDEXEC;
namespace io_uring = exec::io_uring;

// ============================================================================
// Thread-scoped global ::operator new auditor
// ============================================================================

namespace alloc_audit {

inline thread_local bool armed = false;
inline thread_local std::size_t count = 0;

struct scoped_new_audit {
    bool prev_armed_;
    std::size_t start_count_;

    scoped_new_audit() noexcept
        : prev_armed_(armed)
        , start_count_(count) {
        armed = true;
    }

    ~scoped_new_audit() {
        armed = prev_armed_;
    }

    std::size_t allocations() const noexcept {
        return count - start_count_;
    }
};

} // namespace alloc_audit

P4513_NOINLINE void* operator new(std::size_t sz) {
    if (alloc_audit::armed)
        ++alloc_audit::count;
    if (sz == 0)
        sz = 1;
    void* p = std::malloc(sz);
    if (!p)
        throw std::bad_alloc();
    return p;
}

P4513_NOINLINE void operator delete(void* p) noexcept {
    std::free(p);
}

P4513_NOINLINE void operator delete(void* p, std::size_t) noexcept {
    std::free(p);
}

P4513_NOINLINE void* operator new(std::size_t sz, std::align_val_t al) {
    if (alloc_audit::armed)
        ++alloc_audit::count;
    std::size_t align = static_cast<std::size_t>(al);
    if (align < sizeof(void*))
        align = sizeof(void*);
    std::size_t rounded = ((sz + align - 1) / align) * align;
    if (rounded == 0)
        rounded = align;
    void* p = ::aligned_alloc(align, rounded);
    if (!p)
        throw std::bad_alloc();
    return p;
}

P4513_NOINLINE void operator delete(void* p, std::align_val_t) noexcept {
    std::free(p);
}

P4513_NOINLINE void operator delete(void* p, std::size_t, std::align_val_t) noexcept {
    std::free(p);
}

// ============================================================================
// Suite 1: Both user_data Bindings Complete Without Heap Allocation
// ============================================================================

namespace suite_1 {

struct read_outcome_receiver {
    using receiver_concept = ex::receiver_tag;

    std::size_t* bytes_out;
    ex::inplace_stop_source* loop_stop;
    ex::inplace_stop_token token;
    std::error_code* ec_out = nullptr;
    bool* stopped_out = nullptr;

    struct env {
        ex::inplace_stop_token tok;

        auto query(ex::get_stop_token_t) const noexcept
            -> ex::inplace_stop_token {
            return tok;
        }
    };

    auto get_env() const noexcept -> env {
        return env{token};
    }

    void set_value(std::size_t n) && noexcept {
        if (bytes_out)
            *bytes_out = n;
        if (loop_stop)
            loop_stop->request_stop();
    }

    void set_value(capy::results<std::size_t> r) && noexcept {
        if (ec_out)
            *ec_out = std::get<0>(r);
        if (bytes_out)
            *bytes_out = std::get<1>(r);
        if (loop_stop)
            loop_stop->request_stop();
    }

    template<class E>
    void set_error(E&&) && noexcept {
        std::abort();
    }

    void set_stopped() && noexcept {
        if (stopped_out) {
            *stopped_out = true;
            if (loop_stop)
                loop_stop->request_stop();
            return;
        }
        std::abort();
    }
};

// Standalone sender operation state deriving from capy::frame_cb:
// synthesizes a std::coroutine_handle<> in place with zero heap allocation,
// embeds race-safe inline stop_callback_for_t cancellation matching
// exec::stopped_by, and preserves compound capy::results<std::size_t>
// ({ec, n}) outcomes across partial transfers and EOF.
template<class Awaitable, class Socket, class Ex, class Receiver>
struct handle_op_state final : private capy::frame_cb {
    using operation_state_concept = ex::operation_state_tag;
    using stop_token_t = ex::stop_token_of_t<ex::env_of_t<Receiver>>;

    static constexpr std::uint8_t k_dispatched = 1;
    static constexpr std::uint8_t k_stop_req = 2;
    static constexpr std::uint8_t k_done = 4;
    static constexpr std::uint8_t k_destroyed = 8;

    struct on_stop {
        handle_op_state* self;
        void operator()() const noexcept {
            auto prev = self->flags_.fetch_or(
                k_stop_req, std::memory_order_acq_rel);
            if ((prev & k_dispatched) != 0 &&
                (prev & k_done) == 0 &&
                self->sock_)
                self->sock_->cancel();
        }
    };
    using stop_cb_t = ex::stop_callback_for_t<stop_token_t, on_stop>;

    std::optional<Awaitable> aw_;
    Socket* sock_;
    Ex ex_;
    capy::chain_state chain_;
    capy::await_context ctx_;
    Receiver rcvr_;
    std::optional<stop_cb_t> stop_cb_;
    capy::results<std::size_t> res_{};
    std::atomic<std::uint8_t> outstanding_{2};
    std::atomic<std::uint8_t> flags_{0};

    void finish_completion() noexcept {
        stop_cb_.reset();
        aw_.reset();
        if ((flags_.load(std::memory_order_acquire) & k_destroyed) != 0) {
            ex::set_stopped(std::move(rcvr_));
            return;
        }
        auto [ec, n] = res_;
        if (ec == capy::cond::canceled && n == 0)
            ex::set_stopped(std::move(rcvr_));
        else
            ex::set_value(std::move(rcvr_), res_);
    }

    void arrive() noexcept {
        if (outstanding_.fetch_sub(1, std::memory_order_acq_rel) == 1)
            finish_completion();
    }

    static void on_resume(capy::frame_cb* p) noexcept {
        auto* self = static_cast<handle_op_state*>(p);
        self->res_ = self->aw_->await_resume();
        self->flags_.fetch_or(k_done, std::memory_order_acq_rel);
        self->arrive();
    }

    static void on_destroy(capy::frame_cb* p) noexcept {
        auto* self = static_cast<handle_op_state*>(p);
        self->flags_.fetch_or(
            k_done | k_destroyed, std::memory_order_acq_rel);
        self->arrive();
    }

    handle_op_state(Awaitable aw, Socket* sock, Ex exr, Receiver r)
        : capy::frame_cb(
            capy::frame_cb_target<&on_resume, &on_destroy>{})
        , aw_(std::in_place, std::move(aw))
        , sock_(sock)
        , ex_(std::move(exr))
        , chain_()
        , ctx_{capy::executor_ref{ex_}, std::stop_token{}, nullptr, &chain_}
        , rcvr_(std::move(r)) {
        chain_.bind(this->handle(), ctx_.executor, nullptr);
    }

    handle_op_state(handle_op_state&&) = delete;

    void start() & noexcept {
        auto tok = ex::get_stop_token(ex::get_env(rcvr_));
        if (tok.stop_requested()) {
            aw_.reset();
            ex::set_stopped(std::move(rcvr_));
            return;
        }
        if constexpr (!ex::unstoppable_token<stop_token_t>) {
            if (tok.stop_possible()) {
                stop_cb_.emplace(tok, on_stop{this});
                if ((flags_.load(std::memory_order_acquire) & k_stop_req) != 0) {
                    stop_cb_.reset();
                    aw_.reset();
                    ex::set_stopped(std::move(rcvr_));
                    return;
                }
            }
        }

        bool ready = false;
        std::coroutine_handle<> next = std::noop_coroutine();
        try {
            ready = aw_->await_ready();
            if (!ready)
                next = aw_->await_suspend(this->handle(), &ctx_);
        } catch (...) {
            // Throws prior to reactor ownership (on_resume never runs):
            // tear down stop_cb_ and aw_ directly before set_error.
            stop_cb_.reset();
            aw_.reset();
            ex::set_error(std::move(rcvr_), std::current_exception());
            return;
        }

        if (ready) {
            res_ = aw_->await_resume();
            finish_completion();
            return;
        }

        if (next != std::noop_coroutine())
            next.resume();
        auto prev = flags_.fetch_or(k_dispatched, std::memory_order_acq_rel);
        if ((prev & k_stop_req) != 0 && (prev & k_done) == 0 && sock_)
            sock_->cancel();
        arrive();
    }
};

void verify() {
    constexpr std::string_view msg = "uring-payload";

    // Path A: RobertLeahy/stdexec exec::io_uring::context + started_by + stopped_by
    {
        int sv[2]{-1, -1};
        assert(::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
        assert(::write(sv[0], msg.data(), msg.size()) ==
               static_cast<ssize_t>(msg.size()));

        io_uring::context ctx(32, ::io_uring_params{});
        io_uring::file_descriptor rfd(ctx, sv[1]);
        ex::inplace_stop_source loop_stop;
        ex::inplace_stop_source op_stop;
        std::array<std::byte, 32> buf{};
        std::size_t got = 0;

        alloc_audit::scoped_new_audit audit;
        auto sndr = io_uring::read_some(rfd, std::span<std::byte>(buf));
        auto op = ex::connect(
            std::move(sndr),
            read_outcome_receiver{&got, &loop_stop, op_stop.get_token()});
        ex::start(op);
        ctx.run(loop_stop.get_token());

        assert(audit.allocations() == 0);
        assert(got == msg.size());
        assert(std::memcmp(buf.data(), msg.data(), msg.size()) == 0);
        std::printf(
            "[Suite 1A] exec::io_uring::read_some op sizeof = %zu B, "
            "allocs = %zu\n",
            sizeof(op), audit.allocations());

        ::close(sv[0]);
        ::close(rfd.release());
    }

    // Path B: Boost.Corosio (corosio::uring) + stoppable capy::frame_cb opstate
    {
        corosio::io_context ioc(corosio::uring);
        corosio::local_stream_socket s_write(ioc);
        corosio::local_stream_socket s_read(ioc);
        std::error_code pair_ec = corosio::connect_pair(s_write, s_read);
        assert(!pair_ec);
        assert(::write(s_write.native_handle(), msg.data(), msg.size()) ==
               static_cast<ssize_t>(msg.size()));

        std::array<char, 32> buf{};
        std::size_t got = 0;
        std::error_code got_ec;
        ex::inplace_stop_source op_stop;

        alloc_audit::scoped_new_audit audit;
        auto aw = s_read.read_some(capy::mutable_buffer(buf.data(), buf.size()));
        auto exr = ioc.get_executor();
        using aw_t = decltype(aw);
        handle_op_state<
            aw_t,
            corosio::local_stream_socket,
            decltype(exr),
            read_outcome_receiver> op(
            std::move(aw),
            &s_read,
            exr,
            read_outcome_receiver{
                &got, nullptr, op_stop.get_token(), &got_ec, nullptr});
        op.start();
        ioc.run();

        assert(audit.allocations() == 0);
        assert(!got_ec);
        assert(got == msg.size());
        assert(std::string_view(buf.data(), got) == msg);
        std::printf(
            "[Suite 1B] Corosio (uring) awaitable sizeof = %zu B, "
            "stoppable frame_cb op sizeof = %zu B, allocs = %zu\n",
            sizeof(aw_t), sizeof(op), audit.allocations());

        // Verify live io_uring cancellation on the same handle_op_state type
        // with zero heap allocations:
        ioc.restart();
        std::array<char, 32> cancel_buf{};
        std::size_t cancel_bytes = 999;
        std::error_code cancel_ec;
        bool was_stopped = false;
        ex::inplace_stop_source cancel_src;

        alloc_audit::scoped_new_audit cancel_audit;
        auto cancel_aw = s_read.read_some(
            capy::mutable_buffer(cancel_buf.data(), cancel_buf.size()));
        handle_op_state<
            decltype(cancel_aw),
            corosio::local_stream_socket,
            decltype(exr),
            read_outcome_receiver> cancel_op(
            std::move(cancel_aw),
            &s_read,
            exr,
            read_outcome_receiver{
                &cancel_bytes,
                nullptr,
                cancel_src.get_token(),
                &cancel_ec,
                &was_stopped});
        cancel_op.start();
        // Run one poll pass so the SQE is armed in io_uring, then cancel via
        // inplace_stop_source::request_stop():
        ioc.poll();
        cancel_src.request_stop();
        ioc.run();

        assert(cancel_audit.allocations() == 0);
        assert(was_stopped);
        std::printf(
            "[Suite 1C] Corosio (uring) handle_op_state live cancel: "
            "stopped = %d, allocs = %zu\n",
            was_stopped ? 1 : 0, cancel_audit.allocations());
    }
}

} // namespace suite_1

// ============================================================================
// Suite 2: The 2x2 Asymmetry Across Separately Compiled Boundaries
// ============================================================================

namespace suite_2 {

// Synchronous buffered ReadStream satisfying capy's ReadStream concept:
// returns capy::ready(n) so await_ready() == true across any_read_stream.
struct memory_read_stream {
    std::string_view src;
    std::size_t pos = 0;
    int max_depth = 0;
    int active = 0;

    template<capy::MutableBufferSequence MB>
    auto read_some(MB const& buffers) noexcept {
        ++active;
        if (active > max_depth)
            max_depth = active;
        struct guard {
            int* a;
            ~guard() { --(*a); }
        } g{&active};

        if (capy::buffers_empty(buffers))
            return capy::ready(std::error_code{}, std::size_t{0});
        if (pos >= src.size())
            return capy::ready(make_error_code(capy::error::eof), std::size_t{0});

        // Copy 1 byte per call to stress 64 synchronous loop iterations
        auto one_byte = capy::make_buffer(src.data() + pos, 1);
        std::size_t copied = capy::buffer_copy(buffers, one_byte);
        pos += copied;
        return capy::ready(std::error_code{}, copied);
    }
};

// Stack-allocated synchronous launcher built on capy::frame_cb (P4126R2):
// installs the thread-local recycling allocator before the task argument is
// constructed, runs inline on the calling stack, and returns T directly.
struct sync_runner {
    std::pmr::memory_resource* prev_;

    explicit sync_runner(
        std::pmr::memory_resource* mr =
            capy::get_recycling_memory_resource()) noexcept
        : prev_(capy::get_current_frame_allocator()) {
        capy::set_current_frame_allocator(mr);
    }

    ~sync_runner() {
        capy::set_current_frame_allocator(prev_);
    }

    template<class T>
    T operator()(capy::task<T> t) && {
        struct root_op final : private capy::frame_cb {
            bool done = false;
            static void on_resume(capy::frame_cb* p) noexcept {
                static_cast<root_op*>(p)->done = true;
            }
            static void on_destroy(capy::frame_cb*) noexcept {}
            root_op() noexcept
                : capy::frame_cb(
                    capy::frame_cb_target<&on_resume, &on_destroy>{}) {}
            using capy::frame_cb::handle;
        } root;

        capy::await_context env{};
        env.frame_allocator = capy::get_current_frame_allocator();
        auto h = t.handle();
        h.promise().set_continuation(root.handle());
        h.promise().set_environment(&env);
        h.resume();
        assert(root.done);
        if (h.promise().exception())
            std::rethrow_exception(h.promise().exception());
        return std::move(h.promise().result());
    }
};

// Simulates a function compiled in a separate .cpp translation unit:
P4513_NOINLINE capy::task<capy::results<std::size_t>>
read_all_erased(capy::any_read_stream& stream, std::span<char> dst) {
    std::size_t total = 0;
    while (total < dst.size()) {
        auto [ec, n] = co_await stream.read_some(
            capy::mutable_buffer(dst.data() + total, 1));
        total += n;
        if (ec) {
            if (ec == capy::cond::eof)
                co_return {std::error_code{}, total};
            co_return {ec, total};
        }
    }
    co_return {std::error_code{}, total};
}

using any_read_rcvr_t = exec::any_receiver<ex::completion_signatures<
    ex::set_value_t(std::size_t),
    ex::set_error_t(std::exception_ptr),
    ex::set_stopped_t()>>;
using any_read_sndr_t = exec::any_sender<any_read_rcvr_t>;

P4513_NOINLINE any_read_sndr_t
erased_any_read_some(io_uring::file_descriptor& fd, std::span<std::byte> buf) {
    return io_uring::read_some(fd, buf);
}

using fn_read_sndr_t = exec::function<
    ex::sender_tag(io_uring::file_descriptor&, std::span<std::byte>),
    ex::completion_signatures<
        ex::set_value_t(std::size_t),
        ex::set_error_t(std::exception_ptr),
        ex::set_stopped_t()>>;

P4513_NOINLINE fn_read_sndr_t
erased_fn_read_some(io_uring::file_descriptor& fd, std::span<std::byte> buf) {
    return fn_read_sndr_t(
        fd, buf, [](io_uring::file_descriptor& f, std::span<std::byte> b) {
            return io_uring::read_some(f, b);
        });
}

struct pmr_rcvr {
    using receiver_concept = ex::receiver_tag;
    std::size_t* out;
    ex::inplace_stop_source* stop;
    std::pmr::polymorphic_allocator<std::byte> alloc;
    ex::inplace_stop_token tok;

    struct env {
        std::pmr::polymorphic_allocator<std::byte> a;
        ex::inplace_stop_token t;
        auto query(exec::get_frame_allocator_t) const noexcept { return a; }
        auto query(ex::get_stop_token_t) const noexcept { return t; }
    };

    auto get_env() const noexcept -> env { return env{alloc, tok}; }
    void set_value(std::size_t v) && noexcept {
        *out = v;
        stop->request_stop();
    }
    void set_error(std::exception_ptr) && noexcept { std::abort(); }
    void set_stopped() && noexcept { std::abort(); }
};

struct dummy_coro_task {
    struct promise_type {
        dummy_coro_task get_return_object() noexcept {
            return dummy_coro_task{
                std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_always final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept {}
        std::coroutine_handle<> unhandled_stopped() noexcept {
            return std::noop_coroutine();
        }
    };

    std::coroutine_handle<promise_type> h;
    explicit dummy_coro_task(std::coroutine_handle<promise_type> ch) noexcept
        : h(ch) {}
    ~dummy_coro_task() {
        if (h)
            h.destroy();
    }
};

inline dummy_coro_task make_suspended_dummy_coro() {
    co_return;
}

void verify() {
    std::string const payload(64, 'a');

    // 2A: One compiled coroutine over any_read_stream runs synchronously via
    // sync_runner (await_ready() == true, 0 per-read allocs) AND asynchronously
    // over corosio::io_context(corosio::uring).
    {
        // Warm thread-local frame recycler with one dry run:
        {
            std::array<char, 64> warm_dst{};
            memory_read_stream warm{payload};
            capy::any_read_stream warm_erased(&warm);
            auto [ec, n] = sync_runner{}(
                read_all_erased(warm_erased, warm_dst));
            assert(!ec && n == payload.size());
        }

        memory_read_stream mem{payload};
        capy::any_read_stream erased_sync(&mem);
        {
            std::array<char, 64> sync_dst{};
            alloc_audit::scoped_new_audit audit;
            auto [ec, got_n] = sync_runner{}(
                read_all_erased(erased_sync, sync_dst));
            assert(!ec);
            assert(got_n == payload.size());
            assert(std::string_view(sync_dst.data(), got_n) == payload);
            assert(mem.max_depth == 1);
            assert(audit.allocations() == 0);
            std::printf(
                "[Suite 2A] capy::any_read_stream + sync_runner (64 reads): "
                "max_depth = %d, allocs = %zu\n",
                mem.max_depth, audit.allocations());
        }

        // Same compiled read_all_erased() running asynchronously on io_uring:
        corosio::io_context ioc(corosio::uring);
        corosio::local_stream_socket s_write(ioc);
        corosio::local_stream_socket s_read(ioc);
        assert(!corosio::connect_pair(s_write, s_read));
        assert(::write(s_write.native_handle(), payload.data(), payload.size()) ==
               static_cast<ssize_t>(payload.size()));
        s_write.close();

        capy::any_read_stream erased_async(&s_read);
        std::array<char, 64> async_dst{};
        std::size_t async_n = 0;
        std::error_code async_ec;
        capy::run_async(
            ioc.get_executor(),
            [&](capy::results<std::size_t> r) {
                async_ec = std::get<0>(r);
                async_n = std::get<1>(r);
            })(read_all_erased(erased_async, async_dst));
        ioc.run();
        assert(!async_ec);
        assert(async_n == payload.size());
        assert(std::string_view(async_dst.data(), async_n) == payload);
    }

    // 2B: Sender leaf under [exec.as.awaitable], any_sender, and exec::function
    {
        dummy_coro_task holder = make_suspended_dummy_coro();
        auto& prom = holder.h.promise();
        int sv[2]{-1, -1};
        assert(::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
        assert(::write(sv[0], "xy", 2) == 2);

        io_uring::context ctx(32, ::io_uring_params{});
        io_uring::file_descriptor rfd(ctx, sv[1]);
        std::array<std::byte, 8> buf{};

        auto raw_sndr = io_uring::read_some(rfd, std::span<std::byte>(buf));
        auto awaiter = ex::as_awaitable(std::move(raw_sndr), prom);
        static_assert(!decltype(awaiter)::await_ready());
        assert(!awaiter.await_ready());

        using fn_awaiter_t = decltype(ex::as_awaitable(
            std::declval<fn_read_sndr_t>(), prom));
        static_assert(!fn_awaiter_t::await_ready());

        // Cross-TU exec::any_sender read_some allocation count:
        std::size_t any_allocs = 0;
        {
            ex::inplace_stop_source stop;
            ex::inplace_stop_source tok_src;
            std::size_t n = 0;
            alloc_audit::scoped_new_audit audit;
            auto sndr = erased_any_read_some(
                rfd, std::span<std::byte>(buf).first(1));
            auto op = ex::connect(
                std::move(sndr),
                suite_1::read_outcome_receiver{&n, &stop, tok_src.get_token()});
            ex::start(op);
            ctx.run(stop.get_token());
            any_allocs = audit.allocations();
            assert(n == 1);
        }

        // Cross-TU exec::function (P4223R2) with stack PMR get_frame_allocator:
        std::size_t fn_global_allocs = 0;
        {
            std::array<std::byte, 2048> arena{};
            std::pmr::monotonic_buffer_resource mono(
                arena.data(), arena.size(), std::pmr::null_memory_resource());
            std::pmr::polymorphic_allocator<std::byte> pmr_alloc(&mono);

            ex::inplace_stop_source stop;
            std::size_t n = 0;

            ex::inplace_stop_source tok_src;
            alloc_audit::scoped_new_audit audit;
            auto sndr = erased_fn_read_some(
                rfd, std::span<std::byte>(buf).first(1));

            auto op = ex::connect(
                std::move(sndr),
                pmr_rcvr{&n, &stop, pmr_alloc, tok_src.get_token()});
            ex::start(op);
            ctx.run(stop.get_token());
            fn_global_allocs = audit.allocations();
            assert(n == 1);
            assert(fn_global_allocs == 0);
        }

        std::printf(
            "[Suite 2B] cross-TU any_sender allocs = %zu, "
            "exec::function (PMR) global allocs = %zu, await_ready = false\n",
            any_allocs, fn_global_allocs);

        ::close(sv[0]);
        ::close(rfd.release());
    }
}

} // namespace suite_2

// ============================================================================
// Suite 3: Compiler-Verified Seams in RobertLeahy/stdexec (jm_20261205)
// ============================================================================

namespace suite_3 {

using uring_sched_t = io_uring::context::scheduler_type;
using uring_sched_sndr_t = decltype(ex::schedule(std::declval<uring_sched_t>()));
using uring_read_sndr_t = decltype(io_uring::read_some(
    std::declval<io_uring::file_descriptor&>(),
    std::declval<std::span<std::byte>>()));

// 3A.1: scheduler_type satisfies STDEXEC::scheduler, yet schedule() and
// read_some() omit get_completion_scheduler<set_value_t>.
static_assert(ex::scheduler<uring_sched_t>);
static_assert(!std::invocable<
    ex::get_completion_scheduler_t<ex::set_value_t>,
    ex::env_of_t<uring_sched_sndr_t>>);
static_assert(!std::invocable<
    ex::get_completion_scheduler_t<ex::set_value_t>,
    ex::env_of_t<uring_read_sndr_t>>);

// 3A.2: Pipeable Form 2 `read_some | on(other_sched, then(...))` fails
// sender_in in any non-root environment because read_some has no completion
// scheduler to return to.
using non_root_env_t = ex::prop<ex::get_start_scheduler_t, uring_sched_t>;
using on_form2_sndr_t = decltype(
    std::declval<uring_read_sndr_t>()
    | ex::on(
        ex::inline_scheduler{},
        ex::then([](std::size_t n) noexcept { return n; })));
static_assert(!ex::sender_in<on_form2_sndr_t, non_root_env_t>);

// 3A.3: repeat_until sees __starts_in_place == false on read_some, hiding
// get_start_scheduler and get_domain from child environments.
static_assert(
    !exec::__repeat::__starts_in_place<uring_read_sndr_t, non_root_env_t>);

// 3C: exit_scope_sender_in constraints vs STDEXEC::task and default exec::function.
static_assert(exec::exit_scope_sender_in<
    decltype(std::declval<io_uring::file_descriptor&>().close()),
    ex::env<>>);
static_assert(std::is_trivially_destructible_v<io_uring::file_descriptor>);
static_assert(!exec::exit_scope_sender_in<ex::task<void>, ex::env<>>);
using erased_default_exit_t = exec::function<
    ex::sender_tag(),
    ex::completion_signatures<ex::set_value_t()>>;
static_assert(!exec::exit_scope_sender_in<erased_default_exit_t, ex::env<>>);

// Counting scheduler wrapper around io_uring::context::scheduler_type to count
// how many schedule() operations STDEXEC::task + affine execute per co_await.
struct counting_uring_scheduler {
    using scheduler_concept = ex::scheduler_tag;

    uring_sched_t inner;
    int* schedule_calls;

    bool operator==(counting_uring_scheduler const& rhs) const noexcept {
        return inner == rhs.inner && schedule_calls == rhs.schedule_calls;
    }

    auto schedule() const noexcept {
        ++(*schedule_calls);
        return inner.schedule();
    }

    auto query(ex::get_completion_domain_t<ex::set_value_t>) const noexcept
        -> ex::default_domain {
        return {};
    }
};
static_assert(ex::scheduler<counting_uring_scheduler>);

ex::task<std::size_t>
task_await_one_read(io_uring::file_descriptor& fd, std::span<std::byte> buf) {
    co_return co_await io_uring::read_some(fd, buf);
}

// 3A.5: Control check with exec::write_attrs attaching get_completion_scheduler:
// fixes ex::on Form 2, while repeat_until (__starts_in_place) and STDEXEC::task
// (2 schedule() calls via affine) stay unchanged because both query compile-time
// exec::get_completion_behavior_t rather than get_completion_scheduler.
struct patched_counting_uring_scheduler {
    using scheduler_concept = ex::scheduler_tag;

    uring_sched_t inner;
    int* schedule_calls;

    bool operator==(patched_counting_uring_scheduler const& rhs) const noexcept {
        return inner == rhs.inner && schedule_calls == rhs.schedule_calls;
    }

    struct attrs {
        uring_sched_t inner;
        int* schedule_calls;

        auto query(ex::get_completion_scheduler_t<ex::set_value_t>) const noexcept
            -> patched_counting_uring_scheduler {
            return patched_counting_uring_scheduler{inner, schedule_calls};
        }
    };

    struct sched_sender {
        using sender_concept = ex::sender_tag;
        using inner_sndr_t = decltype(std::declval<uring_sched_t const&>().schedule());
        using completion_signatures = ex::completion_signatures<ex::set_value_t()>;

        inner_sndr_t inner_sndr;
        attrs a;

        auto get_env() const noexcept -> attrs { return a; }

        template<class Receiver>
        auto connect(Receiver rcvr) && noexcept
            -> ex::connect_result_t<inner_sndr_t, Receiver> {
            return ex::connect(std::move(inner_sndr), std::move(rcvr));
        }

        template<class Receiver>
        auto connect(Receiver rcvr) const& noexcept
            -> ex::connect_result_t<inner_sndr_t const&, Receiver> {
            return ex::connect(inner_sndr, std::move(rcvr));
        }
    };

    auto schedule() const noexcept -> sched_sender {
        ++(*schedule_calls);
        return sched_sender{inner.schedule(), attrs{inner, schedule_calls}};
    }

    auto query(ex::get_completion_domain_t<ex::set_value_t>) const noexcept
        -> ex::default_domain {
        return {};
    }
};
static_assert(ex::scheduler<patched_counting_uring_scheduler>);

inline auto patched_read_some(
    io_uring::file_descriptor& fd, std::span<std::byte> buf) noexcept {
    return exec::write_attrs(
        io_uring::read_some(fd, buf),
        ex::prop{
            ex::get_completion_scheduler<ex::set_value_t>,
            fd.context().get_scheduler()});
}

using patched_read_sndr_t = decltype(patched_read_some(
    std::declval<io_uring::file_descriptor&>(),
    std::declval<std::span<std::byte>>()));
static_assert(std::invocable<
    ex::get_completion_scheduler_t<ex::set_value_t>,
    ex::env_of_t<patched_read_sndr_t>>);

using patched_on_form2_sndr_t = decltype(
    std::declval<patched_read_sndr_t>()
    | ex::on(
        ex::inline_scheduler{},
        ex::then([](std::size_t n) noexcept { return n; })));
static_assert(ex::sender_in<patched_on_form2_sndr_t, non_root_env_t>);
static_assert(
    !exec::__repeat::__starts_in_place<patched_read_sndr_t, non_root_env_t>);

ex::task<std::size_t>
task_await_one_patched_read(
    io_uring::file_descriptor& fd, std::span<std::byte> buf) {
    co_return co_await patched_read_some(fd, buf);
}

void verify() {
    // 3A.4: STDEXEC::task awaiting one io_uring::read_some runs TWO schedule()
    // calls (1 for starts_on + 1 extra reschedule injected by STDEXEC::affine).
    {
        int sv[2]{-1, -1};
        assert(::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
        assert(::write(sv[0], "ping", 4) == 4);

        io_uring::context ctx(32, ::io_uring_params{});
        io_uring::file_descriptor rfd(ctx, sv[1]);
        std::array<std::byte, 16> buf{};
        int sched_count = 0;
        counting_uring_scheduler csched{ctx.get_scheduler(), &sched_count};

        ex::inplace_stop_source stop;
        ex::inplace_stop_source tok_src;
        std::size_t bytes = 0;

        auto sndr = ex::starts_on(
            csched, task_await_one_read(rfd, std::span<std::byte>(buf)));
        auto op = ex::connect(
            std::move(sndr),
            suite_1::read_outcome_receiver{
                &bytes, &stop, tok_src.get_token()});
        ex::start(op);
        ctx.run(stop.get_token());

        assert(bytes == 4);
        assert(sched_count == 2);
        std::printf(
            "[Suite 3A] STDEXEC::task awaiting 1 io_uring::read_some: "
            "schedule() calls = %d (1 starts_on + 1 affine hop)\n",
            sched_count);

        // 3A.5: Verify patched_read_some + patched_counting_uring_scheduler
        // still execute TWO schedule() calls under STDEXEC::task:
        assert(::write(sv[0], "pong", 4) == 4);
        int patched_sched_count = 0;
        patched_counting_uring_scheduler pcsched{
            ctx.get_scheduler(), &patched_sched_count};
        ex::inplace_stop_source pstop;
        ex::inplace_stop_source ptok_src;
        std::size_t pbytes = 0;

        auto psndr = ex::starts_on(
            pcsched,
            task_await_one_patched_read(rfd, std::span<std::byte>(buf)));
        auto pop = ex::connect(
            std::move(psndr),
            suite_1::read_outcome_receiver{
                &pbytes, &pstop, ptok_src.get_token()});
        ex::start(pop);
        ctx.run(pstop.get_token());

        assert(pbytes == 4);
        assert(patched_sched_count == 2);
        std::printf(
            "[Suite 3A.5] STDEXEC::task awaiting patched_read_some "
            "(with get_completion_scheduler): schedule() calls = %d\n",
            patched_sched_count);

        ::close(sv[0]);
        ::close(rfd.release());
    }

    // 3B: Partial-transfer + EOF comparison:
    // Write 5 bytes ("hello") and close the peer, then request a 16-byte read.
    constexpr std::string_view partial_msg = "hello";
    {
        // exec::io_uring::read throws std::runtime_error via set_error and
        // loses the partial count (5) accumulated before the 0-byte EOF CQE.
        int sv[2]{-1, -1};
        assert(::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
        assert(::write(sv[0], partial_msg.data(), partial_msg.size()) == 5);
        ::close(sv[0]);

        std::array<std::byte, 16> buf{};
        bool caught_eof_exception = false;
        try {
            ex::sync_wait(io_uring::run_blocking(
                [&](io_uring::context& ctx) {
                    io_uring::file_descriptor rfd(ctx, sv[1]);
                    return exec::lifetime(
                        [&](io_uring::file_descriptor& fd) noexcept {
                            return io_uring::read(
                                fd, std::span<std::byte>(buf));
                        },
                        exec::make_sync_object<io_uring::file_descriptor>(
                            std::ref(ctx), rfd.release()));
                },
                32,
                ::io_uring_params{}));
        } catch (std::runtime_error const&) {
            caught_eof_exception = true;
        }
        assert(caught_eof_exception);
    }

    {
        // Boost.Corosio (corosio::uring) + capy::read preserves both ec == eof
        // and n == 5 with zero exceptions thrown.
        corosio::io_context ioc(corosio::uring);
        corosio::local_stream_socket s_write(ioc);
        corosio::local_stream_socket s_read(ioc);
        assert(!corosio::connect_pair(s_write, s_read));
        assert(::write(
                   s_write.native_handle(),
                   partial_msg.data(),
                   partial_msg.size()) == 5);
        s_write.close();

        std::array<char, 16> buf{};
        std::error_code got_ec;
        std::size_t got_n = 0;

        capy::run_async(
            ioc.get_executor(),
            [&](capy::results<std::size_t> r) {
                got_ec = std::get<0>(r);
                got_n = std::get<1>(r);
            })(capy::read(s_read, capy::mutable_buffer(buf.data(), buf.size())));
        ioc.run();

        assert(got_ec == capy::cond::eof);
        assert(got_n == 5);
        assert(std::string_view(buf.data(), got_n) == partial_msg);
        std::printf(
            "[Suite 3B] Partial EOF read (5 of 16 B): exec::io_uring::read "
            "threw runtime_error; Corosio returned [eof, n = %zu]\n",
            got_n);
    }
}

} // namespace suite_3

// ============================================================================
// Suite 4: One Handle for Symmetric Transfer (frame_cb_transfer_target)
// ============================================================================
// Standalone x86-64 benchmark harness mirroring GCC libstdc++ commit 753d9ed's
// internal <coroutine> lowering (P4126R2 Section 6). In a standard library,
// transfer_frame_cb's thunk and frame layout live inside <coroutine> under
// compiler control rather than in user code (P4126R2 Section 3).

namespace suite_4 {

class transfer_frame_cb;

template<
    std::coroutine_handle<> (*Resume)(transfer_frame_cb*),
    void (*Destroy)(transfer_frame_cb*) noexcept>
struct frame_cb_transfer_target {};

class transfer_frame_cb {
    using slot_fn_t = void (*)(void*);

    template<std::coroutine_handle<> (*Resume)(transfer_frame_cb*)>
    static void resume_thunk(void* raw) {
        auto* self = static_cast<transfer_frame_cb*>(raw);
        std::coroutine_handle<> next = Resume(self);
        void* addr = next.address();
        auto fn = *static_cast<slot_fn_t const*>(addr);
        P4513_MUSTTAIL return fn(addr);
    }

    template<void (*Destroy)(transfer_frame_cb*) noexcept>
    static void destroy_thunk(void* raw) noexcept {
        Destroy(static_cast<transfer_frame_cb*>(raw));
    }

    slot_fn_t resume_;
    slot_fn_t destroy_;

protected:
    ~transfer_frame_cb() = default;

public:
    template<
        std::coroutine_handle<> (*Resume)(transfer_frame_cb*),
        void (*Destroy)(transfer_frame_cb*) noexcept>
    explicit constexpr transfer_frame_cb(
        frame_cb_transfer_target<Resume, Destroy>) noexcept
        : resume_(&resume_thunk<Resume>)
        , destroy_(&destroy_thunk<Destroy>) {
        (void)resume_;
        (void)destroy_;
    }

    transfer_frame_cb(transfer_frame_cb const&) = delete;
    transfer_frame_cb& operator=(transfer_frame_cb const&) = delete;

    [[nodiscard]] std::coroutine_handle<> handle() noexcept {
        void* p = this;
#if defined(__clang__)
        __asm__("" : "+r"(p));
#endif
        return std::coroutine_handle<>::from_address(p);
    }
};

struct scope_probe {
    int* active;
    explicit scope_probe(int* a) noexcept : active(a) { ++(*active); }
    ~scope_probe() { --(*active); }
};

// 4A: 1,000,000 non-coroutine -> non-coroutine symmetric transfer hops
struct self_hop_op final : private transfer_frame_cb {
    std::size_t remaining;
    int active_scopes = 0;
    std::intptr_t first_fp = 0;
    std::intptr_t last_fp = 0;

    static std::coroutine_handle<> on_resume(transfer_frame_cb* p) {
        auto* self = static_cast<self_hop_op*>(p);
        scope_probe guard{&self->active_scopes};
        auto fp = reinterpret_cast<std::intptr_t>(__builtin_frame_address(0));
        if (self->first_fp == 0)
            self->first_fp = fp;
        self->last_fp = fp;
        if (self->remaining == 0)
            return std::noop_coroutine();
        self->remaining -= 1;
        return self->handle();
    }

    static void on_destroy(transfer_frame_cb*) noexcept {}

    explicit self_hop_op(std::size_t n) noexcept
        : transfer_frame_cb(
            frame_cb_transfer_target<&on_resume, &on_destroy>{})
        , remaining(n) {}

    P4513_NOINLINE void run() { handle().resume(); }
};

// 4B: Alternating C++20 coroutine <-> transfer_frame_cb ping-pong (1M transfers)
struct ping_pong_op final : private transfer_frame_cb {
    std::coroutine_handle<> coro_h{};
    std::size_t bounces = 0;
    std::intptr_t first_fp = 0;
    std::intptr_t last_fp = 0;

    static std::coroutine_handle<> on_resume(transfer_frame_cb* p) {
        auto* self = static_cast<ping_pong_op*>(p);
        auto fp = reinterpret_cast<std::intptr_t>(__builtin_frame_address(0));
        if (self->first_fp == 0)
            self->first_fp = fp;
        self->last_fp = fp;
        ++self->bounces;
        return self->coro_h;
    }

    static void on_destroy(transfer_frame_cb*) noexcept {}

    ping_pong_op() noexcept
        : transfer_frame_cb(
            frame_cb_transfer_target<&on_resume, &on_destroy>{}) {}

    struct awaiter {
        ping_pong_op* op;
        bool await_ready() const noexcept { return false; }
        std::coroutine_handle<> await_suspend(
            std::coroutine_handle<> h) noexcept {
            op->coro_h = h;
            return op->handle();
        }
        void await_resume() const noexcept {}
    };

    awaiter step() noexcept { return awaiter{this}; }
};

struct bare_coro {
    struct promise_type {
        bare_coro get_return_object() noexcept {
            return bare_coro{
                std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_always final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::abort(); }
    };

    std::coroutine_handle<promise_type> h;
    explicit bare_coro(std::coroutine_handle<promise_type> ch) noexcept
        : h(ch) {}
    ~bare_coro() {
        if (h)
            h.destroy();
    }
};

bare_coro run_ping_pong_coro(ping_pong_op& op, std::size_t iterations) {
    for (std::size_t i = 0; i < iterations; ++i)
        co_await op.step();
}

// 4C: repeat_until-style synchronous loop over two transfer_frame_cb states
// (1,000,000 iterations, 0 B stack growth, 0 trampoline_scheduler TLS state)
struct repeat_until_transfer_op final : private transfer_frame_cb {
    struct child_step_op final : private transfer_frame_cb {
        repeat_until_transfer_op* loop;

        static std::coroutine_handle<> on_resume(transfer_frame_cb* p) {
            auto* self = static_cast<child_step_op*>(p);
            scope_probe guard{&self->loop->active_scopes};
            ++self->loop->iterations;
            self->loop->done = (self->loop->iterations >= self->loop->target);
            return self->loop->handle();
        }

        static void on_destroy(transfer_frame_cb*) noexcept {}

        explicit child_step_op(repeat_until_transfer_op* l) noexcept
            : transfer_frame_cb(
                frame_cb_transfer_target<&on_resume, &on_destroy>{})
            , loop(l) {}

        using transfer_frame_cb::handle;
    };

    std::size_t target;
    std::size_t iterations = 0;
    bool done = false;
    int active_scopes = 0;
    std::intptr_t first_fp = 0;
    std::intptr_t last_fp = 0;
    child_step_op child;

    static std::coroutine_handle<> on_resume(transfer_frame_cb* p) {
        auto* self = static_cast<repeat_until_transfer_op*>(p);
        auto fp = reinterpret_cast<std::intptr_t>(__builtin_frame_address(0));
        if (self->first_fp == 0)
            self->first_fp = fp;
        self->last_fp = fp;
        if (self->done)
            return std::noop_coroutine();
        return self->child.handle();
    }

    static void on_destroy(transfer_frame_cb*) noexcept {}

    explicit repeat_until_transfer_op(std::size_t n) noexcept
        : transfer_frame_cb(
            frame_cb_transfer_target<&on_resume, &on_destroy>{})
        , target(n)
        , child(this) {}

    P4513_NOINLINE void run() { handle().resume(); }
};

void verify() {
    {
        alloc_audit::scoped_new_audit audit;
        self_hop_op op{1'000'000};
        op.run();
        assert(op.remaining == 0);
        assert(op.active_scopes == 0);
        assert(op.first_fp == op.last_fp);
        assert(audit.allocations() == 0);
        std::printf(
            "[Suite 4A] 1,000,000 frame_cb_transfer_target hops: "
            "stack delta = %td B, allocs = %zu\n",
            static_cast<std::ptrdiff_t>(op.first_fp - op.last_fp),
            audit.allocations());
    }

    {
        ping_pong_op op;
        bare_coro c = run_ping_pong_coro(op, 500'000);
        alloc_audit::scoped_new_audit audit;
        c.h.resume();
        assert(c.h.done());
        assert(op.bounces == 500'000);
        assert(op.first_fp == op.last_fp);
        assert(audit.allocations() == 0);
        std::printf(
            "[Suite 4B] 1,000,000 coroutine <-> transfer_frame_cb transfers: "
            "stack delta = %td B, steady-state allocs = %zu\n",
            static_cast<std::ptrdiff_t>(op.first_fp - op.last_fp),
            audit.allocations());
    }

    {
        alloc_audit::scoped_new_audit audit;
        repeat_until_transfer_op loop{1'000'000};
        loop.run();
        assert(loop.done);
        assert(loop.iterations == 1'000'000);
        assert(loop.active_scopes == 0);
        assert(loop.first_fp == loop.last_fp);
        assert(audit.allocations() == 0);
        std::printf(
            "[Suite 4C] 1,000,000 repeat_until_transfer_op iterations: "
            "stack delta = %td B, allocs = %zu\n",
            static_cast<std::ptrdiff_t>(loop.first_fp - loop.last_fp),
            audit.allocations());
    }
}

} // namespace suite_4

// ============================================================================
// Suite 5: Testing Four Boundary Objections Constructively
// ============================================================================

namespace suite_5 {

// 5A: Race-safe, zero-allocation inplace_stop_token cancellation inside a
// frame_cb operation state (inline stop_callback_for_t, two-party reference
// count + phase flags matching exec::stopped_by, zero std::stop_source allocs).
struct parked_cancelable_awaitable {
    std::atomic<void*> parked{nullptr};
    std::atomic<bool> canceled{false};

    static void* cancel_sentinel() noexcept {
        static int sentinel = 0;
        return &sentinel;
    }

    bool await_ready() const noexcept { return false; }

    void await_suspend(std::coroutine_handle<> h) noexcept {
        void* expected = nullptr;
        if (!parked.compare_exchange_strong(
                expected, h.address(), std::memory_order_acq_rel)) {
            h.resume();
        }
    }

    void request_cancel() noexcept {
        canceled.store(true, std::memory_order_release);
        void* prev = parked.exchange(
            cancel_sentinel(), std::memory_order_acq_rel);
        if (prev != nullptr && prev != cancel_sentinel())
            std::coroutine_handle<>::from_address(prev).resume();
    }

    int await_resume() const noexcept {
        return canceled.load(std::memory_order_acquire) ? -1 : 42;
    }
};

struct sync_destroy_awaitable {
    struct never_canceled {
        bool load(std::memory_order) const noexcept { return false; }
    };

    ex::inplace_stop_source* stop_src = nullptr;
    int* cancel_calls = nullptr;
    never_canceled canceled{};

    bool await_ready() const noexcept { return false; }

    void await_suspend(std::coroutine_handle<> h) noexcept {
        if (stop_src)
            stop_src->request_stop();
        h.destroy();
    }

    void request_cancel() noexcept {
        if (cancel_calls)
            ++(*cancel_calls);
    }

    int await_resume() const noexcept { return 0; }
};

template<class Receiver, class Awaitable = parked_cancelable_awaitable>
struct inline_stoppable_frame_op final : private capy::frame_cb {
    using operation_state_concept = ex::operation_state_tag;
    using stop_token_t = ex::stop_token_of_t<ex::env_of_t<Receiver>>;

    static constexpr std::uint8_t k_dispatched = 1;
    static constexpr std::uint8_t k_stop_req = 2;
    static constexpr std::uint8_t k_done = 4;
    static constexpr std::uint8_t k_destroyed = 8;

    struct on_stop {
        inline_stoppable_frame_op* self;
        void operator()() const noexcept {
            auto prev = self->flags_.fetch_or(
                k_stop_req, std::memory_order_acq_rel);
            if ((prev & k_dispatched) != 0 && (prev & k_done) == 0)
                self->aw_.request_cancel();
        }
    };
    using stop_cb_t = ex::stop_callback_for_t<stop_token_t, on_stop>;

    Awaitable aw_;
    Receiver rcvr_;
    std::optional<stop_cb_t> stop_cb_;
    int result_ = 0;
    std::atomic<std::uint8_t> outstanding_{2};
    std::atomic<std::uint8_t> flags_{0};

    void finish_completion() noexcept {
        stop_cb_.reset();
        if ((flags_.load(std::memory_order_acquire) & k_destroyed) != 0 ||
            aw_.canceled.load(std::memory_order_acquire))
            ex::set_stopped(std::move(rcvr_));
        else
            ex::set_value(std::move(rcvr_), result_);
    }

    void arrive() noexcept {
        if (outstanding_.fetch_sub(1, std::memory_order_acq_rel) == 1)
            finish_completion();
    }

    static void on_resume(capy::frame_cb* p) noexcept {
        auto* self = static_cast<inline_stoppable_frame_op*>(p);
        self->result_ = self->aw_.await_resume();
        self->flags_.fetch_or(k_done, std::memory_order_acq_rel);
        self->arrive();
    }

    static void on_destroy(capy::frame_cb* p) noexcept {
        auto* self = static_cast<inline_stoppable_frame_op*>(p);
        self->flags_.fetch_or(
            k_done | k_destroyed, std::memory_order_acq_rel);
        self->arrive();
    }

    explicit inline_stoppable_frame_op(Receiver r) noexcept
        : capy::frame_cb(
            capy::frame_cb_target<&on_resume, &on_destroy>{})
        , rcvr_(std::move(r)) {}

    inline_stoppable_frame_op(Awaitable aw, Receiver r) noexcept
        : capy::frame_cb(
            capy::frame_cb_target<&on_resume, &on_destroy>{})
        , aw_(std::move(aw))
        , rcvr_(std::move(r)) {}

    inline_stoppable_frame_op(inline_stoppable_frame_op&&) = delete;

    void start() & noexcept {
        auto tok = ex::get_stop_token(ex::get_env(rcvr_));
        if (tok.stop_requested()) {
            ex::set_stopped(std::move(rcvr_));
            return;
        }
        if constexpr (!ex::unstoppable_token<stop_token_t>) {
            if (tok.stop_possible()) {
                stop_cb_.emplace(tok, on_stop{this});
                if ((flags_.load(std::memory_order_acquire) & k_stop_req) != 0) {
                    stop_cb_.reset();
                    ex::set_stopped(std::move(rcvr_));
                    return;
                }
            }
        }
        aw_.await_suspend(this->handle());
        auto prev = flags_.fetch_or(k_dispatched, std::memory_order_acq_rel);
        if ((prev & k_stop_req) != 0 && (prev & k_done) == 0)
            aw_.request_cancel();
        arrive();
    }
};

// 5B: A frame_cb-backed awaitable close sender satisfying Robert Leahy's
// exec::exit_scope_sender concept and running inside exec::lifetime!
struct awaitable_close_op {
    corosio::local_stream_socket* sock;
    int* close_count;

    bool await_ready() const noexcept { return false; }

    std::coroutine_handle<> await_suspend(std::coroutine_handle<> h) noexcept {
        sock->close();
        ++(*close_count);
        return h; // symmetric transfer back into frame_cb::handle()
    }

    void await_resume() const noexcept {}
};

struct frame_cb_close_sender {
    using sender_concept = ex::sender_tag;
    using completion_signatures = ex::completion_signatures<ex::set_value_t()>;

    corosio::local_stream_socket* sock;
    int* close_count;

    template<class Receiver>
    struct op final : private capy::frame_cb {
        using operation_state_concept = ex::operation_state_tag;

        awaitable_close_op aw_;
        Receiver rcvr_;

        static void on_resume(capy::frame_cb* p) noexcept {
            auto* self = static_cast<op*>(p);
            self->aw_.await_resume();
            ex::set_value(std::move(self->rcvr_));
        }

        static void on_destroy(capy::frame_cb*) noexcept {}

        op(awaitable_close_op aw, Receiver r) noexcept
            : capy::frame_cb(
                capy::frame_cb_target<&on_resume, &on_destroy>{})
            , aw_(aw)
            , rcvr_(std::move(r)) {}

        op(op&&) = delete;

        void start() & noexcept {
            auto next = aw_.await_suspend(this->handle());
            if (next != std::noop_coroutine())
                next.resume();
        }
    };

    template<class Receiver>
    auto connect(Receiver r) const noexcept -> op<Receiver> {
        return op<Receiver>{awaitable_close_op{sock, close_count}, std::move(r)};
    }
};
static_assert(exec::exit_scope_sender<frame_cb_close_sender>);

struct corosio_scoped_socket {
    corosio::local_stream_socket sock;
    int* close_count;

    corosio_scoped_socket(corosio::io_context& ioc, int* cc) noexcept
        : sock(ioc)
        , close_count(cc) {}

    corosio_scoped_socket(corosio_scoped_socket const&) = delete;
    corosio_scoped_socket& operator=(corosio_scoped_socket const&) = delete;

    frame_cb_close_sender close() noexcept {
        return frame_cb_close_sender{&sock, close_count};
    }
};

struct corosio_socket_object {
    using type = corosio_scoped_socket;

    corosio::io_context* ioc;
    corosio::local_stream_socket* peer_out;
    int* close_count;

    exec::enter_scope_sender auto operator()(type* storage) const noexcept {
        return ex::just() | ex::then(
            [ioc = this->ioc,
             peer_out = this->peer_out,
             close_count = this->close_count,
             storage]() noexcept {
                auto* p = ::new (static_cast<void*>(storage))
                    type(*ioc, close_count);
                std::error_code ec = corosio::connect_pair(p->sock, *peer_out);
                assert(!ec);
                return p->close() | ex::then([p]() noexcept { p->~type(); });
            });
    }
};
static_assert(exec::object<corosio_socket_object>);

struct frame_cb_read_sender {
    using sender_concept = ex::sender_tag;
    using completion_signatures = ex::completion_signatures<
        ex::set_value_t(capy::results<std::size_t>),
        ex::set_error_t(std::exception_ptr),
        ex::set_stopped_t()>;

    corosio::local_stream_socket* sock;
    corosio::io_context::executor_type exr;
    capy::mutable_buffer buf;

    template<class Receiver>
    auto connect(Receiver r) const {
        auto aw = sock->read_some(buf);
        return suite_1::handle_op_state<
            decltype(aw),
            corosio::local_stream_socket,
            corosio::io_context::executor_type,
            Receiver>(std::move(aw), sock, exr, std::move(r));
    }
};

struct cancel_rcvr {
    using receiver_concept = ex::receiver_tag;
    ex::inplace_stop_token tok;
    std::atomic<bool>* stopped_flag;

    struct env {
        ex::inplace_stop_token t;
        auto query(ex::get_stop_token_t) const noexcept { return t; }
    };
    auto get_env() const noexcept -> env { return env{tok}; }
    void set_value(int) && noexcept { std::abort(); }
    void set_stopped() && noexcept {
        stopped_flag->store(true, std::memory_order_release);
    }
};

void verify() {
    // 5A: Race-safe, zero-allocation inplace_stop_token cancellation on frame_cb
    // across (1) pre-stopped token, (2) in-flight stop, and (3) 1,000-iteration
    // cross-thread concurrent start() vs request_stop() race:
    {
        // (1) Pre-stopped token before start():
        {
            ex::inplace_stop_source pre_stop;
            pre_stop.request_stop();
            std::atomic<bool> pre_stopped{false};

            alloc_audit::scoped_new_audit audit;
            inline_stoppable_frame_op<cancel_rcvr> op(
                cancel_rcvr{pre_stop.get_token(), &pre_stopped});
            op.start();

            assert(pre_stopped.load(std::memory_order_acquire));
            assert(audit.allocations() == 0);
        }

        // (2) In-flight stop after start():
        std::size_t op_size = 0;
        {
            ex::inplace_stop_source stop_src;
            std::atomic<bool> stopped{false};

            alloc_audit::scoped_new_audit audit;
            inline_stoppable_frame_op<cancel_rcvr> op(
                cancel_rcvr{stop_src.get_token(), &stopped});
            op_size = sizeof(op);
            op.start();
            stop_src.request_stop();

            assert(stopped.load(std::memory_order_acquire));
            assert(audit.allocations() == 0);
        }

        // (3) 1,000-iteration cross-thread race (start() vs request_stop()):
        constexpr int k_race_iters = 1000;
        std::atomic<int> phase{0};
        ex::inplace_stop_source* active_stop = nullptr;
        std::size_t worker_allocs = 0;

        std::thread stopper([&] {
            alloc_audit::scoped_new_audit worker_audit;
            for (int i = 1; i <= k_race_iters; ++i) {
                while (phase.load(std::memory_order_acquire) != i * 2 - 1) {
                }
                active_stop->request_stop();
                phase.store(i * 2, std::memory_order_release);
            }
            worker_allocs = worker_audit.allocations();
        });

        std::size_t main_race_allocs = 0;
        {
            alloc_audit::scoped_new_audit main_audit;
            for (int i = 1; i <= k_race_iters; ++i) {
                ex::inplace_stop_source stop_src;
                std::atomic<bool> stopped{false};
                inline_stoppable_frame_op<cancel_rcvr> op(
                    cancel_rcvr{stop_src.get_token(), &stopped});
                active_stop = &stop_src;
                phase.store(i * 2 - 1, std::memory_order_release);
                op.start();
                while (!stopped.load(std::memory_order_acquire) ||
                       phase.load(std::memory_order_acquire) != i * 2) {
                }
            }
            main_race_allocs = main_audit.allocations();
        }
        stopper.join();

        assert(main_race_allocs == 0);
        assert(worker_allocs == 0);

        // (4) Synchronous h.destroy() + stop request inside await_suspend
        // before start() reaches flags_.fetch_or(k_dispatched) and arrive():
        {
            ex::inplace_stop_source destroy_stop;
            std::atomic<bool> destroy_stopped{false};
            int cancel_calls = 0;

            alloc_audit::scoped_new_audit audit;
            inline_stoppable_frame_op<cancel_rcvr, sync_destroy_awaitable> op(
                sync_destroy_awaitable{&destroy_stop, &cancel_calls},
                cancel_rcvr{destroy_stop.get_token(), &destroy_stopped});
            op.start();

            assert(destroy_stopped.load(std::memory_order_acquire));
            assert(cancel_calls == 0);
            assert(audit.allocations() == 0);
        }

        std::printf(
            "[Suite 5A] inline_stoppable_frame_op sizeof = %zu B, "
            "pre/post/sync-destroy/1000x-race cancel allocs = %zu\n",
            op_size, main_race_allocs + worker_allocs);
    }

    // 5B: exec::lifetime driving a frame_cb-backed Corosio socket resource
    {
        corosio::io_context ioc(corosio::uring);
        // Install local_stream_socket service on ioc once before auditing:
        {
            corosio::local_stream_socket warm_a(ioc);
            corosio::local_stream_socket warm_b(ioc);
            assert(!corosio::connect_pair(warm_a, warm_b));
        }

        corosio::local_stream_socket peer(ioc);
        int closes = 0;
        std::size_t transferred = 0;
        std::array<char, 16> rx{};

        alloc_audit::scoped_new_audit audit;
        auto scoped_io = exec::lifetime(
            [&](corosio_scoped_socket& scoped) noexcept {
                assert(::write(peer.native_handle(), "scoped", 6) == 6);
                return frame_cb_read_sender{
                    &scoped.sock,
                    ioc.get_executor(),
                    capy::mutable_buffer(rx.data(), rx.size())}
                    | ex::then([&](capy::results<std::size_t> r) noexcept {
                        assert(!std::get<0>(r));
                        transferred = std::get<1>(r);
                    });
            },
            corosio_socket_object{&ioc, &peer, &closes});

        auto out = corosio_exec::run_sender(ioc, std::move(scoped_io));
        assert(out.succeeded && !out.has_error());
        assert(transferred == 6);
        assert(std::string_view(rx.data(), 6) == "scoped");
        assert(closes == 1);
        assert(audit.allocations() == 0);
        std::printf(
            "[Suite 5B] exec::lifetime + frame_cb exit_scope_sender: "
            "bytes = %zu, closes = %d, allocs = %zu\n",
            transferred, closes, audit.allocations());
    }
}

} // namespace suite_5

// ============================================================================
// Suite 6: Four-Layer Networking Protocol Tower Costs
// (Socket -> Buffered/TLS Stream -> HTTP/1.1 + WebSocket -> Web Router)
// ============================================================================

namespace suite_6 {

// Build deterministic RFC-6455 wire payloads:
// 1. Client HTTP/1.1 Upgrade request (8 headers, 215 B) -> server parses in a
//    single read_some(req_buf), matches "/chat/room-42" in the router table,
//    and writes "HTTP/1.1 101 Switching Protocols\r\n..."
// 2. 16 pipelined RFC-6455 WebSocket frames arriving in one TCP/socket burst:
//    - 4 PING control frames (opcode 0x9, 4-byte payload -> server writes PONG)
//    - 11 TEXT data frames (opcode 0x1, 8-byte payload -> routed to controller)
//    - 1 CLOSE control frame (opcode 0x8, 2-byte status 1000 -> close reply)
//    Each WebSocket frame requires 2 framed reads ([2-byte header] + [payload]),
//    so 1 kernel read feeds 31 buffered RAM reads with zero 1-byte toy reads.
inline constexpr std::string_view k_http_upgrade_req =
    "GET /chat/room-42 HTTP/1.1\r\n"
    "Host: chat.example.org\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
    "Sec-WebSocket-Version: 13\r\n"
    "X-Forwarded-Proto: https\r\n"
    "Cookie: sid=9f8e7d6c\r\n"
    "\r\n";

inline constexpr std::string_view k_http_101_resp =
    "HTTP/1.1 101 Switching Protocols\r\n"
    "Upgrade: websocket\r\n"
    "Connection: Upgrade\r\n"
    "\r\n";

inline std::string make_ws_16_frame_burst() {
    std::string wire;
    wire.reserve(256);
    auto append_frame = [&](std::uint8_t opcode, std::string_view payload) {
        wire.push_back(static_cast<char>(0x80u | opcode));
        wire.push_back(static_cast<char>(payload.size()));
        wire.append(payload.data(), payload.size());
    };

    for (int i = 0; i < 15; ++i) {
        if (i % 4 == 1) {
            char ping_buf[4]{'h', 'b', '0', static_cast<char>('0' + (i / 4))};
            append_frame(0x9u, std::string_view(ping_buf, 4));
        } else {
            char msg_buf[8]{
                'm', 's', 'g', '-', '0', '0', ':',
                static_cast<char>('A' + i)};
            append_frame(0x1u, std::string_view(msg_buf, 8));
        }
    }
    char const close_payload[2]{'\x03', '\xE8'}; // status 1000
    append_frame(0x8u, std::string_view(close_payload, 2));
    return wire;
}

inline std::size_t parse_http_upgrade_headers(
    std::string_view raw,
    std::span<char> target_out,
    std::size_t* target_len_out) noexcept {
    std::size_t lines = 0;
    std::size_t pos = 0;
    while (pos < raw.size()) {
        auto eol = raw.find("\r\n", pos);
        if (eol == std::string_view::npos)
            break;
        if (eol == pos)
            break; // blank line "\r\n"
        if (lines == 0) {
            std::string_view req_line = raw.substr(pos, eol - pos);
            auto sp1 = req_line.find(' ');
            auto sp2 = req_line.find(' ', sp1 + 1);
            auto target = req_line.substr(sp1 + 1, sp2 - (sp1 + 1));
            std::memcpy(target_out.data(), target.data(), target.size());
            *target_len_out = target.size();
        }
        ++lines;
        pos = eol + 2;
    }
    return lines;
}

inline std::string make_keepalive_ws_frames(std::size_t frame_count) {
    std::string wire;
    wire.reserve(frame_count * 8 + 4);
    for (std::size_t i = 0; i < frame_count; ++i) {
        wire.push_back( static_cast<char>(0x81u)); // FIN | TEXT
        wire.push_back(6);
        wire.append("tick42", 6);
    }
    char const close_payload[2]{'\x03', '\xE8'};
    wire.push_back(static_cast<char>(0x88u)); // FIN | CLOSE
    wire.push_back(2);
    wire.append(close_payload, 2);
    return wire;
}

struct session_summary {
    std::size_t headers_parsed = 0;
    std::size_t text_frames = 0;
    std::size_t text_bytes = 0;
    std::size_t pongs_sent = 0;
    bool clean_close = false;
};

// Counting PMR arena wrapper around monotonic_buffer_resource:
class counting_arena_resource final : public std::pmr::memory_resource {
    std::pmr::monotonic_buffer_resource upstream_;
public:
    std::size_t alloc_count = 0;
    std::size_t alloc_bytes = 0;

    counting_arena_resource(void* buf, std::size_t sz) noexcept
        : upstream_(buf, sz, std::pmr::null_memory_resource()) {}

protected:
    void* do_allocate(std::size_t bytes, std::size_t align) override {
        ++alloc_count;
        alloc_bytes += bytes;
        return upstream_.allocate(bytes, align);
    }

    void do_deallocate(void*, std::size_t, std::size_t) override {}

    bool do_is_equal(std::pmr::memory_resource const& other) const noexcept override {
        return this == &other;
    }
};

// ============================================================================
// Suite 6A: Handle Leaf 4-Layer Networking Tower
// (corosio::uring -> any_stream -> buffered_stream -> .cpp HTTP/WS -> Router)
// ============================================================================

struct buffered_capy_stream {
    capy::any_stream& inner;
    std::array<char, 4096> buf{};
    std::size_t pos = 0;
    std::size_t len = 0;
    std::size_t kernel_reads = 0;
    std::size_t ready_hits = 0;
    int active_depth = 0;
    int max_depth = 0;

    template<capy::MutableBufferSequence MB>
    struct read_op {
        buffered_capy_stream* self;
        MB dst;
        using inner_aw_t = decltype(
            std::declval<capy::any_stream&>().read_some(
                std::declval<capy::mutable_buffer>()));
        std::optional<inner_aw_t> fill_aw;
        capy::results<std::size_t> fast_res{};
        bool is_fast = false;

        bool await_ready() noexcept {
            if (capy::buffers_empty(dst)) {
                fast_res = {std::error_code{}, 0};
                is_fast = true;
                return true;
            }
            if (self->pos < self->len) {
                ++self->ready_hits;
                std::size_t avail = self->len - self->pos;
                std::size_t n = capy::buffer_copy(
                    dst, capy::const_buffer(self->buf.data() + self->pos, avail));
                self->pos += n;
                fast_res = {std::error_code{}, n};
                is_fast = true;
                return true;
            }
            ++self->kernel_reads;
            self->pos = 0;
            self->len = 0;
            fill_aw.emplace(self->inner.read_some(
                capy::mutable_buffer(self->buf.data(), self->buf.size())));
            return fill_aw->await_ready();
        }

        std::coroutine_handle<> await_suspend(
            std::coroutine_handle<> h,
            capy::await_context const* env) {
            return fill_aw->await_suspend(h, env);
        }

        capy::results<std::size_t> await_resume() noexcept {
            ++self->active_depth;
            if (self->active_depth > self->max_depth)
                self->max_depth = self->active_depth;
            struct depth_guard {
                int* d;
                ~depth_guard() { --(*d); }
            } dg{&self->active_depth};

            if (is_fast)
                return fast_res;
            auto [ec, got] = fill_aw->await_resume();
            fill_aw.reset();
            if (got == 0)
                return {ec, 0};
            self->len = got;
            std::size_t n = capy::buffer_copy(
                dst, capy::const_buffer(self->buf.data(), got));
            self->pos = n;
            return {std::error_code{}, n};
        }
    };

    template<capy::MutableBufferSequence MB>
    auto read_some(MB const& bufs) noexcept {
        return read_op<MB>{this, bufs, std::nullopt, {}, false};
    }

    template<capy::ConstBufferSequence CB>
    auto write_some(CB const& bufs) noexcept {
        return inner.write_some(bufs);
    }
};
static_assert(capy::Stream<buffered_capy_stream>);

// Layer 3 ("Django for C++"): homogeneous function-pointer route table across
// separately compiled .cpp controller functions with different internal logic.
using capy_route_fn = capy::task<capy::results<std::size_t>> (*)(
    std::string_view payload,
    capy::any_stream& stream);

struct capy_route_entry {
    std::string_view path;
    capy_route_fn handler;
};

P4513_NOINLINE capy::task<capy::results<std::size_t>>
capy_handle_chat_room(std::string_view payload, capy::any_stream&) {
    co_return {std::error_code{}, payload.size()};
}

P4513_NOINLINE capy::task<capy::results<std::size_t>>
capy_handle_health(std::string_view, capy::any_stream& stream) {
    char const ok[2]{'O', 'K'};
    auto [ec, n] = co_await stream.write_some(capy::const_buffer(ok, 2));
    co_return {ec, n};
}

inline constexpr std::array<capy_route_entry, 2> k_capy_routes{{
    {"/health", &capy_handle_health},
    {"/chat/room-42", &capy_handle_chat_room},
}};

inline capy_route_fn match_capy_route(std::string_view target) noexcept {
    for (auto const& r : k_capy_routes) {
        if (r.path == target)
            return r.handler;
    }
    return nullptr;
}

P4513_NOINLINE capy::task<capy::results<std::size_t>>
capy_read_exact(capy::any_stream& stream, std::span<char> dst) {
    std::size_t total = 0;
    while (total < dst.size()) {
        auto [ec, n] = co_await stream.read_some(
            capy::mutable_buffer(dst.data() + total, dst.size() - total));
        total += n;
        if (ec)
            co_return {ec, total};
    }
    co_return {std::error_code{}, total};
}

P4513_NOINLINE capy::task<capy::results<std::size_t>>
capy_write_exact(capy::any_stream& stream, std::span<char const> src) {
    std::size_t total = 0;
    while (total < src.size()) {
        auto [ec, n] = co_await stream.write_some(
            capy::const_buffer(src.data() + total, src.size() - total));
        total += n;
        if (ec)
            co_return {ec, total};
    }
    co_return {std::error_code{}, total};
}

// Layer 2A: Separately compiled HTTP/1.1 Upgrade handshake.
// Reads the HTTP request block in buffered chunks (zero 1-byte reads), parses
// the 8 header lines, and writes "HTTP/1.1 101 Switching Protocols\r\n\r\n".
P4513_NOINLINE capy::task<capy::results<std::size_t>>
capy_http_upgrade_handshake(
    capy::any_stream& stream,
    std::span<char> target_out,
    std::size_t* target_len_out) {
    std::array<char, 512> req_buf{};
    std::size_t len = 0;
    for (;;) {
        auto [ec, n] = co_await stream.read_some(
            capy::mutable_buffer(req_buf.data() + len, req_buf.size() - len));
        if (ec)
            co_return {ec, 0};
        len += n;
        std::string_view sv(req_buf.data(), len);
        if (sv.find("\r\n\r\n") != std::string_view::npos)
            break;
    }
    std::size_t lines = parse_http_upgrade_headers(
        std::string_view(req_buf.data(), len), target_out, target_len_out);
    auto [wec, wn] = co_await capy_write_exact(
        stream, std::span<char const>(k_http_101_resp.data(), k_http_101_resp.size()));
    (void)wn;
    co_return {wec, lines};
}

// Fallible, cancellable WebSocket close reply handshake (mirrors tls_stream::shutdown):
P4513_NOINLINE capy::task<capy::results<>>
capy_ws_close_handshake(capy::any_stream& stream, std::span<char const, 2> code) {
    char reply[4]{
        static_cast<char>(0x88u), 2, code[0], code[1]};
    auto [ec, n] = co_await capy_write_exact(stream, std::span<char const>(reply, 4));
    (void)n;
    co_return {ec};
}

// Layer 2B: Separately compiled WebSocket frame loop dispatching to Layer 3 router:
P4513_NOINLINE capy::task<capy::results<session_summary>>
capy_run_http_ws_tower(capy::any_stream& stream, bool do_http_upgrade) {
    session_summary sum{};
    capy_route_fn route = &capy_handle_chat_room;

    if (do_http_upgrade) {
        std::array<char, 64> target_buf{};
        std::size_t target_len = 0;
        auto [hec, hlines] = co_await capy_http_upgrade_handshake(
            stream, target_buf, &target_len);
        if (hec)
            co_return {hec, sum};
        sum.headers_parsed = hlines;
        route = match_capy_route(std::string_view(target_buf.data(), target_len));
        assert(route != nullptr);
    }

    std::array<char, 64> payload{};
    for (;;) {
        char hdr[2]{};
        auto [hec, hn] = co_await capy_read_exact(stream, std::span<char>(hdr, 2));
        (void)hn;
        if (hec)
            co_return {hec, sum};

        std::uint8_t const opcode = static_cast<std::uint8_t>(hdr[0]) & 0x0Fu;
        std::size_t const plen = static_cast<std::uint8_t>(hdr[1]) & 0x7Fu;
        assert(plen <= payload.size());

        if (plen > 0) {
            auto [pec, pn] = co_await capy_read_exact(
                stream, std::span<char>(payload.data(), plen));
            (void)pn;
            if (pec)
                co_return {pec, sum};
        }

        if (opcode == 0x9u) { // PING -> send PONG
            char pong[6]{static_cast<char>(0x8Au), static_cast<char>(plen)};
            std::memcpy(pong + 2, payload.data(), plen);
            auto [wec, wn] = co_await capy_write_exact(
                stream, std::span<char const>(pong, 2 + plen));
            (void)wn;
            if (wec)
                co_return {wec, sum};
            ++sum.pongs_sent;
        } else if (opcode == 0x1u) { // TEXT -> dispatch to matched route handler
            auto [rec, rn] = co_await route(
                std::string_view(payload.data(), plen), stream);
            if (rec)
                co_return {rec, sum};
            ++sum.text_frames;
            sum.text_bytes += rn;
        } else if (opcode == 0x8u) { // CLOSE -> run close handshake and finish
            std::array<char, 2> code{payload[0], payload[1]};
            auto [cec] = co_await capy_ws_close_handshake(stream, code);
            if (cec)
                co_return {cec, sum};
            sum.clean_close = true;
            co_return {std::error_code{}, sum};
        }
    }
}

// ============================================================================
// Suite 6B: Receiver Leaf + Multi-TU Erased 4-Layer Networking Tower
// (exec::io_uring -> exec::function stream -> STDEXEC::task -> Router)
// ============================================================================

using erased_read_fn_t = exec::function<
    ex::sender_tag(void*, std::span<std::byte>),
    ex::completion_signatures<
        ex::set_value_t(std::size_t),
        ex::set_error_t(std::exception_ptr),
        ex::set_stopped_t()>>;

using erased_write_fn_t = exec::function<
    ex::sender_tag(void*, std::span<std::byte const>),
    ex::completion_signatures<
        ex::set_value_t(std::size_t),
        ex::set_error_t(std::exception_ptr),
        ex::set_stopped_t()>>;

// Verify directly that even without STDEXEC::task's affine wrapper,
// STDEXEC::as_awaitable on an erased buffered stream hardcodes await_ready == false:
using dummy_prom_t = suite_2::dummy_coro_task::promise_type;
using raw_erased_awaiter_t = decltype(
    ex::as_awaitable(std::declval<erased_read_fn_t>(), std::declval<dummy_prom_t&>()));
static_assert(!raw_erased_awaiter_t::await_ready());

// Minimal inline value sender whose operation state's start() returns void
// rather than STDEXEC::__facade::__token_t (avoiding detail/repeat.hpp:245's
// recursive deduced-auto instantiation cycle on Clang 21.1 when repeat_until
// starts with let_value over STDEXEC::just).
template<class T>
struct inline_val_sender {
    using sender_concept = ex::sender_tag;
    using completion_signatures = ex::completion_signatures<ex::set_value_t(T)>;

    T val;

    template<class Receiver>
    struct op {
        using operation_state_concept = ex::operation_state_tag;
        T v;
        Receiver rcvr;
        op(T x, Receiver r) noexcept : v(x), rcvr(std::move(r)) {}
        op(op&&) = delete;
        void start() & noexcept {
            ex::set_value(std::move(rcvr), std::move(v));
        }
    };

    template<class Receiver>
    auto connect(Receiver r) const noexcept -> op<Receiver> {
        return op<Receiver>{val, std::move(r)};
    }
};

struct inline_void_sender {
    using sender_concept = ex::sender_tag;
    using completion_signatures = ex::completion_signatures<ex::set_value_t()>;

    template<class Receiver>
    struct op {
        using operation_state_concept = ex::operation_state_tag;
        Receiver rcvr;
        explicit op(Receiver r) noexcept : rcvr(std::move(r)) {}
        op(op&&) = delete;
        void start() & noexcept {
            ex::set_value(std::move(rcvr));
        }
    };

    template<class Receiver>
    auto connect(Receiver r) const noexcept -> op<Receiver> {
        return op<Receiver>{std::move(r)};
    }
};

struct buffered_sender_stream {
    io_uring::file_descriptor* fd;
    std::array<std::byte, 4096> buf{};
    std::size_t pos = 0;
    std::size_t len = 0;
    std::size_t kernel_reads = 0;
    std::size_t ram_hits = 0;

    struct refill_copier {
        buffered_sender_stream* self;
        std::span<std::byte> dst;

        std::size_t operator()(std::size_t got) const noexcept {
            if (got == 0)
                return 0;
            self->len = got;
            std::size_t n = got < dst.size() ? got : dst.size();
            std::memcpy(dst.data(), self->buf.data(), n);
            self->pos = n;
            return n;
        }
    };

    using fast_sndr_t = inline_val_sender<std::size_t>;
    using refill_sndr_t = decltype(
        io_uring::read_some(
            std::declval<io_uring::file_descriptor&>(),
            std::declval<std::span<std::byte>>())
        | ex::then(std::declval<refill_copier>()));
    using branch_sndr_t = exec::variant_sender<fast_sndr_t, refill_sndr_t>;

    branch_sndr_t read_some_concrete(std::span<std::byte> dst) noexcept {
        if (dst.empty())
            return fast_sndr_t{std::size_t{0}};
        if (pos < len) {
            ++ram_hits;
            std::size_t avail = len - pos;
            std::size_t n = avail < dst.size() ? avail : dst.size();
            std::memcpy(dst.data(), buf.data() + pos, n);
            pos += n;
            return fast_sndr_t{n};
        }
        ++kernel_reads;
        pos = 0;
        len = 0;
        return io_uring::read_some(*fd, std::span<std::byte>(buf))
             | ex::then(refill_copier{this, dst});
    }
};

struct read_some_factory {
    auto operator()(void* ctx, std::span<std::byte> dst) const noexcept {
        return static_cast<buffered_sender_stream*>(ctx)->read_some_concrete(dst);
    }
};

struct write_some_factory {
    auto operator()(void* ctx, std::span<std::byte const> src) const noexcept {
        return io_uring::write_some(
            *static_cast<io_uring::file_descriptor*>(ctx), src);
    }
};

// Separately compiled (.cpp) erased stream boundary using P4223R2 exec::function:
struct erased_sender_stream {
    buffered_sender_stream* bstream;

    P4513_NOINLINE erased_read_fn_t read_some(std::span<std::byte> dst) {
        return erased_read_fn_t(
            static_cast<void*>(bstream), dst, read_some_factory{});
    }

    P4513_NOINLINE erased_write_fn_t write_some(std::span<std::byte const> src) {
        return erased_write_fn_t(
            static_cast<void*>(bstream->fd), src, write_some_factory{});
    }
};

// PMR STDEXEC::task environment: gives every coroutine frame and every
// nested exec::function operation state direct access to the stack PMR arena
// (0 global ::operator new calls) and direct un-erased counting_uring_scheduler.
struct pmr_uring_task_env {
    using allocator_type = std::pmr::polymorphic_allocator<std::byte>;
    using start_scheduler_type = suite_3::counting_uring_scheduler;
};

template<class T>
using pmr_task = ex::task<T, pmr_uring_task_env>;
using pmr_byte_alloc = std::pmr::polymorphic_allocator<std::byte>;

// Verify that even stamping both get_completion_scheduler and
// completion_behavior::asynchronous_affine onto a concrete read sender via
// exec::write_attrs is erased back to unknown across exec::function:
using affine_concrete_read_t = decltype(exec::write_attrs(
    std::declval<buffered_sender_stream&>().read_some_concrete(
        std::declval<std::span<std::byte>>()),
    ex::env{
        ex::prop{
            ex::get_completion_scheduler<ex::set_value_t>,
            std::declval<suite_3::uring_sched_t>()},
        ex::prop{
            exec::get_completion_behavior_t<ex::set_value_t>{},
            exec::completion_behavior::asynchronous_affine},
        ex::prop{
            exec::get_completion_behavior_t<ex::set_error_t>{},
            exec::completion_behavior::asynchronous_affine},
        ex::prop{
            exec::get_completion_behavior_t<ex::set_stopped_t>{},
            exec::completion_behavior::asynchronous_affine}}));
using pmr_task_prom_env_t = ex::env_of_t<pmr_task<std::size_t>::promise_type>;
static_assert(
    ex::__affine::__is_affine<affine_concrete_read_t, pmr_task_prom_env_t>);
static_assert(
    !ex::__affine::__is_affine<erased_read_fn_t, pmr_task_prom_env_t>);

using sender_route_fn = pmr_task<std::size_t> (*)(
    std::allocator_arg_t,
    pmr_byte_alloc,
    std::string_view,
    erased_sender_stream&);

struct sender_route_entry {
    std::string_view path;
    sender_route_fn handler;
};

P4513_NOINLINE pmr_task<std::size_t>
sender_handle_chat_room(
    std::allocator_arg_t,
    pmr_byte_alloc,
    std::string_view payload,
    erased_sender_stream&) {
    co_return payload.size();
}

P4513_NOINLINE pmr_task<std::size_t>
sender_handle_health(
    std::allocator_arg_t,
    pmr_byte_alloc,
    std::string_view,
    erased_sender_stream& stream) {
    std::byte const ok[2]{std::byte{'O'}, std::byte{'K'}};
    std::size_t n = co_await stream.write_some(std::span<std::byte const>(ok, 2));
    co_return n;
}

inline constexpr std::array<sender_route_entry, 2> k_sender_routes{{
    {"/health", &sender_handle_health},
    {"/chat/room-42", &sender_handle_chat_room},
}};

inline sender_route_fn match_sender_route(std::string_view target) noexcept {
    for (auto const& r : k_sender_routes) {
        if (r.path == target)
            return r.handler;
    }
    return nullptr;
}

P4513_NOINLINE pmr_task<std::size_t>
sender_read_exact(
    std::allocator_arg_t,
    pmr_byte_alloc,
    erased_sender_stream& stream,
    std::span<std::byte> dst) {
    std::size_t total = 0;
    while (total < dst.size()) {
        std::size_t n = co_await stream.read_some(dst.subspan(total));
        if (n == 0)
            break;
        total += n;
    }
    co_return total;
}

P4513_NOINLINE pmr_task<std::size_t>
sender_write_exact(
    std::allocator_arg_t,
    pmr_byte_alloc,
    erased_sender_stream& stream,
    std::span<std::byte const> src) {
    std::size_t total = 0;
    while (total < src.size()) {
        std::size_t n = co_await stream.write_some(src.subspan(total));
        total += n;
    }
    co_return total;
}

P4513_NOINLINE pmr_task<std::size_t>
sender_http_upgrade_handshake(
    std::allocator_arg_t,
    pmr_byte_alloc alloc,
    erased_sender_stream& stream,
    std::span<char> target_out,
    std::size_t* target_len_out) {
    std::array<std::byte, 512> req_buf{};
    std::size_t len = 0;
    for (;;) {
        std::size_t n = co_await stream.read_some(
            std::span<std::byte>(req_buf).subspan(len));
        assert(n > 0);
        len += n;
        std::string_view sv(
            reinterpret_cast<char const*>(req_buf.data()), len);
        if (sv.find("\r\n\r\n") != std::string_view::npos)
            break;
    }
    std::size_t lines = parse_http_upgrade_headers(
        std::string_view(reinterpret_cast<char const*>(req_buf.data()), len),
        target_out,
        target_len_out);
    auto const resp_bytes = std::as_bytes(std::span(k_http_101_resp));
    (void)co_await sender_write_exact(
        std::allocator_arg, alloc, stream, resp_bytes);
    co_return lines;
}

P4513_NOINLINE pmr_task<void>
sender_ws_close_handshake(
    std::allocator_arg_t,
    pmr_byte_alloc alloc,
    erased_sender_stream& stream,
    std::span<std::byte const, 2> code) {
    std::byte reply[4]{
        std::byte{0x88u}, std::byte{2}, code[0], code[1]};
    (void)co_await sender_write_exact(
        std::allocator_arg, alloc, stream, std::span<std::byte const>(reply, 4));
}

P4513_NOINLINE pmr_task<session_summary>
sender_run_http_ws_tower(
    std::allocator_arg_t,
    pmr_byte_alloc alloc,
    erased_sender_stream& stream,
    bool do_http_upgrade) {
    session_summary sum{};
    sender_route_fn route = &sender_handle_chat_room;

    if (do_http_upgrade) {
        std::array<char, 64> target_buf{};
        std::size_t target_len = 0;
        sum.headers_parsed = co_await sender_http_upgrade_handshake(
            std::allocator_arg, alloc, stream, target_buf, &target_len);
        route = match_sender_route(
            std::string_view(target_buf.data(), target_len));
        assert(route != nullptr);
    }

    std::array<std::byte, 64> payload{};
    for (;;) {
        std::byte hdr[2]{};
        std::size_t hn = co_await sender_read_exact(
            std::allocator_arg, alloc, stream, std::span<std::byte>(hdr, 2));
        assert(hn == 2);

        std::uint8_t const opcode = std::to_integer<std::uint8_t>(hdr[0]) & 0x0Fu;
        std::size_t const plen = std::to_integer<std::uint8_t>(hdr[1]) & 0x7Fu;
        assert(plen <= payload.size());

        if (plen > 0) {
            std::size_t pn = co_await sender_read_exact(
                std::allocator_arg,
                alloc,
                stream,
                std::span<std::byte>(payload.data(), plen));
            assert(pn == plen);
        }

        if (opcode == 0x9u) {
            std::byte pong[6]{std::byte{0x8Au}, static_cast<std::byte>(plen)};
            std::memcpy(pong + 2, payload.data(), plen);
            (void)co_await sender_write_exact(
                std::allocator_arg,
                alloc,
                stream,
                std::span<std::byte const>(pong, 2 + plen));
            ++sum.pongs_sent;
        } else if (opcode == 0x1u) {
            std::string_view sv(
                reinterpret_cast<char const*>(payload.data()), plen);
            std::size_t rn = co_await route(
                std::allocator_arg, alloc, sv, stream);
            ++sum.text_frames;
            sum.text_bytes += rn;
        } else if (opcode == 0x8u) {
            std::array<std::byte, 2> code{payload[0], payload[1]};
            co_await sender_ws_close_handshake(
                std::allocator_arg, alloc, stream, code);
            sum.clean_close = true;
            co_return sum;
        }
    }
}

struct tower_summary_rcvr {
    using receiver_concept = ex::receiver_tag;

    session_summary* out;
    ex::inplace_stop_source* loop_stop;
    pmr_byte_alloc alloc;
    ex::inplace_stop_token tok;

    struct env {
        pmr_byte_alloc a;
        ex::inplace_stop_token t;
        auto query(ex::get_allocator_t) const noexcept { return a; }
        auto query(exec::get_frame_allocator_t) const noexcept { return a; }
        auto query(ex::get_stop_token_t) const noexcept { return t; }
    };

    auto get_env() const noexcept -> env { return env{alloc, tok}; }

    void set_value(session_summary s) && noexcept {
        *out = s;
        loop_stop->request_stop();
    }

    template<class E>
    void set_error(E&&) && noexcept { std::abort(); }
    void set_stopped() && noexcept { std::abort(); }
};

// ============================================================================
// Suite 6C: Receiver Leaf + Un-erased Pure Sender Combinators & Teardown Checks
// ============================================================================

// 6C.1: Fallible and cancellable protocol teardown (TLS close_notify and
// WebSocket CLOSE handshakes) cannot satisfy P3955R3 exec::exit_scope_sender_in
// because exit_scope_sender_in requires exact completion_signatures<set_value_t()>.
using tls_shutdown_sndr_t = decltype(
    corosio_exec::as_sender(std::declval<corosio::tls_stream&>().shutdown()));
static_assert(ex::sender<tls_shutdown_sndr_t>);
static_assert(!exec::exit_scope_sender_in<tls_shutdown_sndr_t, ex::env<>>);

using ws_close_sndr_t = decltype(
    corosio_exec::as_sender(
        capy_ws_close_handshake(
            std::declval<capy::any_stream&>(),
            std::declval<std::span<char const, 2>>())));
static_assert(ex::sender<ws_close_sndr_t>);
static_assert(!exec::exit_scope_sender_in<ws_close_sndr_t, ex::env<>>);

// 6C.2: Un-erased sender route handlers have distinct expression-template
// return types for every combinator body, preventing homogeneous route tables
// (std::span<route_entry>) and separate .cpp compilation without type erasure.
inline auto pure_sender_route_chat(
    io_uring::file_descriptor&, std::string_view payload) noexcept {
    return ex::just(payload.size());
}

inline auto pure_sender_route_health(
    io_uring::file_descriptor& fd, std::string_view) noexcept {
    static constexpr std::array<std::byte, 2> ok{
        std::byte{'O'}, std::byte{'K'}};
    return io_uring::write_some(fd, std::span<std::byte const>(ok));
}

static_assert(!std::is_same_v<
    decltype(pure_sender_route_chat(
        std::declval<io_uring::file_descriptor&>(), std::string_view{})),
    decltype(pure_sender_route_health(
        std::declval<io_uring::file_descriptor&>(), std::string_view{}))>);

// 6C.3: Un-erased pure-sender 3-opcode WebSocket frame loop (PING / TEXT / CLOSE)
// using exec::lifetime + exec::repeat_until + let_value + exec::variant_sender.
// Only 28 B of frame scratch lives inside exec::lifetime; the 4 KiB stream
// buffer stays outside so sizeof(op) measures combinator state alone.
struct pure_ws_frame_locals {
    std::array<std::byte, 2> hdr{};
    std::array<std::byte, 16> payload{};
    std::array<std::byte, 6> pong_tx{};
    std::array<std::byte, 4> close_tx{};
};
static_assert(sizeof(pure_ws_frame_locals) == 28);

struct pure_false_fn {
    bool operator()(std::size_t) const noexcept { return false; }
};

struct pure_true_fn {
    bool operator()(std::size_t) const noexcept { return true; }
};

struct pure_opcode_dispatch {
    buffered_sender_stream* bstream;
    pure_ws_frame_locals* loc;
    session_summary* sum;

    using ping_sndr_t = decltype(
        io_uring::write_some(
            std::declval<io_uring::file_descriptor&>(),
            std::declval<std::span<std::byte const>>())
        | ex::then(pure_false_fn{}));
    using text_sndr_t = inline_val_sender<bool>;
    using close_sndr_t = decltype(
        io_uring::write_some(
            std::declval<io_uring::file_descriptor&>(),
            std::declval<std::span<std::byte const>>())
        | ex::then(pure_true_fn{}));
    using opcode_variant_t =
        exec::variant_sender<ping_sndr_t, text_sndr_t, close_sndr_t>;

    opcode_variant_t operator()(std::size_t) const noexcept {
        std::uint8_t const opcode =
            std::to_integer<std::uint8_t>(loc->hdr[0]) & 0x0Fu;
        std::size_t const plen =
            std::to_integer<std::uint8_t>(loc->hdr[1]) & 0x7Fu;
        if (opcode == 0x9u) {
            loc->pong_tx[0] = std::byte{0x8Au};
            loc->pong_tx[1] = static_cast<std::byte>(plen);
            std::memcpy(loc->pong_tx.data() + 2, loc->payload.data(), plen);
            ++sum->pongs_sent;
            return io_uring::write_some(
                       *bstream->fd,
                       std::span<std::byte const>(loc->pong_tx.data(), 2 + plen))
                 | ex::then(pure_false_fn{});
        }
        if (opcode == 0x1u) {
            ++sum->text_frames;
            sum->text_bytes += plen;
            return text_sndr_t{false};
        }
        loc->close_tx[0] = std::byte{0x88u};
        loc->close_tx[1] = std::byte{2};
        loc->close_tx[2] = loc->payload[0];
        loc->close_tx[3] = loc->payload[1];
        sum->clean_close = true;
        return io_uring::write_some(
                   *bstream->fd,
                   std::span<std::byte const>(loc->close_tx))
             | ex::then(pure_true_fn{});
    }
};

struct pure_read_payload_fn {
    buffered_sender_stream* bstream;
    pure_ws_frame_locals* loc;
    session_summary* sum;

    auto operator()(std::size_t hn) const noexcept {
        assert(hn == 2);
        std::size_t const plen =
            std::to_integer<std::uint8_t>(loc->hdr[1]) & 0x7Fu;
        return bstream->read_some_concrete(
                   std::span<std::byte>(loc->payload.data(), plen))
             | ex::let_value(pure_opcode_dispatch{bstream, loc, sum});
    }
};

struct pure_ws_iter_probe {
    buffered_sender_stream* bstream;
    pure_ws_frame_locals* loc;
    session_summary* sum;
    std::size_t* reconnect_count;

    void operator()() const noexcept {
        ++(*reconnect_count);
    }
};

struct pure_ws_start_read_fn {
    buffered_sender_stream* bstream;
    pure_ws_frame_locals* loc;
    session_summary* sum;

    auto operator()() const noexcept {
        return bstream->read_some_concrete(std::span<std::byte>(loc->hdr))
             | ex::let_value(pure_read_payload_fn{bstream, loc, sum});
    }
};

struct pure_ws_lifetime_body {
    buffered_sender_stream* bstream;
    session_summary* sum;
    std::size_t* iter_runs;

    auto operator()(pure_ws_frame_locals& loc) const noexcept {
        auto one_frame =
            inline_void_sender{}
            | ex::then(pure_ws_iter_probe{bstream, &loc, sum, iter_runs})
            | ex::let_value(pure_ws_start_read_fn{bstream, &loc, sum});
        return exec::repeat_until(std::move(one_frame));
    }
};

struct void_stop_rcvr {
    using receiver_concept = ex::receiver_tag;

    ex::inplace_stop_source* loop_stop;
    ex::inplace_stop_token tok;

    struct env {
        ex::inplace_stop_token t;
        auto query(ex::get_stop_token_t) const noexcept { return t; }
    };

    auto get_env() const noexcept -> env { return env{tok}; }
    void set_value() && noexcept { loop_stop->request_stop(); }
    template<class E>
    void set_error(E&&) && noexcept { std::abort(); }
    void set_stopped() && noexcept { std::abort(); }
};

void verify() {
    std::string const ws_burst = make_ws_16_frame_burst();
    std::string const keepalive = make_keepalive_ws_frames(1000);

    auto run_rfc6455_client_peer = [&](int client_fd) {
        return std::thread([&, client_fd] {
            std::array<char, 128> resp{};
            std::size_t got_101 = 0;
            while (got_101 < k_http_101_resp.size()) {
                ssize_t n = ::read(
                    client_fd,
                    resp.data() + got_101,
                    k_http_101_resp.size() - got_101);
                if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
                    ::pollfd pfd{client_fd, POLLIN, 0};
                    (void)::poll(&pfd, 1, 1000);
                    continue;
                }
                assert(n > 0);
                got_101 += static_cast<std::size_t>(n);
            }
            assert(
                std::string_view(resp.data(), got_101) == k_http_101_resp);
            assert(::write(client_fd, ws_burst.data(), ws_burst.size()) ==
                   static_cast<ssize_t>(ws_burst.size()));
        });
    };

    // 6A: Handle Leaf 4-Layer Networking Tower on corosio::uring
    {
        corosio::io_context ioc(corosio::uring);

        // Warm recycler & socket service once so steady-state per-connection
        // and per-frame behavior is measured cleanly:
        {
            corosio::local_stream_socket w0(ioc);
            corosio::local_stream_socket r0(ioc);
            assert(!corosio::connect_pair(w0, r0));
            assert(::write(
                       w0.native_handle(),
                       k_http_upgrade_req.data(),
                       k_http_upgrade_req.size()) ==
                   static_cast<ssize_t>(k_http_upgrade_req.size()));
            auto peer0 = run_rfc6455_client_peer(w0.native_handle());
            capy::any_stream raw0(&r0);
            buffered_capy_stream buf0{raw0};
            capy::any_stream top0(&buf0);
            session_summary warm_sum{};
            capy::run_async(
                ioc.get_executor(),
                std::stop_token{},
                capy::get_recycling_memory_resource(),
                [&](capy::results<session_summary> r) {
                    assert(!std::get<0>(r));
                    warm_sum = std::get<1>(r);
                })(capy_run_http_ws_tower(top0, true));
            ioc.run();
            peer0.join();
            assert(warm_sum.clean_close);
            ioc.restart();
        }

        corosio::local_stream_socket s_client(ioc);
        corosio::local_stream_socket s_server(ioc);
        assert(!corosio::connect_pair(s_client, s_server));
        assert(::write(
                   s_client.native_handle(),
                   k_http_upgrade_req.data(),
                   k_http_upgrade_req.size()) ==
               static_cast<ssize_t>(k_http_upgrade_req.size()));
        auto peer = run_rfc6455_client_peer(s_client.native_handle());

        // Preallocate any_stream slots at connection setup:
        capy::any_stream l0_erased(&s_server);
        buffered_capy_stream l1_buffered{l0_erased};
        capy::any_stream l2_erased(&l1_buffered);

        session_summary got{};
        alloc_audit::scoped_new_audit audit;
        capy::run_async(
            ioc.get_executor(),
            std::stop_token{},
            capy::get_recycling_memory_resource(),
            [&](capy::results<session_summary> r) {
                assert(!std::get<0>(r));
                got = std::get<1>(r);
            })(capy_run_http_ws_tower(l2_erased, true));
        ioc.run();
        std::size_t const burst_heap_allocs = audit.allocations();
        peer.join();

        assert(burst_heap_allocs == 0);
        assert(got.headers_parsed == 8);
        assert(got.pongs_sent == 4);
        assert(got.text_frames == 11);
        assert(got.text_bytes == 88);
        assert(got.clean_close);
        assert(l1_buffered.kernel_reads == 2); // 1 HTTP request + 1 WS 16-frame burst
        assert(l1_buffered.ready_hits == 31);  // 31 of 32 WS header/payload reads hit RAM
        assert(l1_buffered.max_depth == 1);
        std::size_t const burst_kernel_reads = l1_buffered.kernel_reads;
        std::size_t const burst_ready_hits = l1_buffered.ready_hits;

        // Verify peer received 4 PONGs (24 B) + 1 CLOSE (4 B) = 28 B:
        std::array<char, 64> peer_rx{};
        ssize_t const tx_back = ::read(
            s_client.native_handle(), peer_rx.data(), peer_rx.size());
        assert(tx_back == 28);

        // Now run 1,000 keep-alive WebSocket frames on the SAME connection
        // to verify 0 steady-state allocations across persistent sessions:
        assert(::write(
                   s_client.native_handle(),
                   keepalive.data(),
                   keepalive.size()) ==
               static_cast<ssize_t>(keepalive.size()));
        ioc.restart();

        session_summary ka_sum{};
        alloc_audit::scoped_new_audit ka_audit;
        capy::run_async(
            ioc.get_executor(),
            std::stop_token{},
            capy::get_recycling_memory_resource(),
            [&](capy::results<session_summary> r) {
                assert(!std::get<0>(r));
                ka_sum = std::get<1>(r);
            })(capy_run_http_ws_tower(l2_erased, false));
        ioc.run();
        assert(ka_audit.allocations() == 0);
        assert(ka_sum.text_frames == 1000);
        assert(ka_sum.clean_close);

        std::printf(
            "[Suite 6A] Handle Tower (HTTP 101 + 16 WS frames): "
            "kernel_reads = %zu, await_ready_hits = %zu, max_depth = %d, "
            "heap_allocs = %zu (1000-frame keepalive allocs = %zu)\n",
            burst_kernel_reads,
            burst_ready_hits,
            l1_buffered.max_depth,
            burst_heap_allocs,
            ka_audit.allocations());
    }

    // 6B: Receiver Leaf + Multi-TU Erased 4-Layer Tower on exec::io_uring
    {
        int sv[2]{-1, -1};
        assert(::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
        assert(::write(
                   sv[0],
                   k_http_upgrade_req.data(),
                   k_http_upgrade_req.size()) ==
               static_cast<ssize_t>(k_http_upgrade_req.size()));

        io_uring::context ctx(64, ::io_uring_params{});
        io_uring::file_descriptor rfd(ctx, sv[1]);
        buffered_sender_stream bstream{&rfd};
        erased_sender_stream estream{&bstream};

        std::vector<std::byte> arena_backing(2 * 1024 * 1024);
        counting_arena_resource pmr_arena(
            arena_backing.data(), arena_backing.size());
        pmr_byte_alloc pmr_alloc(&pmr_arena);

        int sched_calls = 0;
        suite_3::counting_uring_scheduler csched{
            ctx.get_scheduler(), &sched_calls};

        ex::inplace_stop_source loop_stop;
        ex::inplace_stop_source op_stop;
        session_summary got{};

        auto client_peer = run_rfc6455_client_peer(sv[0]);

        alloc_audit::scoped_new_audit audit;
        auto sndr = ex::starts_on(
            csched,
            sender_run_http_ws_tower(
                std::allocator_arg, pmr_alloc, estream, true));
        auto op = ex::connect(
            std::move(sndr),
            tower_summary_rcvr{
                &got, &loop_stop, pmr_alloc, op_stop.get_token()});
        ex::start(op);
        ctx.run(loop_stop.get_token());
        std::size_t const global_allocs = audit.allocations();
        client_peer.join();

        assert(global_allocs == 0);
        assert(got.headers_parsed == 8);
        assert(got.pongs_sent == 4);
        assert(got.text_frames == 11);
        assert(got.text_bytes == 88);
        assert(got.clean_close);
        assert(bstream.kernel_reads == 2); // 1 HTTP request + 1 WS 16-frame burst
        assert(bstream.ram_hits == 31);    // 31 of 32 WS header/payload reads hit RAM

        std::size_t const burst_kernel_reads = bstream.kernel_reads;
        std::size_t const burst_ram_hits = bstream.ram_hits;
        std::size_t const burst_sched = static_cast<std::size_t>(sched_calls);
        std::size_t const burst_pmr_calls = pmr_arena.alloc_count;
        std::size_t const burst_pmr_bytes = pmr_arena.alloc_bytes;

        std::array<char, 64> peer_rx{};
        ssize_t const tx_back = ::read(sv[0], peer_rx.data(), peer_rx.size());
        assert(tx_back == 28); // 4 PONGs + 1 CLOSE

        // Run the identical 1,000-frame keep-alive session on the SAME
        // connection and monotonic frame arena to measure steady-state growth:
        assert(::write(sv[0], keepalive.data(), keepalive.size()) ==
               static_cast<ssize_t>(keepalive.size()));
        ex::inplace_stop_source ka_loop_stop;
        ex::inplace_stop_source ka_op_stop;
        session_summary ka_got{};
        std::size_t const before_ka_bytes = pmr_arena.alloc_bytes;
        int const before_ka_sched = sched_calls;

        auto ka_sndr = ex::starts_on(
            csched,
            sender_run_http_ws_tower(
                std::allocator_arg, pmr_alloc, estream, false));
        auto ka_op = ex::connect(
            std::move(ka_sndr),
            tower_summary_rcvr{
                &ka_got, &ka_loop_stop, pmr_alloc, ka_op_stop.get_token()});
        ex::start(ka_op);
        ctx.run(ka_loop_stop.get_token());
        assert(ka_got.text_frames == 1000);
        assert(ka_got.clean_close);
        std::size_t const ka_pmr_bytes =
            pmr_arena.alloc_bytes - before_ka_bytes;
        int const ka_sched_calls = sched_calls - before_ka_sched;

        std::printf(
            "[Suite 6B] Sender Erased Tower (HTTP 101 + 16 WS frames): "
            "kernel_reads = %zu, ram_hits_suspended = %zu, await_ready_hits = 0, "
            "schedule() calls = %zu, global_allocs = %zu, "
            "pmr_alloc_calls = %zu, pmr_bytes = %zu B "
            "(1000-frame keepalive: +%d schedule(), +%zu B arena)\n",
            burst_kernel_reads,
            burst_ram_hits,
            burst_sched,
            global_allocs,
            burst_pmr_calls,
            burst_pmr_bytes,
            ka_sched_calls,
            ka_pmr_bytes);

        ::close(sv[0]);
        ::close(rfd.release());
    }

    // 6C: Receiver Leaf + Un-erased Pure Sender Combinator WS Loop
    {
        int sv[2]{-1, -1};
        assert(::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
        assert(::write(sv[0], ws_burst.data(), ws_burst.size()) ==
               static_cast<ssize_t>(ws_burst.size()));

        io_uring::context ctx(64, ::io_uring_params{});
        io_uring::file_descriptor rfd(ctx, sv[1]);
        buffered_sender_stream bstream{&rfd};
        session_summary got{};
        std::size_t iter_runs = 0;

        ex::inplace_stop_source loop_stop;
        ex::inplace_stop_source op_stop;

        alloc_audit::scoped_new_audit audit;
        auto pure_sndr = exec::lifetime(
            pure_ws_lifetime_body{&bstream, &got, &iter_runs},
            exec::make_sync_object<pure_ws_frame_locals>());
        auto op = ex::connect(
            std::move(pure_sndr),
            void_stop_rcvr{&loop_stop, op_stop.get_token()});
        ex::start(op);
        ctx.run(loop_stop.get_token());

        assert(audit.allocations() == 0);
        assert(got.pongs_sent == 4);
        assert(got.text_frames == 11);
        assert(got.text_bytes == 88);
        assert(got.clean_close);
        assert(iter_runs == 16);

        std::array<char, 64> peer_rx{};
        ssize_t const tx_back = ::read(sv[0], peer_rx.data(), peer_rx.size());
        assert(tx_back == 28);

        std::printf(
            "[Suite 6C] Pure Sender WS Loop (28 B locals): "
            "op sizeof = %zu B, repeat_until re-connects = %zu, "
            "allocs = %zu\n",
            sizeof(op),
            iter_runs,
            audit.allocations());

        ::close(sv[0]);
        ::close(rfd.release());
    }
}

} // namespace suite_6

int main() {
    suite_1::verify();
    suite_2::verify();
    suite_3::verify();
    suite_4::verify();
    suite_5::verify();
    suite_6::verify();
    std::puts("P4513R0 verification suite: ALL 6 SUITES PASSED.");
    return 0;
}


