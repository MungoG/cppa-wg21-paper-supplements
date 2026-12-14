// P4513R0 Verification Suite: One Continuation Handle at the Reactor Boundary
//
// Compiles and executes all static_assert proofs and allocation-count checks
// in P4513R0 against NVIDIA/stdexec (commit 307b83c5), Boost.Capy (commit
// f32b0d1), and Boost.Corosio (commit d9c558c).
//
// Build on Linux (liburing >= 2.5):
//   g++ -std=c++23 -O2 -pthread -DBOOST_COROSIO_HAVE_LIBURING=1
//       -I<stdexec>/include -I<corosio>/include -I<capy>/include
//       -I<corosio>/example/execution p4513r0-reactor-continuations.cpp
//       <build>/libboost_corosio.a <build>/_deps/capy/libboost_capy.a -luring
//
//   clang++ -std=c++23 -O2 -pthread -DBOOST_COROSIO_HAVE_LIBURING=1
//       -I<stdexec>/include -I<corosio>/include -I<capy>/include
//       -I<corosio>/example/execution p4513r0-reactor-continuations.cpp
//       <build>/libboost_corosio.a <build>/_deps/capy/libboost_capy.a -luring

#ifdef NDEBUG
#undef NDEBUG
#endif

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

#include <exec/any_sender_of.hpp>
#include <exec/completion_behavior.hpp>
#include <exec/env.hpp>
#include <exec/function.hpp>
#include <stdexec/execution.hpp>

#include <array>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <concepts>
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

// ============================================================================
// Thread-scoped global ::operator new auditor
// ============================================================================

template<class T>
struct stop_cb_slot {
    union {
        char dummy_{};
        T value_;
    };
    bool engaged_ = false;

    stop_cb_slot() noexcept {}
    ~stop_cb_slot() { reset(); }

    stop_cb_slot(stop_cb_slot const&) = delete;
    stop_cb_slot& operator=(stop_cb_slot const&) = delete;

    template<class... Args>
    void emplace(Args&&... args) noexcept(std::is_nothrow_constructible_v<T, Args...>) {
        reset();
        ::new (static_cast<void*>(std::addressof(value_))) T(std::forward<Args>(args)...);
        engaged_ = true;
    }

    void reset() noexcept {
        if (engaged_) {
            engaged_ = false;
            value_.~T();
        }
    }
};

namespace alloc_audit {

inline thread_local bool armed = false;
inline thread_local std::size_t count = 0;

struct scoped_new_audit {
    bool prev_armed_;
    std::size_t start_count_;

    scoped_new_audit() noexcept
        : prev_armed_(armed)
        , start_count_(count) {
        std::atomic_signal_fence(std::memory_order_seq_cst);
        armed = true;
        std::atomic_signal_fence(std::memory_order_seq_cst);
    }

    ~scoped_new_audit() {
        std::atomic_signal_fence(std::memory_order_seq_cst);
        armed = prev_armed_;
        std::atomic_signal_fence(std::memory_order_seq_cst);
    }

    std::size_t allocations() const noexcept {
        return count - start_count_;
    }
};

class counting_pmr_resource final : public std::pmr::memory_resource {
    std::pmr::monotonic_buffer_resource upstream_;

public:
    std::size_t alloc_count = 0;

    counting_pmr_resource(void* buf, std::size_t sz) noexcept
        : upstream_(buf, sz, std::pmr::null_memory_resource()) {}

protected:
    void* do_allocate(std::size_t bytes, std::size_t align) override {
        ++alloc_count;
        return upstream_.allocate(bytes, align);
    }

    void do_deallocate(void*, std::size_t, std::size_t) override {}

    bool do_is_equal(std::pmr::memory_resource const& other) const noexcept override {
        return this == &other;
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
// Suite 1 (Section 1): Both OS user_data Continuations Execute at 0 Allocations
// ============================================================================

namespace suite_1 {

struct read_outcome_receiver {
    using receiver_concept = ex::receiver_tag;

    std::size_t* bytes_out;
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
    }

    void set_value(capy::results<std::size_t> r) && noexcept {
        if (ec_out)
            *ec_out = std::get<0>(r);
        if (bytes_out)
            *bytes_out = std::get<1>(r);
    }

    template<class E>
    void set_error(E&&) && noexcept {
        std::abort();
    }

    void set_stopped() && noexcept {
        if (stopped_out) {
            *stopped_out = true;
            return;
        }
        std::abort();
    }
};

// Minimal OS completion-queue model transporting an untyped 64-bit user_data
// token across submission and completion (mirroring sqe.user_data, OVERLAPPED*,
// epoll_event::data.ptr, and kevent::udata).
struct untyped_os_ring {
    struct sqe_entry {
        int fd = -1;
        std::span<std::byte> buf{};
        std::uint64_t user_data = 0;
        std::atomic<bool>* canceled = nullptr;
    };

    struct cqe_entry {
        int res = 0;
        std::uint64_t user_data = 0;
    };

    using complete_fn_t = void (*)(cqe_entry const&) noexcept;

    sqe_entry pending_{};
    bool has_pending_ = false;
    complete_fn_t on_cqe_;

    explicit untyped_os_ring(complete_fn_t fn) noexcept : on_cqe_(fn) {}

    void submit_read(
        int fd,
        std::span<std::byte> buf,
        std::uint64_t user_data,
        std::atomic<bool>* canceled) noexcept {
        pending_ = sqe_entry{fd, buf, user_data, canceled};
        has_pending_ = true;
    }

    void drain_one() noexcept {
        if (!has_pending_)
            return;
        sqe_entry sqe = pending_;
        has_pending_ = false;

        if (sqe.canceled && sqe.canceled->load(std::memory_order_acquire)) {
            on_cqe_(cqe_entry{-ECANCELED, sqe.user_data});
            return;
        }
        ::pollfd pfd{sqe.fd, POLLIN, 0};
        if (::poll(&pfd, 1, 50) > 0 && (pfd.revents & POLLIN) != 0) {
            ssize_t n = ::read(sqe.fd, sqe.buf.data(), sqe.buf.size());
            int res = (n >= 0) ? static_cast<int>(n) : -errno;
            on_cqe_(cqe_entry{res, sqe.user_data});
            return;
        }
        if (sqe.canceled && sqe.canceled->load(std::memory_order_acquire)) {
            on_cqe_(cqe_entry{-ECANCELED, sqe.user_data});
            return;
        }
        on_cqe_(cqe_entry{-EAGAIN, sqe.user_data});
    }
};

// Path A: Wrapped-Receiver leaf (models P4394R0 started_by + P4390R0 stopped_by
// erasing the connected Receiver behind a virtual base in user_data).
struct receiver_continuation_base {
    virtual void complete(int cqe_res) noexcept = 0;
protected:
    ~receiver_continuation_base() = default;
};

inline void complete_receiver_cqe(untyped_os_ring::cqe_entry const& cqe) noexcept {
    auto* cont = reinterpret_cast<receiver_continuation_base*>(cqe.user_data);
    cont->complete(cqe.res);
}

struct receiver_leaf_read_sender {
    using sender_concept = ex::sender_tag;
    using completion_signatures = ex::completion_signatures<
        ex::set_value_t(std::size_t),
        ex::set_error_t(std::error_code),
        ex::set_stopped_t()>;

    untyped_os_ring* ring;
    int fd;
    std::span<std::byte> buf;

    template<class Receiver>
    struct op final : receiver_continuation_base {
        using operation_state_concept = ex::operation_state_tag;
        using stop_token_t = ex::stop_token_of_t<ex::env_of_t<Receiver>>;

        struct on_stop {
            op* self;
            void operator()() const noexcept {
                self->canceled_.store(true, std::memory_order_release);
            }
        };
        using stop_cb_t = ex::stop_callback_for_t<stop_token_t, on_stop>;

        untyped_os_ring* ring_;
        int fd_;
        std::span<std::byte> buf_;
        Receiver rcvr_;
        std::atomic<bool> canceled_{false};
        stop_cb_slot<stop_cb_t> stop_cb_;

        op(untyped_os_ring* r, int f, std::span<std::byte> b, Receiver rcvr) noexcept
            : ring_(r)
            , fd_(f)
            , buf_(b)
            , rcvr_(std::move(rcvr)) {}

        op(op&&) = delete;

        void start() & noexcept {
            auto tok = ex::get_stop_token(ex::get_env(rcvr_));
            if (tok.stop_requested()) {
                ex::set_stopped(std::move(rcvr_));
                return;
            }
            if constexpr (!ex::unstoppable_token<stop_token_t>) {
                if (tok.stop_possible())
                    stop_cb_.emplace(tok, on_stop{this});
            }
            ring_->submit_read(
                fd_,
                buf_,
                reinterpret_cast<std::uint64_t>(
                    static_cast<receiver_continuation_base*>(this)),
                &canceled_);
        }

        void complete(int cqe_res) noexcept override {
            stop_cb_.reset();
            if (cqe_res == -ECANCELED) {
                ex::set_stopped(std::move(rcvr_));
                return;
            }
            if (cqe_res < 0) {
                ex::set_error(
                    std::move(rcvr_),
                    std::error_code(-cqe_res, std::generic_category()));
                return;
            }
            ex::set_value(std::move(rcvr_), static_cast<std::size_t>(cqe_res));
        }
    };

    template<class Receiver>
    auto connect(Receiver rcvr) const noexcept -> op<Receiver> {
        return op<Receiver>{ring, fd, buf, std::move(rcvr)};
    }
};

// Path B: Handle leaf + std::frame_cb (Appendix A: synthesizes
// std::coroutine_handle<> inline with race-safe inline stop_callback_for_t
// over Boost.Corosio's io_uring socket backend at 0 heap allocations).
template<class Awaitable, class Socket, class Ex, class Receiver>
    requires (noexcept(std::declval<Awaitable&>().await_resume()))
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
    stop_cb_slot<stop_cb_t> stop_cb_;
    capy::results<std::size_t> res_{};
    std::atomic<std::uint8_t> outstanding_{2};
    std::atomic<std::uint8_t> flags_{0};
    bool stop_armed_ = false;

    void finish_completion() noexcept {
        stop_cb_.reset();
        aw_.reset();
        if (stop_armed_ &&
            (flags_.load(std::memory_order_acquire) & k_destroyed) != 0) {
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
        if (!stop_armed_ ||
            outstanding_.fetch_sub(1, std::memory_order_acq_rel) == 1)
            finish_completion();
    }

    static void on_resume(capy::frame_cb* p) noexcept {
        auto* self = static_cast<handle_op_state*>(p);
        if (self->chain_.abandoned()) {
            on_destroy(p);
            return;
        }
        self->res_ = self->aw_->await_resume();
        if (self->stop_armed_)
            self->flags_.fetch_or(k_done, std::memory_order_acq_rel);
        self->arrive();
    }

    static void on_destroy(capy::frame_cb* p) noexcept {
        auto* self = static_cast<handle_op_state*>(p);
        if (self->stop_armed_) {
            self->flags_.fetch_or(
                k_done | k_destroyed, std::memory_order_acq_rel);
            self->arrive();
        } else {
            self->aw_.reset();
            ex::set_stopped(std::move(self->rcvr_));
        }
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
                stop_armed_ = true;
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
            if (chain_.abandoned()) {
                if (stop_armed_)
                    arrive();
                return;
            }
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
        if (stop_armed_) {
            auto prev = flags_.fetch_or(k_dispatched, std::memory_order_acq_rel);
            if ((prev & k_stop_req) != 0 && (prev & k_done) == 0 && sock_)
                sock_->cancel();
            arrive();
        }
    }
};

void verify() {
    constexpr std::string_view msg = "reactor-payload";

    // 1A: Wrapped-Receiver leaf over untyped user_data (read + stop = 0 allocs)
    {
        int sv[2]{-1, -1};
        assert(::socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0);
        assert(::write(sv[0], msg.data(), msg.size()) ==
               static_cast<ssize_t>(msg.size()));

        untyped_os_ring ring{&complete_receiver_cqe};
        std::array<std::byte, 32> buf{};
        std::size_t n = 0;
        ex::inplace_stop_source stop_src;

        alloc_audit::scoped_new_audit read_audit;
        auto read_op = ex::connect(
            receiver_leaf_read_sender{&ring, sv[1], std::span<std::byte>(buf)},
            read_outcome_receiver{&n, stop_src.get_token()});
        ex::start(read_op);
        ring.drain_one();
        assert(n == msg.size());
        assert(read_audit.allocations() == 0);

        bool stopped = false;
        ex::inplace_stop_source cancel_src;
        alloc_audit::scoped_new_audit stop_audit;
        auto stop_op = ex::connect(
            receiver_leaf_read_sender{&ring, sv[1], std::span<std::byte>(buf)},
            read_outcome_receiver{nullptr, cancel_src.get_token(), nullptr, &stopped});
        ex::start(stop_op);
        cancel_src.request_stop();
        ring.drain_one();
        assert(stopped);
        assert(stop_audit.allocations() == 0);

        ::close(sv[0]);
        ::close(sv[1]);
    }

    // 1B: Handle leaf + frame_cb over live corosio::uring (read + stop = 0 allocs)
    {
        corosio::io_context ioc(corosio::uring);
        corosio::local_stream_socket s_write(ioc);
        corosio::local_stream_socket s_read(ioc);
        assert(!corosio::connect_pair(s_write, s_read));
        assert(::write(s_write.native_handle(), msg.data(), msg.size()) ==
               static_cast<ssize_t>(msg.size()));

        std::array<char, 32> buf{};
        std::size_t n = 0;
        std::error_code ec;
        ex::inplace_stop_source stop_src;

        {
            alloc_audit::scoped_new_audit read_audit;
            auto aw = s_read.read_some(capy::mutable_buffer(buf.data(), buf.size()));
            handle_op_state<
                decltype(aw),
                corosio::local_stream_socket,
                corosio::io_context::executor_type,
                read_outcome_receiver>
                op(std::move(aw),
                   &s_read,
                   ioc.get_executor(),
                   read_outcome_receiver{&n, stop_src.get_token(), &ec});
            op.start();
            ioc.run();
            assert(!ec);
            assert(n == msg.size());
            assert(read_audit.allocations() == 0);
        }

        ioc.restart();
        bool stopped = false;
        ex::inplace_stop_source cancel_src;
        {
            alloc_audit::scoped_new_audit stop_audit;
            auto aw = s_read.read_some(capy::mutable_buffer(buf.data(), buf.size()));
            handle_op_state<
                decltype(aw),
                corosio::local_stream_socket,
                corosio::io_context::executor_type,
                read_outcome_receiver>
                op(std::move(aw),
                   &s_read,
                   ioc.get_executor(),
                   read_outcome_receiver{
                       nullptr, cancel_src.get_token(), &ec, &stopped});
            op.start();
            cancel_src.request_stop();
            ioc.run();
            assert(stopped);
            assert(stop_audit.allocations() == 0);
        }

        std::puts("[Suite 1] OS pointer erasure & 0-allocation read/stop parity: PASS");
    }
}

} // namespace suite_1

// ============================================================================
// Suite 2 (Section 2): Header Visibility, Separate Compilation, & Route Tables
// ============================================================================

namespace suite_2 {

// Two un-erased sender route handlers with identical completion signatures
// still produce distinct C++ types (!std::is_same_v) whenever their combinator
// trees or lambda closures differ.
inline auto sender_route_chat(
    corosio::local_stream_socket&,
    std::string_view payload) noexcept {
    return ex::just(payload.size())
         | ex::then([](std::size_t n) noexcept { return n; });
}

inline auto sender_route_health(
    corosio::local_stream_socket&,
    std::string_view) noexcept {
    return ex::just(std::size_t{2})
         | ex::then([](std::size_t n) noexcept { return n; });
}

static_assert(!std::is_same_v<
    decltype(sender_route_chat(
        std::declval<corosio::local_stream_socket&>(), std::string_view{})),
    decltype(sender_route_health(
        std::declval<corosio::local_stream_socket&>(), std::string_view{}))>);

// By contrast, separately compiled (.cpp) coroutines share one task<T> type
// and populate a constexpr homogeneous route table.
using route_fn = capy::task<capy::results<std::size_t>> (*)(
    capy::any_stream&,
    std::string_view);

struct route_entry {
    std::string_view path;
    route_fn handler;
};

P4513_NOINLINE capy::task<capy::results<std::size_t>>
coro_route_chat(capy::any_stream&, std::string_view payload) {
    co_return {std::error_code{}, payload.size()};
}

P4513_NOINLINE capy::task<capy::results<std::size_t>>
coro_route_health(capy::any_stream& stream, std::string_view) {
    char const ok[2]{'O', 'K'};
    auto [ec, n] = co_await stream.write_some(capy::const_buffer(ok, 2));
    co_return {ec, n};
}

inline constexpr std::array<route_entry, 2> k_routes{{
    {"/chat", &coro_route_chat},
    {"/health", &coro_route_health},
}};

// Separately compiled coroutine executing N loop iterations in one frame:
P4513_NOINLINE capy::task<std::size_t>
coro_count_chunks(capy::any_read_stream& stream, std::size_t iterations) {
    std::size_t total = 0;
    char ch = '\0';
    for (std::size_t i = 0; i < iterations; ++i) {
        auto [ec, n] = co_await stream.read_some(capy::mutable_buffer(&ch, 1));
        assert(!ec);
        total += n;
    }
    co_return total;
}

struct sync_mem_stream {
    std::string_view src;
    std::size_t pos = 0;

    template<capy::MutableBufferSequence MB>
    auto read_some(MB const& buffers) noexcept {
        auto one = capy::make_buffer(src.data() + pos, 1);
        std::size_t n = capy::buffer_copy(buffers, one);
        pos += n;
        return capy::ready(std::error_code{}, n);
    }
};

void verify() {
    // Verify 1 unavoidable frame allocation on an unpooled .cpp task<T> call,
    // and 0 additional allocations across N = 64 loop iterations inside it:
    std::string const data(64, 'x');
    sync_mem_stream mem{data};
    capy::any_read_stream erased(&mem);

    capy::set_current_frame_allocator(std::pmr::new_delete_resource());
    std::size_t got = 0;
    {
        alloc_audit::scoped_new_audit call_audit;
        auto t = coro_count_chunks(erased, 64);
        assert(call_audit.allocations() == 1);

        struct root_waiter final : private capy::frame_cb {
            bool done = false;
            static void on_resume(capy::frame_cb* p) noexcept {
                static_cast<root_waiter*>(p)->done = true;
            }
            static void on_destroy(capy::frame_cb*) noexcept {}
            root_waiter() noexcept
                : capy::frame_cb(
                    capy::frame_cb_target<&on_resume, &on_destroy>{}) {}
            using capy::frame_cb::handle;
        } root;

        alloc_audit::scoped_new_audit loop_audit;
        capy::await_context env{};
        env.frame_allocator = std::pmr::new_delete_resource();
        auto h = t.handle();
        h.promise().set_continuation(root.handle());
        h.promise().set_environment(&env);
        h.resume();
        assert(root.done);
        got = h.promise().result();
        assert(loop_audit.allocations() == 0);
    }
    assert(got == 64);
    assert(k_routes.size() == 2);
    std::puts("[Suite 2] Header types (!is_same_v), .cpp task (1 alloc), N loop (0 allocs): PASS");
}

} // namespace suite_2

// ============================================================================
// Suite 3 (Section 3): Type-Erased Streams, Receiver Embedding, & Static SBO
// ============================================================================

namespace suite_3 {

// Concrete ReadStream whose awaitable carries transport state exceeding fixed
// inline small-buffer capacities, modeling TLS and stoppable OS leaves.
struct heavy_read_stream {
    std::string_view src;
    std::size_t pos = 0;

    template<capy::MutableBufferSequence MB>
    struct heavy_awaitable {
        heavy_read_stream* self;
        MB bufs;
        std::array<std::byte, 192> transport_state{};

        bool await_ready() const noexcept { return false; }

        std::coroutine_handle<> await_suspend(
            std::coroutine_handle<> h,
            capy::await_context const*) noexcept {
            (void)transport_state;
            return h;
        }

        capy::results<std::size_t> await_resume() noexcept {
            if (self->pos >= self->src.size())
                return {make_error_code(capy::error::eof), 0};
            auto one = capy::make_buffer(self->src.data() + self->pos, 1);
            std::size_t n = capy::buffer_copy(bufs, one);
            self->pos += n;
            return {std::error_code{}, n};
        }
    };

    template<capy::MutableBufferSequence MB>
    auto read_some(MB const& buffers) noexcept {
        return heavy_awaitable<MB>{this, buffers};
    }
};

// Non-coroutine sender caller driving capy::any_read_stream via capy::frame_cb:
template<class Receiver>
struct any_stream_frame_op final : private capy::frame_cb {
    using operation_state_concept = ex::operation_state_tag;
    using aw_t = decltype(
        std::declval<capy::any_read_stream&>().read_some(
            std::declval<capy::mutable_buffer>()));

    std::optional<aw_t> aw_;
    capy::await_context ctx_{};
    Receiver rcvr_;

    static void on_resume(capy::frame_cb* p) noexcept {
        auto* self = static_cast<any_stream_frame_op*>(p);
        auto [ec, n] = self->aw_->await_resume();
        self->aw_.reset();
        (void)ec;
        ex::set_value(std::move(self->rcvr_), n);
    }

    static void on_destroy(capy::frame_cb* p) noexcept {
        auto* self = static_cast<any_stream_frame_op*>(p);
        self->aw_.reset();
        ex::set_stopped(std::move(self->rcvr_));
    }

    any_stream_frame_op(
        capy::any_read_stream& s,
        capy::mutable_buffer b,
        Receiver r)
        : capy::frame_cb(
            capy::frame_cb_target<&on_resume, &on_destroy>{})
        , aw_(std::in_place, s.read_some(b))
        , rcvr_(std::move(r)) {}

    any_stream_frame_op(any_stream_frame_op&&) = delete;

    void start() & noexcept {
        if (aw_->await_ready()) {
            on_resume(this);
            return;
        }
        auto next = aw_->await_suspend(this->handle(), &ctx_);
        if (next != std::noop_coroutine())
            next.resume();
    }
};

struct any_stream_read_sender {
    using sender_concept = ex::sender_tag;
    using completion_signatures = ex::completion_signatures<
        ex::set_value_t(std::size_t),
        ex::set_stopped_t()>;

    capy::any_read_stream* stream;
    capy::mutable_buffer buf;

    template<class Receiver>
    auto connect(Receiver r) const -> any_stream_frame_op<Receiver> {
        return any_stream_frame_op<Receiver>{*stream, buf, std::move(r)};
    }
};

// Small sender (<= SBO) vs Heavy sender (> SBO) for Receiver-leaf erasure:
struct tiny_leaf_sender {
    using sender_concept = ex::sender_tag;
    using completion_signatures = ex::completion_signatures<
        ex::set_value_t(std::size_t),
        ex::set_error_t(std::exception_ptr),
        ex::set_stopped_t()>;

    std::size_t n;

    template<class Receiver>
    struct op {
        using operation_state_concept = ex::operation_state_tag;
        std::size_t val;
        Receiver rcvr;
        op(std::size_t v, Receiver r) noexcept : val(v), rcvr(std::move(r)) {}
        op(op&&) = delete;
        void start() & noexcept { ex::set_value(std::move(rcvr), val); }
    };

    template<class Receiver>
    auto connect(Receiver r) const noexcept -> op<Receiver> {
        return op<Receiver>{n, std::move(r)};
    }
};

// Small sender descriptor (<= sender SBO), heavy connected opstate (> op SBO):
struct medium_leaf_sender {
    using sender_concept = ex::sender_tag;
    using completion_signatures = ex::completion_signatures<
        ex::set_value_t(std::size_t),
        ex::set_error_t(std::exception_ptr),
        ex::set_stopped_t()>;

    std::size_t n;

    template<class Receiver>
    struct op {
        using operation_state_concept = ex::operation_state_tag;
        std::size_t val;
        std::array<std::byte, 192> transport_state{};
        Receiver rcvr;
        op(std::size_t v, Receiver r) noexcept : val(v), rcvr(std::move(r)) {}
        op(op&&) = delete;
        void start() & noexcept {
            (void)transport_state;
            ex::set_value(std::move(rcvr), val);
        }
    };

    template<class Receiver>
    auto connect(Receiver r) const noexcept -> op<Receiver> {
        return op<Receiver>{n, std::move(r)};
    }
};

// Multi-field / composed sender (> sender SBO) and heavy opstate (> op SBO):
struct heavy_leaf_sender {
    using sender_concept = ex::sender_tag;
    using completion_signatures = ex::completion_signatures<
        ex::set_value_t(std::size_t),
        ex::set_error_t(std::exception_ptr),
        ex::set_stopped_t()>;

    std::size_t n;
    std::array<std::byte, 192> transport_descriptor{};

    template<class Receiver>
    struct op {
        using operation_state_concept = ex::operation_state_tag;
        std::size_t val;
        std::array<std::byte, 192> transport_state{};
        Receiver rcvr;
        op(std::size_t v, std::array<std::byte, 192> const& td, Receiver r) noexcept
            : val(v), transport_state(td), rcvr(std::move(r)) {}
        op(op&&) = delete;
        void start() & noexcept {
            (void)transport_state;
            ex::set_value(std::move(rcvr), val);
        }
    };

    template<class Receiver>
    auto connect(Receiver r) const noexcept -> op<Receiver> {
        return op<Receiver>{n, transport_descriptor, std::move(r)};
    }
};

using any_rcvr_t = exec::any_receiver<ex::completion_signatures<
    ex::set_value_t(std::size_t),
    ex::set_error_t(std::exception_ptr),
    ex::set_stopped_t()>>;
using any_sndr_t = exec::any_sender<any_rcvr_t>;

using pmr_fn_queries_t = exec::queries<
    std::pmr::polymorphic_allocator<std::byte>(exec::get_frame_allocator_t) noexcept>;

using fn_sndr_t = exec::function<
    ex::sender_tag(std::size_t),
    ex::completion_signatures<
        ex::set_value_t(std::size_t),
        ex::set_error_t(std::exception_ptr),
        ex::set_stopped_t()>>;

using fn_pmr_sndr_t = exec::function<
    ex::sender_tag(std::size_t),
    ex::completion_signatures<
        ex::set_value_t(std::size_t),
        ex::set_error_t(std::exception_ptr),
        ex::set_stopped_t()>,
    pmr_fn_queries_t>;

struct tiny_factory {
    auto operator()(std::size_t n) const noexcept { return tiny_leaf_sender{n}; }
};

struct heavy_factory {
    auto operator()(std::size_t n) const noexcept { return heavy_leaf_sender{n}; }
};

// Simulate separately compiled (.cpp) stream operations:
P4513_NOINLINE fn_sndr_t erased_fn_tiny(std::size_t n) {
    return fn_sndr_t(std::move(n), tiny_factory{});
}

P4513_NOINLINE fn_sndr_t erased_fn_heavy(std::size_t n) {
    return fn_sndr_t(std::move(n), heavy_factory{});
}

P4513_NOINLINE fn_pmr_sndr_t erased_fn_pmr_heavy(std::size_t n) {
    return fn_pmr_sndr_t(std::move(n), heavy_factory{});
}

P4513_NOINLINE any_sndr_t erased_any_tiny(std::size_t n) {
    return tiny_leaf_sender{n};
}

P4513_NOINLINE any_sndr_t erased_any_medium(std::size_t n) {
    return medium_leaf_sender{n};
}

P4513_NOINLINE any_sndr_t erased_any_heavy(std::size_t n) {
    return heavy_leaf_sender{n};
}

struct count_rcvr {
    using receiver_concept = ex::receiver_tag;
    std::size_t* total;
    void set_value(std::size_t n) && noexcept { *total += n; }
    void set_error(std::exception_ptr) && noexcept { std::abort(); }
    void set_stopped() && noexcept { std::abort(); }
};

struct pmr_count_rcvr {
    using receiver_concept = ex::receiver_tag;
    std::size_t* total;
    std::pmr::polymorphic_allocator<std::byte> alloc;

    struct env {
        std::pmr::polymorphic_allocator<std::byte> a;
        auto query(exec::get_frame_allocator_t) const noexcept { return a; }
    };

    auto get_env() const noexcept -> env { return env{alloc}; }
    void set_value(std::size_t n) && noexcept { *total += n; }
    void set_error(std::exception_ptr) && noexcept { std::abort(); }
    void set_stopped() && noexcept { std::abort(); }
};

void verify() {
    constexpr std::size_t k_iters = 64;
    std::string const payload(k_iters + 1, 'z');

    // 3A: Handle leaf (capy::any_read_stream + frame_cb sender caller) over
    // a > SBO concrete stream: 0 allocations for 1 read and 0 for N = 64 reads!
    {
        heavy_read_stream heavy{payload};
        capy::any_read_stream erased(&heavy); // Setup once per stream
        char ch = '\0';
        std::size_t total = 0;

        {
            alloc_audit::scoped_new_audit one_audit;
            auto op = ex::connect(
                any_stream_read_sender{&erased, capy::mutable_buffer(&ch, 1)},
                count_rcvr{&total});
            ex::start(op);
            assert(total == 1);
            assert(one_audit.allocations() == 0);
        }

        {
            alloc_audit::scoped_new_audit n_audit;
            for (std::size_t i = 0; i < k_iters; ++i) {
                auto op = ex::connect(
                    any_stream_read_sender{&erased, capy::mutable_buffer(&ch, 1)},
                    count_rcvr{&total});
                ex::start(op);
            }
            assert(total == 1 + k_iters);
            assert(n_audit.allocations() == 0);
        }
    }

    // 3B: Wrapped Receiver <= SBO (tiny 8-byte leaf): 0 allocations
    {
        std::size_t total = 0;
        alloc_audit::scoped_new_audit fn_sbo_audit;
        for (std::size_t i = 0; i < k_iters; ++i) {
            auto op = ex::connect(erased_fn_tiny(1), count_rcvr{&total});
            ex::start(op);
        }
        assert(total == k_iters);
        assert(fn_sbo_audit.allocations() == 0);

        alloc_audit::scoped_new_audit any_sbo_audit;
        for (std::size_t i = 0; i < k_iters; ++i) {
            auto op = ex::connect(erased_any_tiny(1), count_rcvr{&total});
            ex::start(op);
        }
        assert(total == 2 * k_iters);
        assert(any_sbo_audit.allocations() == 0);
    }

    // 3C: Wrapped Receiver > SBO:
    //   - exec::function allocates 1 per op (N = 64 across 64 reads)
    //   - exec::any_sender allocates 2 per op (2N = 128 across 64 reads)
    {
        std::size_t total = 0;

        {
            alloc_audit::scoped_new_audit fn_one;
            auto op = ex::connect(erased_fn_heavy(1), count_rcvr{&total});
            ex::start(op);
            assert(fn_one.allocations() == 1);
        }
        {
            alloc_audit::scoped_new_audit fn_n;
            for (std::size_t i = 0; i < k_iters; ++i) {
                auto op = ex::connect(erased_fn_heavy(1), count_rcvr{&total});
                ex::start(op);
            }
            assert(fn_n.allocations() == k_iters);
        }

        // Same N = 64 allocations when routed to get_frame_allocator PMR:
        {
            std::array<std::byte, 32768> buf{};
            alloc_audit::counting_pmr_resource pmr{buf.data(), buf.size()};
            std::pmr::polymorphic_allocator<std::byte> alloc(&pmr);

            alloc_audit::scoped_new_audit global_audit;
            for (std::size_t i = 0; i < k_iters; ++i) {
                auto op = ex::connect(
                    erased_fn_pmr_heavy(1), pmr_count_rcvr{&total, alloc});
                ex::start(op);
            }
            assert(global_audit.allocations() == 0);
            assert(pmr.alloc_count == k_iters);
        }

        {
            alloc_audit::scoped_new_audit any_med_one;
            auto op = ex::connect(erased_any_medium(1), count_rcvr{&total});
            ex::start(op);
            assert(any_med_one.allocations() == 1);
        }
        {
            alloc_audit::scoped_new_audit any_med_n;
            for (std::size_t i = 0; i < k_iters; ++i) {
                auto op = ex::connect(erased_any_medium(1), count_rcvr{&total});
                ex::start(op);
            }
            assert(any_med_n.allocations() == k_iters);
        }
        {
            alloc_audit::scoped_new_audit any_one;
            auto op = ex::connect(erased_any_heavy(1), count_rcvr{&total});
            ex::start(op);
            assert(any_one.allocations() == 2);
        }
        {
            alloc_audit::scoped_new_audit any_n;
            for (std::size_t i = 0; i < k_iters; ++i) {
                auto op = ex::connect(erased_any_heavy(1), count_rcvr{&total});
                ex::start(op);
            }
            assert(any_n.allocations() == 2 * k_iters);
        }
    }

    std::puts("[Suite 3] any_stream (0 allocs > SBO) vs function (N) & any_sender (2N): PASS");
}

} // namespace suite_3

// ============================================================================
// Suite 4 (Section 4): Single-Phase start() Eliminates Buffered await_ready()
// ============================================================================

namespace suite_4 {

struct dummy_coro {
    struct promise_type {
        dummy_coro get_return_object() noexcept {
            return dummy_coro{
                std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_always final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::abort(); }
        std::coroutine_handle<> unhandled_stopped() noexcept {
            return std::noop_coroutine();
        }
    };
    std::coroutine_handle<promise_type> h;
    explicit dummy_coro(std::coroutine_handle<promise_type> ch) noexcept : h(ch) {}
    ~dummy_coro() {
        if (h)
            h.destroy();
    }
};

// 4A: Compile-time proof that C++26 as_awaitable hardcodes await_ready == false
// across concrete (Header), <= SBO, and > SBO senders:
using dummy_prom_t = dummy_coro::promise_type;
using header_awaiter_t = decltype(ex::as_awaitable(
    std::declval<suite_3::tiny_leaf_sender>(), std::declval<dummy_prom_t&>()));
using sbo_fn_awaiter_t = decltype(ex::as_awaitable(
    std::declval<suite_3::fn_sndr_t>(), std::declval<dummy_prom_t&>()));
using any_sndr_awaiter_t = decltype(ex::as_awaitable(
    std::declval<suite_3::any_sndr_t>(), std::declval<dummy_prom_t&>()));

static_assert(!header_awaiter_t::await_ready());
static_assert(!sbo_fn_awaiter_t::await_ready());
static_assert(!any_sndr_awaiter_t::await_ready());

// Counting infallible scheduler to observe affine rescheduling in STDEXEC::task:
struct counting_loop_scheduler {
    using scheduler_concept = ex::scheduler_tag;
    int* schedule_calls;

    bool operator==(counting_loop_scheduler const&) const noexcept = default;

    struct sched_sender {
        using sender_concept = ex::sender_tag;
        using completion_signatures = ex::completion_signatures<ex::set_value_t()>;
        int* calls;

        struct attrs {
            int* calls;
            auto query(ex::get_completion_scheduler_t<ex::set_value_t>) const noexcept
                -> counting_loop_scheduler {
                return counting_loop_scheduler{calls};
            }
        };

        auto get_env() const noexcept -> attrs { return attrs{calls}; }

        template<class Receiver>
        struct op {
            using operation_state_concept = ex::operation_state_tag;
            int* c;
            Receiver rcvr;
            op(int* p, Receiver r) noexcept : c(p), rcvr(std::move(r)) {}
            op(op&&) = delete;
            void start() & noexcept {
                ++(*c);
                ex::set_value(std::move(rcvr));
            }
        };

        template<class Receiver>
        auto connect(Receiver r) const noexcept -> op<Receiver> {
            return op<Receiver>{calls, std::move(r)};
        }
    };

    auto schedule() const noexcept -> sched_sender {
        return sched_sender{schedule_calls};
    }
};
static_assert(ex::scheduler<counting_loop_scheduler>);

struct task_env {
    using allocator_type = std::pmr::polymorphic_allocator<std::byte>;
    using start_scheduler_type = counting_loop_scheduler;
};
template<class T>
using tracked_task = ex::task<T, task_env>;

// Verify that concrete asynchronous_affine attributes are stripped by exec::function:
using marked_concrete_t = decltype(exec::write_attrs(
    std::declval<suite_3::tiny_leaf_sender>(),
    ex::env{
        ex::prop{
            exec::get_completion_behavior_t<ex::set_value_t>{},
            exec::completion_behavior::asynchronous_affine},
        ex::prop{
            exec::get_completion_behavior_t<ex::set_error_t>{},
            exec::completion_behavior::asynchronous_affine},
        ex::prop{
            exec::get_completion_behavior_t<ex::set_stopped_t>{},
            exec::completion_behavior::asynchronous_affine}}));
using task_prom_env_t = ex::env_of_t<tracked_task<std::size_t>::promise_type>;
static_assert(ex::__affine::__is_affine<marked_concrete_t, task_prom_env_t>);
static_assert(!ex::__affine::__is_affine<suite_3::fn_sndr_t, task_prom_env_t>);

// Buffered handle-leaf stream (1 OS read fills 4 KiB buffer, K reads hit RAM):
struct buffered_handle_stream {
    capy::any_stream& inner;
    std::array<char, 4096> buf{};
    std::size_t pos = 0;
    std::size_t len = 0;
    std::size_t os_reads = 0;
    std::size_t ready_hits = 0;

    template<capy::MutableBufferSequence MB>
    struct read_op {
        buffered_handle_stream* self;
        MB dst;
        using inner_aw_t = decltype(
            std::declval<capy::any_stream&>().read_some(
                std::declval<capy::mutable_buffer>()));
        std::optional<inner_aw_t> fill_aw;
        capy::results<std::size_t> fast_res{};
        bool is_fast = false;

        bool await_ready() noexcept {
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
            ++self->os_reads;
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
static_assert(capy::Stream<buffered_handle_stream>);

P4513_NOINLINE capy::task<std::size_t>
read_n_buffered_handle(capy::any_stream& s, std::size_t count) {
    std::size_t total = 0;
    char hdr[2]{};
    for (std::size_t i = 0; i < count; ++i) {
        auto [ec, n] = co_await s.read_some(capy::mutable_buffer(hdr, 2));
        assert(!ec && n == 2);
        total += n;
    }
    co_return total;
}

// Lazy buffered sender stream behind exec::function:
// Under [exec.async.ops], inspecting or mutating buf[pos..len] must wait until
// start(op) (after connect(sndr, rcvr) has already sized and allocated op).
// Consequently, connect() must allocate the refill-capable opstate (> SBO) on
// EVERY buffered RAM co_await!
struct buffered_sender_stream {
    std::string_view wire;
    std::array<std::byte, 4096> buf{};
    std::size_t wire_pos = 0;
    std::size_t pos = 0;
    std::size_t len = 0;
    std::size_t os_reads = 0;
    std::size_t ram_hits = 0;

    struct lazy_read_sender {
        using sender_concept = ex::sender_tag;
        using completion_signatures = ex::completion_signatures<
            ex::set_value_t(std::size_t),
            ex::set_error_t(std::exception_ptr),
            ex::set_stopped_t()>;

        buffered_sender_stream* self;
        std::span<std::byte> dst;

        template<class Receiver>
        struct op {
            using operation_state_concept = ex::operation_state_tag;
            buffered_sender_stream* s;
            std::span<std::byte> out;
            std::array<std::byte, 192> refill_op_state{};
            Receiver rcvr;

            op(buffered_sender_stream* st, std::span<std::byte> d, Receiver r) noexcept
                : s(st), out(d), rcvr(std::move(r)) {}
            op(op&&) = delete;

            void start() & noexcept {
                (void)refill_op_state;
                if (s->pos < s->len) {
                    ++s->ram_hits;
                    std::size_t avail = s->len - s->pos;
                    std::size_t n = avail < out.size() ? avail : out.size();
                    std::memcpy(out.data(), s->buf.data() + s->pos, n);
                    s->pos += n;
                    ex::set_value(std::move(rcvr), n);
                    return;
                }
                ++s->os_reads;
                std::size_t rem = s->wire.size() - s->wire_pos;
                std::size_t chunk = rem < s->buf.size() ? rem : s->buf.size();
                std::memcpy(s->buf.data(), s->wire.data() + s->wire_pos, chunk);
                s->wire_pos += chunk;
                s->len = chunk;
                std::size_t n = chunk < out.size() ? chunk : out.size();
                std::memcpy(out.data(), s->buf.data(), n);
                s->pos = n;
                ex::set_value(std::move(rcvr), n);
            }
        };

        template<class Receiver>
        auto connect(Receiver r) const noexcept -> op<Receiver> {
            return op<Receiver>{self, dst, std::move(r)};
        }
    };

    lazy_read_sender read_some_concrete(std::span<std::byte> dst) noexcept {
        return lazy_read_sender{this, dst};
    }
};

using task_alloc_queries_t = exec::queries<
    std::pmr::polymorphic_allocator<std::byte>(ex::get_allocator_t) noexcept>;

using erased_buf_read_t = exec::function<
    ex::sender_tag(buffered_sender_stream*, std::span<std::byte>),
    ex::completion_signatures<
        ex::set_value_t(std::size_t),
        ex::set_error_t(std::exception_ptr),
        ex::set_stopped_t()>,
    task_alloc_queries_t>;

struct buf_read_factory {
    auto operator()(buffered_sender_stream* s, std::span<std::byte> dst) const noexcept {
        return s->read_some_concrete(dst);
    }
};

P4513_NOINLINE erased_buf_read_t
erased_buffered_read(buffered_sender_stream* s, std::span<std::byte> dst) {
    return erased_buf_read_t(std::move(s), std::move(dst), buf_read_factory{});
}

P4513_NOINLINE tracked_task<std::size_t>
read_n_buffered_sender(
    std::allocator_arg_t,
    std::pmr::polymorphic_allocator<std::byte>,
    buffered_sender_stream* s,
    std::size_t count) {
    std::size_t total = 0;
    std::byte hdr[2]{};
    for (std::size_t i = 0; i < count; ++i) {
        total += co_await erased_buffered_read(s, std::span<std::byte>(hdr, 2));
    }
    co_return total;
}

struct tracked_task_rcvr {
    using receiver_concept = ex::receiver_tag;
    std::size_t* out;
    std::pmr::polymorphic_allocator<std::byte> alloc;

    struct env {
        std::pmr::polymorphic_allocator<std::byte> a;
        auto query(ex::get_allocator_t) const noexcept { return a; }
        auto query(exec::get_frame_allocator_t) const noexcept { return a; }
    };
    auto get_env() const noexcept -> env { return env{alloc}; }
    void set_value(std::size_t n) && noexcept { *out = n; }
    template<class E>
    void set_error(E&&) && noexcept { std::abort(); }
    void set_stopped() && noexcept { std::abort(); }
};

void verify() {
    constexpr std::size_t k_reads = 32;
    std::string const wire(k_reads * 2, 'm');

    // 4B: Handle leaf buffered stream over live corosio::uring:
    // 1 OS read + 31 inline await_ready() RAM hits, 0 per-read allocations!
    {
        corosio::io_context ioc(corosio::uring);
        corosio::local_stream_socket s_write(ioc);
        corosio::local_stream_socket s_read(ioc);
        assert(!corosio::connect_pair(s_write, s_read));
        assert(::write(s_write.native_handle(), wire.data(), wire.size()) ==
               static_cast<ssize_t>(wire.size()));

        capy::any_stream raw_erased(&s_read);
        buffered_handle_stream bstream{raw_erased};
        capy::any_stream top_erased(&bstream);

        // Warm thread-local recycler so we measure steady-state stream reads:
        capy::set_current_frame_allocator(capy::get_recycling_memory_resource());
        {
            corosio::local_stream_socket wa(ioc), wb(ioc);
            assert(!corosio::connect_pair(wa, wb));
            assert(::write(wa.native_handle(), "mm", 2) == 2);
            capy::any_stream wr(&wb);
            buffered_handle_stream wbs{wr};
            capy::any_stream wt(&wbs);
            std::size_t wn = 0;
            capy::run_async(ioc.get_executor(), [&](std::size_t r) { wn = r; })(
                read_n_buffered_handle(wt, 1));
            ioc.run();
            ioc.restart();
            assert(wn == 2);
        }

        std::size_t got = 0;
        alloc_audit::scoped_new_audit audit;
        capy::run_async(ioc.get_executor(), [&](std::size_t r) { got = r; })(
            read_n_buffered_handle(top_erased, k_reads));
        ioc.run();

        assert(got == wire.size());
        assert(bstream.os_reads == 1);
        assert(bstream.ready_hits == k_reads - 1);
        assert(audit.allocations() == 0);
    }

    // 4C: Erased buffered sender stream awaited in STDEXEC::task:
    // 1 refill + 31 RAM hits still trigger 1 task frame + 32 connect() allocs
    // and 1 starts_on + 32 affine schedule() hops!
    {
        std::array<std::byte, 65536> arena_buf{};
        alloc_audit::counting_pmr_resource pmr{arena_buf.data(), arena_buf.size()};
        std::pmr::polymorphic_allocator<std::byte> alloc(&pmr);

        buffered_sender_stream bstream{wire};
        int sched_calls = 0;
        counting_loop_scheduler sched{&sched_calls};
        std::size_t got = 0;

        alloc_audit::scoped_new_audit global_audit;
        auto sndr = ex::starts_on(
            sched,
            read_n_buffered_sender(
                std::allocator_arg, alloc, &bstream, k_reads));
        auto op = ex::connect(
            std::move(sndr), tracked_task_rcvr{&got, alloc});
        ex::start(op);

        assert(got == wire.size());
        assert(bstream.os_reads == 1);
        assert(bstream.ram_hits == k_reads - 1);
        assert(global_audit.allocations() == 0);
        // 1 task coroutine frame + k_reads (32) connect() opstate allocations:
        assert(pmr.alloc_count == 1 + k_reads);
        // 1 starts_on schedule() + k_reads (32) affine reschedule hops:
        assert(sched_calls == static_cast<int>(1 + k_reads));
    }

    std::puts("[Suite 4] Buffered await_ready (31/32 inline, 0 allocs) vs sender (32 allocs, 32 suspends): PASS");
}

} // namespace suite_4

// ============================================================================
// Suite 5 (Section 5): Tail-Call Symmetric Transfer via frame_cb_transfer_target
// ============================================================================
//
// Standalone x86-64 harness mirroring GCC libstdc++ commit 753d9ed's internal
// <coroutine> lowering (P4126R2 Section 6). In a standard library,
// transfer_frame_cb's thunk and layout remain inside <coroutine> under compiler
// control rather than exposed in user code (P4126R2 Section 3).

namespace suite_5 {

class transfer_frame_cb;

template<
    std::coroutine_handle<> (*Resume)(transfer_frame_cb*),
    void (*Destroy)(transfer_frame_cb*) noexcept>
struct frame_cb_transfer_target {};

class transfer_frame_cb {
    using slot_fn_t = void (*)(void*);

    template<std::coroutine_handle<> (*Resume)(transfer_frame_cb*)>
    static void resume_thunk(void* raw) {
        void* addr = Resume(static_cast<transfer_frame_cb*>(raw)).address();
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

P4513_NOINLINE bare_coro run_ping_pong_coro(ping_pong_op& op, std::size_t iterations) {
    for (std::size_t i = 0; i < iterations; ++i)
        co_await op.step();
}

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
#if defined(__OPTIMIZE__)
    constexpr std::size_t k_hops = 1'000'000;
    constexpr std::size_t k_bounces = 500'000;
#else
    constexpr std::size_t k_hops = 64;
    constexpr std::size_t k_bounces = 64;
#endif
    {
        alloc_audit::scoped_new_audit audit;
        self_hop_op op{k_hops};
        op.run();
        assert(op.remaining == 0);
        assert(op.active_scopes == 0);
#if defined(__OPTIMIZE__)
        assert(op.first_fp == op.last_fp);
#endif
        assert(audit.allocations() == 0);
    }

    {
        ping_pong_op op;
        bare_coro c = run_ping_pong_coro(op, k_bounces);
        alloc_audit::scoped_new_audit audit;
        c.h.resume();
        assert(c.h.done());
        assert(op.bounces == k_bounces);
#if defined(__OPTIMIZE__)
        assert(op.first_fp == op.last_fp);
#endif
        assert(audit.allocations() == 0);
    }

    {
        alloc_audit::scoped_new_audit audit;
        repeat_until_transfer_op loop{k_hops};
        loop.run();
        assert(loop.done);
        assert(loop.iterations == k_hops);
        assert(loop.active_scopes == 0);
#if defined(__OPTIMIZE__)
        assert(loop.first_fp == loop.last_fp);
#endif
        assert(audit.allocations() == 0);
    }

    std::puts("[Suite 5] 1,000,000-step constant-stack symmetric transfer (0 allocs): PASS");
}

} // namespace suite_5

// ============================================================================
// Suite 6 (Section 6): Race-Safe Inline Stop & Zero-Allocation Scope Cleanup
// ============================================================================

namespace suite_6 {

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
        void* prev = parked.exchange(
            cancel_sentinel(), std::memory_order_acq_rel);
        if (prev != nullptr && prev != cancel_sentinel()) {
            canceled.store(true, std::memory_order_release);
            std::coroutine_handle<>::from_address(prev).resume();
        }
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
    stop_cb_slot<stop_cb_t> stop_cb_;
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

// P3955R3 exit_scope_sender_in requirements: nothrow decay-copyable/movable,
// infallible set_value_t() completion, and nothrow connection.
template<class Env>
struct scope_exit_archetype_rcvr {
    using receiver_concept = ex::receiver_tag;
    Env env_;
    auto get_env() const noexcept -> Env { return env_; }
    void set_value() && noexcept {}
};

template<class S, class Env = ex::env<>>
concept p3955_exit_scope_sender_in =
    ex::sender_in<S, Env> &&
    std::is_nothrow_constructible_v<std::remove_cvref_t<S>, S> &&
    std::is_nothrow_move_constructible_v<std::remove_cvref_t<S>> &&
    std::same_as<
        ex::completion_signatures_of_t<S, Env>,
        ex::completion_signatures<ex::set_value_t()>> &&
    ex::sender_to<S, scope_exit_archetype_rcvr<Env>> &&
    noexcept(ex::connect(std::declval<S>(), std::declval<scope_exit_archetype_rcvr<Env>>()));

struct awaitable_close_op {
    corosio::local_stream_socket* sock;
    int* close_count;

    bool await_ready() const noexcept { return false; }

    std::coroutine_handle<> await_suspend(std::coroutine_handle<> h) noexcept {
        sock->close();
        ++(*close_count);
        return h;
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
            if (aw_.await_ready()) {
                on_resume(this);
                return;
            }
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

using stoppable_exit_env_t = ex::prop<ex::get_stop_token_t, ex::inplace_stop_token>;
static_assert(p3955_exit_scope_sender_in<frame_cb_close_sender>);
static_assert(p3955_exit_scope_sender_in<frame_cb_close_sender, stoppable_exit_env_t>);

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

void verify() {
    // 6A: Race-safe inline stop_callback_for_t over frame_cb at 0 allocations:
    {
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

        {
            ex::inplace_stop_source stop_src;
            std::atomic<bool> stopped{false};

            alloc_audit::scoped_new_audit audit;
            inline_stoppable_frame_op<cancel_rcvr> op(
                cancel_rcvr{stop_src.get_token(), &stopped});
            op.start();
            stop_src.request_stop();
            assert(stopped.load(std::memory_order_acquire));
            assert(audit.allocations() == 0);
        }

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

        std::size_t main_allocs = 0;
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
            main_allocs = main_audit.allocations();
        }
        stopper.join();
        assert(main_allocs == 0 && worker_allocs == 0);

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
    }

    // 6B: Live corosio::uring read + infallible frame_cb_close_sender pipeline
    // executing at 0 dynamic allocations:
    {
        corosio::io_context ioc(corosio::uring);
        {
            corosio::local_stream_socket wa(ioc), wb(ioc);
            assert(!corosio::connect_pair(wa, wb));
        }

        corosio::local_stream_socket peer(ioc);
        corosio::local_stream_socket sock(ioc);
        assert(!corosio::connect_pair(sock, peer));
        assert(::write(peer.native_handle(), "scoped", 6) == 6);

        int closes = 0;
        std::size_t transferred = 0;
        std::array<char, 16> rx{};

        alloc_audit::scoped_new_audit audit;
        auto pipe = frame_cb_read_sender{
                        &sock,
                        ioc.get_executor(),
                        capy::mutable_buffer(rx.data(), rx.size())}
                  | ex::let_value([&](capy::results<std::size_t> r) noexcept {
                        assert(!std::get<0>(r));
                        transferred = std::get<1>(r);
                        return frame_cb_close_sender{&sock, &closes};
                    });

        auto out = corosio_exec::run_sender(ioc, std::move(pipe));
        assert(out.succeeded && !out.has_error());
        assert(transferred == 6);
        assert(std::string_view(rx.data(), 6) == "scoped");
        assert(closes == 1);
        assert(audit.allocations() == 0);
    }

    std::puts("[Suite 6] Race-safe inline stop & 0-alloc scope close sender: PASS");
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

