// P4286R0 Verification Suite
//
// Compiles and executes every C++ code block in P4286R0, verifying:
//   - Section 2: off-strand RAII destructor unwinding when rescheduling fails
//   - Section 4: work_node layout, Executor concept satisfaction, dispatch
//     symmetric transfer, post strong-exception guarantee, and RAII teardown
//
// Build (standalone C++20):
//   cl /std:c++20 /EHsc /W4 p4286r0-infallible-scheduling.cpp
//   g++ -std=c++20 -Wall -Wextra -Werror p4286r0-infallible-scheduling.cpp
//   clang++ -std=c++20 -Wall -Wextra -Werror p4286r0-infallible-scheduling.cpp

#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <cstdio>
#include <exception>
#include <stdexcept>
#include <type_traits>
#include <utility>

// ============================================================================
// Section 2: The Warning Six Days Later (strand_guard off-strand unwind)
// ============================================================================

namespace sec_2 {

inline int& active_tid() noexcept {
    static int tid = 1;
    return tid;
}

inline int current_tid() noexcept {
    return active_tid();
}

struct task {
    struct promise_type {
        std::exception_ptr ep;

        task get_return_object() noexcept {
            return task{
                std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_always final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { ep = std::current_exception(); }
    };

    std::coroutine_handle<promise_type> h{};

    explicit task(std::coroutine_handle<promise_type> ch) noexcept : h(ch) {}
    task(task&& o) noexcept : h(std::exchange(o.h, {})) {}
    ~task() {
        if (h)
            h.destroy();
    }
};

struct socket {
    std::coroutine_handle<> parked{};
    std::exception_ptr sched_err{};

    struct read_awaiter {
        socket* s;
        bool await_ready() const noexcept { return false; }
        void await_suspend(std::coroutine_handle<> h) noexcept {
            s->parked = h;
        }
        void await_resume() {
            if (s->sched_err)
                std::rethrow_exception(s->sched_err);
        }
    };

    read_awaiter async_read() noexcept { return {this}; }
};

// Verbatim code block from Section 2 of P4286R0:
struct strand_guard {
    int expected_tid;
    int* destroyed_tid;
    ~strand_guard() { *destroyed_tid = current_tid(); } // requires strand thread
};

task handle_session(socket& sock, int strand_tid, int* destroyed_tid) {
    strand_guard guard{strand_tid, destroyed_tid};
    co_await sock.async_read(); // suspends on strand; I/O completes on worker
    // rescheduling error delivered on worker unwinds ~strand_guard() off-strand
}

void verify() {
    constexpr int strand_tid = 1;
    constexpr int worker_tid = 2;

    // Case A: infallible reschedule resumes on strand_tid -> ~strand_guard() safe
    {
        int destroyed_tid = 0;
        socket sock;
        active_tid() = strand_tid;
        task t = handle_session(sock, strand_tid, &destroyed_tid);
        t.h.resume();
        assert(destroyed_tid == 0);

        // Reschedule succeeds back onto strand_tid before resuming:
        active_tid() = strand_tid;
        sock.parked.resume();
        assert(destroyed_tid == strand_tid);
        assert(!t.h.promise().ep);
    }

    // Case B: fallible reschedule ([exec.affine.on] p5 in P3552R3) fails on
    // worker_tid and delivers set_error inline -> ~strand_guard() runs off-strand
    {
        int destroyed_tid = 0;
        socket sock;
        active_tid() = strand_tid;
        task t = handle_session(sock, strand_tid, &destroyed_tid);
        t.h.resume();
        assert(destroyed_tid == 0);

        active_tid() = worker_tid;
        sock.sched_err = std::make_exception_ptr(
            std::runtime_error("schedule failed"));
        sock.parked.resume();

        assert(destroyed_tid == worker_tid);
        assert(destroyed_tid != strand_tid);
        assert(static_cast<bool>(t.h.promise().ep));
    }
}

} // namespace sec_2

// ============================================================================
// Section 4: Clearing the Way for Coroutine Executors in P4003R4
// ============================================================================

namespace sec_4 {

class execution_context {};

class work_item {
    struct work_node* node_ = nullptr;

public:
    work_item() = default;
    explicit work_item(struct work_node* n) noexcept : node_(n) {}
    work_item(work_item&& o) noexcept
        : node_(std::exchange(o.node_, nullptr)) {}
    work_item& operator=(work_item&& o) noexcept;
    ~work_item();

    explicit operator bool() const noexcept { return node_ != nullptr; }
    struct work_node* release() noexcept {
        return std::exchange(node_, nullptr);
    }
    void reset() noexcept;
};

class coro_chain : public work_item {
    std::coroutine_handle<> h_{};

public:
    coro_chain() = default;
    coro_chain(struct work_node* n, std::coroutine_handle<> h) noexcept
        : work_item(n), h_(h) {}

    std::coroutine_handle<> release_handle() noexcept {
        (void)this->release();
        return std::exchange(h_, {});
    }
};

// Verbatim code block from Section 4 of P4286R0:
struct work_node {
    void (*resume)(work_node*) = nullptr;
    void (*destroy)(work_node*) = nullptr;
    work_node* next = nullptr;
};

template<class E>
concept Executor =
    std::is_nothrow_copy_constructible_v<E> &&
    std::is_nothrow_move_constructible_v<E> &&
    requires(E const& ce, E const& ce2, coro_chain c, work_item w) {
        { ce == ce2 } noexcept -> std::convertible_to<bool>;
        { ce.context() } noexcept;
        requires std::is_lvalue_reference_v<decltype(ce.context())> &&
            std::derived_from<
                std::remove_reference_t<decltype(ce.context())>,
                execution_context>;
        { ce.on_work_started() } noexcept;
        { ce.on_work_finished() } noexcept;
        { ce.dispatch(std::move(c)) } -> std::same_as<std::coroutine_handle<>>;
        { ce.post(std::move(w)) };
    };

static_assert(std::is_standard_layout_v<work_node>);
static_assert(sizeof(work_node) == 3 * sizeof(void*));

inline work_item& work_item::operator=(work_item&& o) noexcept {
    if (this != &o) {
        reset();
        node_ = std::exchange(o.node_, nullptr);
    }
    return *this;
}

inline work_item::~work_item() {
    reset();
}

inline void work_item::reset() noexcept {
    if (auto* n = std::exchange(node_, nullptr))
        n->destroy(n);
}

struct loop_context : execution_context {
    work_node* head = nullptr;
    work_node* tail = nullptr;
    bool in_thread = false;
    bool reject_post = false;
    std::size_t work_count = 0;

    ~loop_context() {
        while (head) {
            auto* n = std::exchange(head, head->next);
            n->destroy(n);
        }
    }

    void run() noexcept {
        in_thread = true;
        while (head) {
            auto* n = std::exchange(head, head->next);
            if (!head)
                tail = nullptr;
            n->resume(n);
        }
        in_thread = false;
    }

    struct executor_type {
        loop_context* ctx;

        bool operator==(executor_type const&) const noexcept = default;
        loop_context& context() const noexcept { return *ctx; }
        void on_work_started() const noexcept { ++ctx->work_count; }
        void on_work_finished() const noexcept { --ctx->work_count; }

        std::coroutine_handle<> dispatch(coro_chain&& c) const {
            if (ctx->in_thread)
                return c.release_handle();
            post(std::move(c));
            return std::noop_coroutine();
        }

        void post(work_item&& w) const {
            if (ctx->reject_post)
                throw std::runtime_error("queue rejected submission");
            auto* n = w.release();
            n->next = nullptr;
            if (!ctx->tail)
                ctx->head = ctx->tail = n;
            else
                ctx->tail = ctx->tail->next = n;
        }
    };

    executor_type get_executor() noexcept { return {this}; }
};

static_assert(Executor<loop_context::executor_type>);

void verify() {
    struct counted_node : work_node {
        int resumed = 0;
        int destroyed = 0;
        counted_node() {
            this->resume = [](work_node* p) {
                ++static_cast<counted_node*>(p)->resumed;
            };
            this->destroy = [](work_node* p) {
                ++static_cast<counted_node*>(p)->destroyed;
            };
        }
    };

    // 1. Synchronous submission rejection throws and leaves w unmoved
    counted_node n1;
    {
        loop_context ctx;
        ctx.reject_post = true;
        work_item item{&n1};
        bool threw = false;
        try {
            ctx.get_executor().post(std::move(item));
        } catch (std::runtime_error const&) {
            threw = true;
        }
        assert(threw);
        assert(static_cast<bool>(item));
    }
    assert(n1.resumed == 0 && n1.destroyed == 1);

    // 2. Normal post + run() invokes resume() infallibly after acceptance
    counted_node n2;
    {
        loop_context ctx;
        ctx.get_executor().post(work_item{&n2});
        assert(n2.resumed == 0 && n2.destroyed == 0);
        ctx.run();
        assert(n2.resumed == 1 && n2.destroyed == 0);
    }

    // 3. dispatch() returns handle inline on-context, defers via post off-context
    counted_node n3;
    {
        loop_context ctx;
        auto ex = ctx.get_executor();
        auto h_off = ex.dispatch(coro_chain{&n3, std::noop_coroutine()});
        assert(h_off == std::noop_coroutine());
        ctx.run();
        assert(n3.resumed == 1);

        ctx.in_thread = true;
        counted_node n4;
        auto h_on = ex.dispatch(coro_chain{&n4, std::noop_coroutine()});
        assert(h_on == std::noop_coroutine());
        assert(n4.resumed == 0 && n4.destroyed == 0);
    }

    // 4. Context shutdown destroys unresumed queued items via work_node::destroy
    counted_node n5;
    {
        loop_context ctx;
        ctx.get_executor().post(work_item{&n5});
        assert(n5.destroyed == 0);
    }
    assert(n5.resumed == 0 && n5.destroyed == 1);
}

} // namespace sec_4

int main() {
    sec_2::verify();
    sec_4::verify();
    std::puts("P4286R0 verification suite: ALL TESTS PASSED.");
    return 0;
}
