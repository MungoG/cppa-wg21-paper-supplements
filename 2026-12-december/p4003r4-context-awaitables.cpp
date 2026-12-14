// P4003R4 Verification Suite: A Minimal Coroutine Execution Model
//
// Compiles and executes the C++ code examples in P4003R4 and the
// counting_scope sketch in P4172R2 against a self-contained adaptation of
// Boost.Capy (commit 4a56311), exercising success, error, cancellation, and
// shutdown paths.
//
// Build standalone (GCC, Clang, MSVC, or Compiler Explorer):
//   g++ -std=c++20 -pthread p4003r4-context-awaitables.cpp
//   cl /std:c++20 /EHsc p4003r4-context-awaitables.cpp
//
// Build against NVIDIA/stdexec:
//   g++ -std=c++23 -pthread -isystem <stdexec>/include p4003r4-context-awaitables.cpp

// The demo's self-checks are assertions; keep them in release builds too.
#ifdef NDEBUG
#undef NDEBUG
#endif

#include <version>

#include <atomic>
#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <exception>
#include <functional>
#include <limits>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <new>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <stop_token>
#include <system_error>
#include <tuple>
#include <type_traits>
#if defined(__cpp_rtti) && __cpp_rtti >= 199711L
#include <typeinfo>
#endif
#include <utility>
#include <variant>
#include <vector>

#if defined(_MSC_VER)
#define CAPY_DEMO_NOINLINE __declspec(noinline)
#else
#define CAPY_DEMO_NOINLINE __attribute__((noinline))
#endif

// The sender side uses `ex` for std::execution and `stdx` for the names
// C++26 puts directly in std (stop tokens, get_allocator, this_thread).
#if defined(__cpp_lib_senders)
#define CAPY_DEMO_SENDERS "std::execution"
#include <execution>

namespace capy {
namespace ex = std::execution;
namespace stdx = ::std;
} // namespace capy

#elif __has_include(<stdexec/execution.hpp>) && __cplusplus >= 202302L
#define CAPY_DEMO_SENDERS "stdexec"
#include <stdexec/execution.hpp>

// stdexec is one flat namespace
namespace capy::demo_std {
using namespace stdexec;
namespace this_thread {
using stdexec::sync_wait;
} // namespace this_thread
} // namespace capy::demo_std

namespace capy {
namespace ex = ::stdexec;
namespace stdx = demo_std;
} // namespace capy

#else
#define CAPY_DEMO_SENDERS "standalone subset"

// Minimal C++20 sender subset for compilers without std::execution or stdexec
namespace capy::demo_std {

struct forwarding_query_t
{
};

struct get_allocator_t : forwarding_query_t
{
    template<class Env>
        requires requires(Env const& e) {
            e.query(std::declval<get_allocator_t const&>());
        }
    constexpr auto operator()(Env const& e) const noexcept
    {
        return e.query(*this);
    }
};

inline constexpr get_allocator_t get_allocator{};

struct get_stop_token_t : forwarding_query_t
{
    template<class Env>
        requires requires(Env const& e) {
            e.query(std::declval<get_stop_token_t const&>());
        }
    constexpr auto operator()(Env const& e) const noexcept
    {
        return e.query(*this);
    }
};

inline constexpr get_stop_token_t get_stop_token{};

class never_stop_token
{
    struct callback
    {
        template<class F>
        explicit callback(never_stop_token, F&&) noexcept
        {
        }
    };

public:
    template<class>
    using callback_type = callback;

    static constexpr bool stop_requested() noexcept { return false; }
    static constexpr bool stop_possible() noexcept { return false; }
    bool operator==(never_stop_token const&) const noexcept = default;
};

template<class T, class CB>
using stop_callback_for_t = typename T::template callback_type<CB>;

template<class T>
concept stoppable_token = requires(T const& t) {
    { t.stop_requested() } noexcept -> std::same_as<bool>;
    { t.stop_possible() } noexcept -> std::same_as<bool>;
};

template<class T>
concept unstoppable_token =
    stoppable_token<T> && requires { requires (!T::stop_possible()); };

namespace execution {

struct sender_tag
{
};

struct receiver_tag
{
};

struct operation_state_tag
{
};

struct set_value_t
{
    template<class R, class... Vs>
    void operator()(R&& r, Vs&&... vs) const noexcept
    {
        std::forward<R>(r).set_value(std::forward<Vs>(vs)...);
    }
};

struct set_error_t
{
    template<class R, class E>
    void operator()(R&& r, E&& e) const noexcept
    {
        std::forward<R>(r).set_error(std::forward<E>(e));
    }
};

struct set_stopped_t
{
    template<class R>
    void operator()(R&& r) const noexcept
    {
        std::forward<R>(r).set_stopped();
    }
};

inline constexpr set_value_t set_value{};
inline constexpr set_error_t set_error{};
inline constexpr set_stopped_t set_stopped{};

template<class... Sigs>
struct completion_signatures
{
};

struct empty_env
{
};

struct get_env_t
{
    template<class T>
    constexpr auto operator()(T const& t) const noexcept
    {
        if constexpr (requires { t.get_env(); })
            return t.get_env();
        else
            return empty_env{};
    }
};

inline constexpr get_env_t get_env{};

struct get_scheduler_t : forwarding_query_t
{
    template<class Env>
        requires requires(Env const& e) {
            e.query(std::declval<get_scheduler_t const&>());
        }
    constexpr auto operator()(Env const& e) const noexcept
    {
        return e.query(*this);
    }
};

inline constexpr get_scheduler_t get_scheduler{};

template<class S>
concept sender =
    std::move_constructible<std::remove_cvref_t<S>> &&
    requires {
        typename std::remove_cvref_t<S>::sender_concept;
        requires std::derived_from<
            typename std::remove_cvref_t<S>::sender_concept,
            sender_tag>;
    };

struct connect_t
{
    template<sender S, class R>
    constexpr auto operator()(S&& s, R&& r) const
    {
        return std::forward<S>(s).connect(std::forward<R>(r));
    }
};

inline constexpr connect_t connect{};

struct start_t
{
    template<class Op>
    constexpr void operator()(Op& op) const noexcept
    {
        op.start();
    }
};

inline constexpr start_t start{};

struct schedule_t
{
    template<class Sch>
    constexpr auto operator()(Sch&& sch) const
    {
        return std::forward<Sch>(sch).schedule();
    }
};

inline constexpr schedule_t schedule{};

template<sender S, class F>
struct then_sender
{
    using sender_concept = sender_tag;

    template<class R>
    struct rcvr
    {
        using receiver_concept = receiver_tag;

        R out_;
        F fn_;

        auto get_env() const noexcept { return execution::get_env(out_); }

        template<class... Vs>
        void set_value(Vs&&... vs) && noexcept
        {
            try
            {
                using result_t = std::invoke_result_t<F, Vs...>;
                if constexpr (std::is_void_v<result_t>)
                {
                    std::invoke(std::move(fn_), std::forward<Vs>(vs)...);
                    execution::set_value(std::move(out_));
                }
                else
                {
                    execution::set_value(
                        std::move(out_),
                        std::invoke(std::move(fn_), std::forward<Vs>(vs)...));
                }
            }
            catch (...)
            {
                execution::set_error(std::move(out_), std::current_exception());
            }
        }

        template<class E>
        void set_error(E&& e) && noexcept
        {
            execution::set_error(std::move(out_), std::forward<E>(e));
        }

        void set_stopped() && noexcept
        {
            execution::set_stopped(std::move(out_));
        }
    };

    S sndr_;
    F fn_;

    template<class R>
    auto connect(R r) &&
    {
        return execution::connect(
            std::move(sndr_), rcvr<R>{std::move(r), std::move(fn_)});
    }
};

template<sender S, class F>
auto then(S&& s, F&& f)
{
    return then_sender<std::decay_t<S>, std::decay_t<F>>{
        std::forward<S>(s), std::forward<F>(f)};
}

struct mini_loop
{
    struct task_base
    {
        void (*run)(task_base*) noexcept;
        task_base* next = nullptr;
    };

    struct scheduler
    {
        struct sched_sender
        {
            using sender_concept = sender_tag;

            template<class R>
            class op : task_base
            {
                mini_loop* loop_;
                R rcvr_;

                static void invoke(task_base* b) noexcept
                {
                    auto* self = static_cast<op*>(b);
                    execution::set_value(std::move(self->rcvr_));
                }

            public:
                using operation_state_concept = operation_state_tag;

                op(mini_loop* l, R r)
                    : task_base{&invoke, nullptr}
                    , loop_(l)
                    , rcvr_(std::move(r))
                {
                }

                op(op&&) = delete;

                void start() noexcept { loop_->push(this); }
            };

            mini_loop* loop;

            template<class R>
            op<R> connect(R r) const
            {
                return op<R>(loop, std::move(r));
            }
        };

        mini_loop* loop;

        bool operator==(scheduler const&) const noexcept = default;

        sched_sender schedule() const noexcept { return {loop}; }
    };

    task_base* head = nullptr;
    task_base* tail = nullptr;

    void push(task_base* t) noexcept
    {
        t->next = nullptr;
        if (tail)
            tail->next = t;
        else
            head = t;
        tail = t;
    }

    void drain() noexcept
    {
        while (head)
        {
            auto* t = head;
            head = head->next;
            if (!head)
                tail = nullptr;
            t->run(t);
        }
    }

    scheduler get_scheduler() noexcept { return {this}; }
};

} // namespace execution

namespace this_thread {

// Supports only senders whose value completion carries no values
template<execution::sender S>
std::optional<std::tuple<>> sync_wait(S&& s)
{
    struct state_t
    {
        execution::mini_loop loop;
        std::exception_ptr ep;
        bool stopped = false;
        std::optional<std::tuple<>> done;
    } st;

    struct env_t
    {
        execution::mini_loop* loop;

        auto query(execution::get_scheduler_t const&) const noexcept
        {
            return loop->get_scheduler();
        }
    };

    struct rcvr_t
    {
        // Unused by this subset, which never checks receiver concepts
        using receiver_concept [[maybe_unused]] = execution::receiver_tag;

        state_t* st;

        env_t get_env() const noexcept { return {&st->loop}; }
        void set_value() && noexcept { st->done.emplace(); }

        void set_error(std::error_code ec) && noexcept
        {
            st->ep = std::make_exception_ptr(std::system_error(ec));
        }

        void set_error(std::exception_ptr ep) && noexcept
        {
            st->ep = std::move(ep);
        }

        void set_stopped() && noexcept { st->stopped = true; }
    };

    auto op = execution::connect(std::forward<S>(s), rcvr_t{&st});
    execution::start(op);
    st.loop.drain();
    assert(st.done || st.ep || st.stopped);
    if (st.ep)
        std::rethrow_exception(st.ep);
    return st.done;
}

} // namespace this_thread

} // namespace capy::demo_std

namespace capy {
namespace ex = demo_std::execution;
namespace stdx = demo_std;
} // namespace capy

#endif

namespace capy {

class execution_context;
class executor_ref;
class chain_state;
class coro_chain;

namespace detail {

// An inlined thread_local address may be cached in a coroutine frame across
// a suspension, then used after the coroutine resumes on another thread.
CAPY_DEMO_NOINLINE
inline std::pmr::memory_resource*& current_frame_allocator_ref() noexcept
{
    static thread_local std::pmr::memory_resource* mr = nullptr;
    return mr;
}

} // namespace detail

inline std::pmr::memory_resource*
get_current_frame_allocator() noexcept
{
    return detail::current_frame_allocator_ref();
}

inline void
set_current_frame_allocator(std::pmr::memory_resource* mr) noexcept
{
    detail::current_frame_allocator_ref() = mr;
}

inline void
safe_resume(std::coroutine_handle<> h) noexcept
{
    auto* saved = get_current_frame_allocator();
    h.resume();
    set_current_frame_allocator(saved);
}

namespace detail {

class frame_allocator_scope
{
    std::pmr::memory_resource* saved_;

public:
    ~frame_allocator_scope() { set_current_frame_allocator(saved_); }

    explicit frame_allocator_scope(std::pmr::memory_resource* mr) noexcept
        : saved_(get_current_frame_allocator())
    {
        set_current_frame_allocator(mr);
    }

    frame_allocator_scope(frame_allocator_scope const&) = delete;
    frame_allocator_scope& operator=(frame_allocator_scope const&) = delete;
};

} // namespace detail

// Coroutine-free work hierarchy: work_node, work_item, work_queue

struct work_node
{
    void (*resume)(work_node*) = nullptr;
    void (*destroy)(work_node*) = nullptr;
    work_node* next = nullptr;
};

static_assert(std::is_standard_layout_v<work_node>);
static_assert(sizeof(work_node) == 3 * sizeof(void*));

class [[nodiscard]] work_item
{
protected:
    work_node* node_ = nullptr;

    friend class work_queue;

public:
    ~work_item() { reset(); }

    work_item() = default;

    explicit work_item(work_node* node) noexcept
        : node_(node)
    {
        assert(!node || (node->resume && node->destroy));
    }

    work_item(work_item&& other) noexcept
        : node_(std::exchange(other.node_, nullptr))
    {
    }

    work_item& operator=(work_item&& other) noexcept
    {
        if (this != &other)
        {
            work_item old(std::move(*this));
            node_ = std::exchange(other.node_, nullptr);
        }
        return *this;
    }

    work_item(work_item const&) = delete;
    work_item& operator=(work_item const&) = delete;

    explicit operator bool() const noexcept { return node_ != nullptr; }

    void reset() noexcept
    {
        if (auto* n = std::exchange(node_, nullptr))
            n->destroy(n);
    }

    void resume()
    {
        assert(node_);
        auto* n = std::exchange(node_, nullptr);
        n->resume(n);
    }

    void operator()() { resume(); }

    work_node* target() const noexcept { return node_; }

    [[nodiscard]] work_node* release() noexcept
    {
        return std::exchange(node_, nullptr);
    }
};

class work_queue
{
    work_node* head_ = nullptr;
    work_node* tail_ = nullptr;

    void push_node(work_node* n) noexcept
    {
        if (!n)
            return;
        n->next = nullptr;
        if (tail_)
            tail_->next = n;
        else
            head_ = n;
        tail_ = n;
    }

public:
    ~work_queue() { clear(); }

    work_queue() = default;

    work_queue(work_queue&& other) noexcept
        : head_(std::exchange(other.head_, nullptr))
        , tail_(std::exchange(other.tail_, nullptr))
    {
    }

    work_queue& operator=(work_queue&& other) noexcept
    {
        if (this != &other)
        {
            work_queue old(std::move(*this));
            head_ = std::exchange(other.head_, nullptr);
            tail_ = std::exchange(other.tail_, nullptr);
        }
        return *this;
    }

    work_queue(work_queue const&) = delete;
    work_queue& operator=(work_queue const&) = delete;

    bool empty() const noexcept { return head_ == nullptr; }

    void push(work_item&& w) noexcept { push_node(w.release()); }
    void push(work_node* node) noexcept { push_node(node); }

    void push_front(work_item&& w) noexcept
    {
        auto* n = w.release();
        if (!n)
            return;
        n->next = head_;
        head_ = n;
        if (!tail_)
            tail_ = n;
    }

    work_item pop() noexcept
    {
        if (!head_)
            return {};
        auto* n = head_;
        head_ = n->next;
        n->next = nullptr;
        if (!head_)
            tail_ = nullptr;
        return work_item{n};
    }

    void splice(work_queue&& other) noexcept { splice(other); }

    void splice(work_queue& other) noexcept
    {
        if (this == &other || !other.head_)
            return;
        if (tail_)
            tail_->next = other.head_;
        else
            head_ = other.head_;
        tail_ = other.tail_;
        other.head_ = nullptr;
        other.tail_ = nullptr;
    }

    void clear() noexcept
    {
        auto* h = std::exchange(head_, nullptr);
        tail_ = nullptr;
        while (h)
        {
            auto* n = h;
            h = n->next;
            n->next = nullptr;
            work_item{n}.reset();
        }
    }
};

// Opaque callback continuation: frame_cb_target, frame_cb (P4126R2)

class frame_cb;

namespace detail {

// Template specialization avoids GCC -fsanitize=undefined constant-folding
// rejections on != nullptr with internal-linkage function template arguments.
template<void (*Fn)(frame_cb*)>
inline constexpr bool is_nonnull_resume_v = true;

template<>
inline constexpr bool is_nonnull_resume_v<nullptr> = false;

template<void (*Fn)(frame_cb*) noexcept>
inline constexpr bool is_nonnull_destroy_v = true;

template<>
inline constexpr bool is_nonnull_destroy_v<nullptr> = false;

} // namespace detail

template<void (*Resume)(frame_cb*), void (*Destroy)(frame_cb*) noexcept>
    requires (detail::is_nonnull_resume_v<Resume> &&
              detail::is_nonnull_destroy_v<Destroy>)
struct frame_cb_target
{
};

class frame_cb
{
#if defined(__clang__) && (defined(__i386__) || defined(_M_IX86))
    using coro_fn_t = void (__attribute__((fastcall)) *)(frame_cb*);

    // Clang on 32-bit x86 lowers coroutine frame slots with fastcall.
    template<void (*Fn)(frame_cb*)>
    static void __attribute__((fastcall)) abi_thunk(frame_cb* p)
    {
        Fn(p);
    }

    template<void (*Fn)(frame_cb*) noexcept>
    static void __attribute__((fastcall)) abi_thunk_noexcept(frame_cb* p) noexcept
    {
        Fn(p);
    }
#else
    using coro_fn_t = void (*)(frame_cb*);
#endif

    coro_fn_t resume_;
    coro_fn_t destroy_;

protected:
    ~frame_cb() = default;

public:
    template<void (*Resume)(frame_cb*), void (*Destroy)(frame_cb*) noexcept>
    explicit constexpr frame_cb(
        frame_cb_target<Resume, Destroy> target) noexcept
#if defined(__clang__) && (defined(__i386__) || defined(_M_IX86))
        : resume_(&abi_thunk<Resume>)
        , destroy_(&abi_thunk_noexcept<Destroy>)
#else
        : resume_(Resume)
        , destroy_(Destroy)
#endif
    {
        (void)target;
        (void)resume_;
        (void)destroy_;
        static_assert(
            detail::is_nonnull_resume_v<Resume> &&
                detail::is_nonnull_destroy_v<Destroy>,
            "frame_cb callbacks must be non-null");
    }

    frame_cb(frame_cb const&) = delete;
    frame_cb& operator=(frame_cb const&) = delete;

    [[nodiscard]] std::coroutine_handle<> handle() noexcept
    {
        void* p = this;
#if defined(__clang__)
        // Prevent Clang alias analysis from assuming p cannot be a coroutine frame.
        __asm__("" : "+r"(p));
#endif
        return std::coroutine_handle<>::from_address(p);
    }
};

static_assert(sizeof(frame_cb) == 2 * sizeof(void*));
static_assert(std::is_standard_layout_v<frame_cb>);
static_assert(!std::is_copy_constructible_v<frame_cb>);
static_assert(!std::is_move_constructible_v<frame_cb>);
static_assert(!std::is_destructible_v<frame_cb>);

// coro_chain - RAII handle for suspended coroutine chains

class [[nodiscard]] coro_chain : public work_item
{
    friend class chain_state;

    explicit coro_chain(chain_state* state) noexcept;
    chain_state* state() const noexcept;

public:
    ~coro_chain() = default;

    coro_chain() = default;

    coro_chain(coro_chain&& other) noexcept
        : work_item(std::move(other))
    {
    }

    coro_chain& operator=(coro_chain&& other) noexcept
    {
        work_item::operator=(std::move(other));
        return *this;
    }

    coro_chain(coro_chain const&) = delete;
    coro_chain& operator=(coro_chain const&) = delete;

    void resume();
    void operator()() { resume(); }
    void post();
    [[nodiscard]] std::coroutine_handle<> dispatch();
    [[nodiscard]] std::coroutine_handle<> release_handle() noexcept;
    [[nodiscard]] std::coroutine_handle<> handle() const noexcept;
    [[nodiscard]] void* release_address() noexcept;
    static coro_chain from_address(void* addr) noexcept;
};

// Executor concept, executor_ref, & execution_context

namespace detail {

#if defined(__cpp_rtti) && __cpp_rtti >= 199711L
using type_info = std::type_info;

template<typename T>
inline constexpr type_info const& type_id() noexcept
{
    return typeid(T);
}
#else
class type_info
{
    void const* id_;

    constexpr explicit type_info(void const* id) noexcept
        : id_(id)
    {
    }

    template<typename T>
    friend struct type_id_impl;

public:
    constexpr bool operator==(type_info const& rhs) const noexcept
    {
        return id_ == rhs.id_;
    }

    constexpr bool operator!=(type_info const& rhs) const noexcept
    {
        return id_ != rhs.id_;
    }
};

template<typename T>
struct type_id_impl
{
    inline static constexpr char tag{};
    inline static constexpr type_info value{&tag};
};

template<typename T>
inline constexpr type_info const& type_id() noexcept
{
    return type_id_impl<std::remove_cv_t<T>>::value;
}
#endif

struct executor_vtable;

} // namespace detail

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

class executor_ref
{
    void const* ex_ = nullptr;
    detail::executor_vtable const* vt_ = nullptr;

public:
    executor_ref() = default;
    executor_ref(executor_ref const&) = default;
    executor_ref& operator=(executor_ref const&) = default;

    template<class Ex>
        requires (!std::same_as<std::decay_t<Ex>, executor_ref>)
    executor_ref(Ex const& ex) noexcept;

    explicit operator bool() const noexcept;
    execution_context& context() const noexcept;
    void on_work_started() const noexcept;
    void on_work_finished() const noexcept;
    std::coroutine_handle<> dispatch(coro_chain&& c) const;
    void post(work_item&& w) const;
    bool operator==(executor_ref const& other) const noexcept;

    template<class E> E const* target() const noexcept;
};

namespace detail {

struct executor_vtable
{
    execution_context& (*context)(void const*) noexcept;
    void (*on_work_started)(void const*) noexcept;
    void (*on_work_finished)(void const*) noexcept;
    void (*post)(void const*, work_item&&);
    std::coroutine_handle<> (*dispatch)(void const*, coro_chain&&);
    bool (*equals)(void const*, void const*) noexcept;
    detail::type_info const* type_id;
};

template<class Ex>
inline constexpr executor_vtable vtable_for = {
    [](void const* p) noexcept -> execution_context& {
        return static_cast<Ex const*>(p)->context();
    },
    [](void const* p) noexcept {
        static_cast<Ex const*>(p)->on_work_started();
    },
    [](void const* p) noexcept {
        static_cast<Ex const*>(p)->on_work_finished();
    },
    [](void const* p, work_item&& w) {
        static_cast<Ex const*>(p)->post(std::move(w));
    },
    [](void const* p, coro_chain&& c) -> std::coroutine_handle<> {
        return static_cast<Ex const*>(p)->dispatch(std::move(c));
    },
    [](void const* a, void const* b) noexcept -> bool {
        return *static_cast<Ex const*>(a) == *static_cast<Ex const*>(b);
    },
    &detail::type_id<Ex>()
};

} // namespace detail

template<class Ex>
    requires (!std::same_as<std::decay_t<Ex>, executor_ref>)
inline executor_ref::executor_ref(Ex const& ex) noexcept
    : ex_(&ex)
    , vt_(&detail::vtable_for<Ex>)
{
}

inline executor_ref::operator bool() const noexcept { return ex_ != nullptr; }

inline execution_context& executor_ref::context() const noexcept
{
    return vt_->context(ex_);
}

inline void executor_ref::on_work_started() const noexcept
{
    vt_->on_work_started(ex_);
}

inline void executor_ref::on_work_finished() const noexcept
{
    vt_->on_work_finished(ex_);
}

inline std::coroutine_handle<> executor_ref::dispatch(coro_chain&& c) const
{
    assert(vt_ && vt_->dispatch);
    return vt_->dispatch(ex_, std::move(c));
}

inline void executor_ref::post(work_item&& w) const
{
    vt_->post(ex_, std::move(w));
}

inline bool executor_ref::operator==(executor_ref const& other) const noexcept
{
    if (ex_ == other.ex_)
        return true;
    if (vt_ == other.vt_)
        return vt_->equals(ex_, other.ex_);
    if (!vt_ || !other.vt_)
        return false;
    if (*vt_->type_id != *other.vt_->type_id)
        return false;
    return vt_->equals(ex_, other.ex_);
}

template<class E>
E const* executor_ref::target() const noexcept
{
    if (vt_ && *vt_->type_id == detail::type_id<E>())
        return static_cast<E const*>(ex_);
    return nullptr;
}

class execution_context
{
    struct service_entry;

    mutable std::mutex mutex_;
    std::pmr::memory_resource* frame_alloc_ = nullptr;
    std::vector<service_entry> services_;
    std::atomic<bool> shutdown_{false};

public:
    class service
    {
    public:
        virtual ~service() = default;
    protected:
        service() = default;
        virtual void shutdown() = 0;

    private:
        friend class execution_context;
    };

    execution_context(execution_context const&) = delete;
    execution_context& operator=(execution_context const&) = delete;
    ~execution_context();
    execution_context();

    template<class T> T& use_service();
    template<class T, class... Args>
    T& make_service(Args&&... args);

    std::pmr::memory_resource* get_frame_allocator() const noexcept;
    void set_frame_allocator(std::pmr::memory_resource* mr) noexcept;
    bool is_shutdown() const noexcept;

protected:
    void shutdown() noexcept;
    void destroy() noexcept;

private:
    service* find(detail::type_info const& key) const noexcept;
    service& add(
        detail::type_info const& key,
        std::unique_ptr<service> sp,
        bool must_be_new);
};

template<class X>
concept ExecutionContext =
    std::derived_from<X, execution_context> &&
    requires(X& x) {
        typename X::executor_type;
        requires Executor<typename X::executor_type>;
        { x.get_executor() } noexcept -> std::same_as<typename X::executor_type>;
    };

static_assert(Executor<executor_ref>);

struct execution_context::service_entry
{
    detail::type_info const* key = nullptr;
    std::unique_ptr<service> ptr;
};

inline execution_context::execution_context() = default;

inline execution_context::~execution_context()
{
    shutdown();
    destroy();
}

inline std::pmr::memory_resource*
execution_context::get_frame_allocator() const noexcept
{
    return frame_alloc_;
}

inline void
execution_context::set_frame_allocator(std::pmr::memory_resource* mr) noexcept
{
    frame_alloc_ = mr;
}

inline bool execution_context::is_shutdown() const noexcept
{
    return shutdown_.load(std::memory_order_acquire);
}

inline void execution_context::shutdown() noexcept
{
    std::size_t n = 0;
    {
        std::lock_guard<std::mutex> lk(mutex_);
        if (shutdown_.exchange(true, std::memory_order_acq_rel))
            return;
        n = services_.size();
    }
    // Unlocked, so a shutdown() may use other services. Entries are only
    // appended, and any added from here on shut down as they are created.
    while (n-- > 0)
    {
        service* p = nullptr;
        {
            std::lock_guard<std::mutex> lk(mutex_);
            p = services_[n].ptr.get();
        }
        p->shutdown();
    }
}

inline void execution_context::destroy() noexcept
{
    // One at a time and unlocked, so a destructor can still find the
    // services not yet destroyed.
    for (;;)
    {
        std::unique_ptr<service> p;
        {
            std::lock_guard<std::mutex> lk(mutex_);
            if (services_.empty())
                return;
            p = std::move(services_.back().ptr);
            services_.pop_back();
        }
    }
}

inline execution_context::service*
execution_context::find(detail::type_info const& key) const noexcept
{
    for (auto& e : services_)
        if (*e.key == key)
            return e.ptr.get();
    return nullptr;
}

inline execution_context::service&
execution_context::add(
    detail::type_info const& key,
    std::unique_ptr<service> sp,
    bool must_be_new)
{
    std::unique_lock<std::mutex> lk(mutex_);
    if (auto* p = find(key))
    {
        lk.unlock();
        // The loser may already run work its constructor started, which
        // the service contract stops in shutdown(), not the destructor.
        sp->shutdown();
        sp.reset();
        if (must_be_new)
            throw std::invalid_argument("service already exists");
        return *p;
    }
    services_.reserve(services_.size() + 1);
    services_.push_back(service_entry{&key, std::move(sp)});
    service& s = *services_.back().ptr;
    if (shutdown_.load(std::memory_order_acquire))
    {
        lk.unlock();
        // Created after the context shut down: it starts shut down too
        s.shutdown();
    }
    return s;
}

template<class T>
T& execution_context::use_service()
{
    static_assert(std::is_base_of_v<service, T>, "T must derive from service");
    {
        std::lock_guard<std::mutex> lk(mutex_);
        if (auto* p = find(detail::type_id<T>()))
            return static_cast<T&>(*p);
    }
    // Constructed unlocked, so T's constructor may use other services
    return static_cast<T&>(
        add(detail::type_id<T>(), std::make_unique<T>(*this), false));
}

template<class T, class... Args>
T& execution_context::make_service(Args&&... args)
{
    static_assert(std::is_base_of_v<service, T>, "T must derive from service");
    {
        std::lock_guard<std::mutex> lk(mutex_);
        if (find(detail::type_id<T>()))
            throw std::invalid_argument("service already exists");
    }
    return static_cast<T&>(add(
        detail::type_id<T>(),
        std::make_unique<T>(*this, std::forward<Args>(args)...),
        true));
}

// chain_state & coro_chain inline methods

class chain_state : public work_node
{
    friend class coro_chain;

    std::coroutine_handle<> leaf_;
    std::coroutine_handle<> root_;
    executor_ref ex_;
    std::pmr::memory_resource* alloc_ = nullptr;
    std::atomic<bool> unwinding_{false};

    static void do_resume(work_node* p)
    {
        static_cast<chain_state*>(p)->resume();
    }

    static void do_destroy(work_node* p) noexcept
    {
        static_cast<chain_state*>(p)->abandon();
    }

public:
    chain_state() noexcept
        : work_node{&do_resume, &do_destroy, nullptr}
    {
    }

    chain_state(chain_state const&) = delete;
    chain_state& operator=(chain_state const&) = delete;

    void bind(
        std::coroutine_handle<> root,
        executor_ref ex,
        std::pmr::memory_resource* alloc = nullptr) noexcept
    {
        root_ = root;
        leaf_ = root;
        ex_ = ex;
        alloc_ = alloc;
    }

    [[nodiscard]] coro_chain bind_and_park(
        std::coroutine_handle<> root,
        std::coroutine_handle<> leaf,
        executor_ref ex,
        std::pmr::memory_resource* alloc = nullptr) noexcept
    {
        root_ = root;
        leaf_ = leaf;
        ex_ = ex;
        alloc_ = alloc;
        return coro_chain{this};
    }

    void set_leaf(
        std::coroutine_handle<> leaf,
        std::pmr::memory_resource* alloc = nullptr) noexcept
    {
        leaf_ = leaf;
        alloc_ = alloc;
    }

    std::coroutine_handle<> handle() const noexcept { return leaf_; }

    bool abandoned() const noexcept
    {
        return unwinding_.load(std::memory_order_acquire);
    }

    void resume()
    {
        auto*& slot = detail::current_frame_allocator_ref();
        auto* const saved = slot;
        if (saved != alloc_)
            slot = alloc_;
        // Explicit try/catch rather than a local RAII guard: MSVC /O2
        // treats __builtin_coro_resume as non-throwing and omits unwind
        // tables for automatic destructors around leaf_.resume().
        try
        {
            leaf_.resume();
        }
        catch (...)
        {
            slot = saved;
            throw;
        }
        slot = saved;
    }

    void post(coro_chain&& c)
    {
        assert(static_cast<bool>(ex_));
        auto ex = ex_;
        ex.post(std::move(c));
    }

    std::coroutine_handle<> dispatch(coro_chain&& c)
    {
        assert(static_cast<bool>(ex_));
        auto ex = ex_;
        return ex.dispatch(std::move(c));
    }

    CAPY_DEMO_NOINLINE void abandon() noexcept
    {
        if (!unwinding_.exchange(true, std::memory_order_acq_rel) &&
            ex_ && !ex_.context().is_shutdown())
        {
            leaf_ = root_;
            alloc_ = nullptr;
            auto ex = ex_;
            coro_chain c{this};
            // If post throws, terminate without first unwinding c here,
            // on the wrong thread, through a recursive abandon().
            struct guard
            {
                coro_chain* p;

                ~guard()
                {
                    if (p)
                        std::ignore = p->release();
                }
            } g{&c};
            ex.post(std::move(c));
            g.p = nullptr;
        }
        else if (root_)
        {
            std::exchange(root_, nullptr).destroy();
        }
    }
};

inline coro_chain::coro_chain(chain_state* state) noexcept
    : work_item(static_cast<work_node*>(state))
{
}

inline chain_state* coro_chain::state() const noexcept
{
    return static_cast<chain_state*>(node_);
}

inline void coro_chain::resume()
{
    assert(node_);
    static_cast<chain_state*>(std::exchange(node_, nullptr))->resume();
}

inline void coro_chain::post()
{
    assert(node_);
    state()->post(std::move(*this));
}

inline std::coroutine_handle<> coro_chain::dispatch()
{
    assert(node_);
    return state()->dispatch(std::move(*this));
}

inline std::coroutine_handle<> coro_chain::release_handle() noexcept
{
    if (auto* n = std::exchange(node_, nullptr))
        return static_cast<chain_state*>(n)->handle();
    return {};
}

inline std::coroutine_handle<> coro_chain::handle() const noexcept
{
    return node_ ? state()->handle() : std::coroutine_handle<>{};
}

inline void* coro_chain::release_address() noexcept
{
    return static_cast<chain_state*>(std::exchange(node_, nullptr));
}

inline coro_chain coro_chain::from_address(void* addr) noexcept
{
    return coro_chain{static_cast<chain_state*>(addr)};
}

// await_context - execution environment

struct await_context
{
    executor_ref executor;
    std::stop_token stop_token;
    std::pmr::memory_resource* frame_allocator = nullptr;
    chain_state* chain = nullptr;

    coro_chain park(std::coroutine_handle<> h) const noexcept;
    bool is_unwinding() const noexcept;
};

inline coro_chain await_context::park(std::coroutine_handle<> h) const noexcept
{
    assert(chain);
    chain->set_leaf(h, frame_allocator);
    return coro_chain::from_address(chain);
}

inline bool await_context::is_unwinding() const noexcept
{
    return chain && chain->abandoned();
}

// this_coro tags

namespace this_coro {

struct environment_tag
{
};

struct executor_tag
{
};

struct stop_token_tag
{
};

struct frame_allocator_tag
{
};

inline constexpr environment_tag environment{};
inline constexpr executor_tag executor{};
inline constexpr stop_token_tag stop_token{};
inline constexpr frame_allocator_tag frame_allocator{};

} // namespace this_coro

// ContextAwaitable & ContextRunnable concepts

template<typename T>
concept AwaitSuspendResult =
    std::same_as<T, void> ||
    std::same_as<T, bool> ||
    std::same_as<T, std::coroutine_handle<>> ||
    requires(T h) {
        requires std::same_as<T, std::coroutine_handle<
            std::remove_reference_t<decltype(h.promise())>>>;
    };

template<typename A>
concept ContextAwaitable =
    std::is_object_v<A> &&
    std::move_constructible<A> &&
    requires(A a, std::coroutine_handle<> h, await_context const* env) {
        { a.await_ready() } -> std::same_as<bool>;
        { a.await_suspend(h, env) } -> AwaitSuspendResult;
        a.await_resume();
    };

template<typename T>
concept ContextRunnable =
    ContextAwaitable<T> &&
    requires { typename T::promise_type; } &&
    requires(T& t, T const& ct,
             typename T::promise_type const& cp,
             typename T::promise_type& p) {
        { ct.handle() } noexcept
            -> std::same_as<std::coroutine_handle<typename T::promise_type>>;
        { cp.exception() } noexcept -> std::same_as<std::exception_ptr>;
        { t.release() } noexcept;
        { p.set_continuation(std::coroutine_handle<>{}) } noexcept;
        { p.set_environment(static_cast<await_context const*>(nullptr)) } noexcept;
    } &&
    (std::is_void_v<decltype(std::declval<T&>().await_resume())> ||
     requires(typename T::promise_type& p) {
         p.result();
     });

// context_awaitable_promise_base, root_promise_base & root_work_base

namespace detail {

inline constexpr std::size_t frame_alignment =
#ifdef __STDCPP_DEFAULT_NEW_ALIGNMENT__
    __STDCPP_DEFAULT_NEW_ALIGNMENT__ > alignof(std::max_align_t)
        ? __STDCPP_DEFAULT_NEW_ALIGNMENT__
        : alignof(std::max_align_t);
#else
    alignof(std::max_align_t);
#endif

template<ContextAwaitable A, class P>
struct context_awaiter
{
    A a_;
    P* p_;

    bool await_ready() noexcept
    {
        return a_.await_ready();
    }

    template<class Promise>
    auto await_suspend(std::coroutine_handle<Promise> h) noexcept
    {
        return a_.await_suspend(h, p_->environment());
    }

    decltype(auto) await_resume()
    {
        set_current_frame_allocator(p_->environment()->frame_allocator);
        return a_.await_resume();
    }
};

template<class Decayed, class PromiseBase>
struct root_awaiter
{
    context_awaiter<Decayed, PromiseBase> inner_;
    PromiseBase* p_;

    bool await_ready() noexcept
    {
        return inner_.await_ready();
    }

    template<class Promise>
    auto await_suspend(std::coroutine_handle<Promise> h) noexcept
    {
        return inner_.await_suspend(h);
    }

    auto await_resume()
    {
        using R = decltype(inner_.await_resume());
        bool const unwinding = p_->chain_unwound();
        if constexpr (std::is_void_v<R>)
        {
            if (unwinding)
            {
                set_current_frame_allocator(
                    p_->environment()->frame_allocator);
                return false;
            }
            inner_.await_resume();
            return true;
        }
        else if constexpr (std::is_lvalue_reference_v<R>)
        {
            using Ref = std::reference_wrapper<std::remove_reference_t<R>>;
            if (unwinding)
            {
                set_current_frame_allocator(
                    p_->environment()->frame_allocator);
                return std::optional<Ref>();
            }
            return std::optional<Ref>(inner_.await_resume());
        }
        else
        {
            using V = std::remove_cvref_t<R>;
            if (unwinding)
            {
                set_current_frame_allocator(
                    p_->environment()->frame_allocator);
                return std::optional<V>();
            }
            return std::optional<V>(inner_.await_resume());
        }
    }
};

template<typename Awaitable>
std::coroutine_handle<> call_await_suspend(
    Awaitable* a,
    std::coroutine_handle<> h,
    await_context const* env)
{
    using R = decltype(a->await_suspend(h, env));
    if constexpr (std::is_void_v<R>)
    {
        a->await_suspend(h, env);
        return std::noop_coroutine();
    }
    else if constexpr (std::is_same_v<R, bool>)
    {
        if (a->await_suspend(h, env))
            return std::noop_coroutine();
        return h;
    }
    else
    {
        return a->await_suspend(h, env);
    }
}

} // namespace detail

template<typename Derived>
class context_awaitable_promise_base
{
    await_context const* env_ = nullptr;
    mutable std::coroutine_handle<> cont_{std::noop_coroutine()};

public:
    static void* operator new(std::size_t size)
    {
        if (size > (std::numeric_limits<std::size_t>::max)() -
                sizeof(std::pmr::memory_resource*))
            throw std::bad_alloc();
        auto* mr = get_current_frame_allocator();
        if (!mr)
            mr = std::pmr::get_default_resource();
        auto total = size + sizeof(std::pmr::memory_resource*);
        void* raw = mr->allocate(total, detail::frame_alignment);
        std::memcpy(static_cast<char*>(raw) + size, &mr, sizeof(mr));
        return raw;
    }

    static void operator delete(void* ptr, std::size_t size) noexcept
    {
        if (!ptr)
            return;
        std::pmr::memory_resource* mr;
        std::memcpy(&mr, static_cast<char*>(ptr) + size, sizeof(mr));
        auto total = size + sizeof(std::pmr::memory_resource*);
        mr->deallocate(ptr, total, detail::frame_alignment);
    }

    void set_continuation(std::coroutine_handle<> cont) noexcept
    {
        cont_ = cont;
    }

    std::coroutine_handle<> continuation() const noexcept
    {
        return std::exchange(cont_, std::noop_coroutine());
    }

    void set_environment(await_context const* env) noexcept { env_ = env; }

    await_context const* environment() const noexcept
    {
        assert(env_);
        return env_;
    }

    template<typename A>
    decltype(auto) transform_awaitable(A&& a)
    {
        if constexpr (ContextAwaitable<std::decay_t<A>>)
            return detail::context_awaiter<
                std::decay_t<A>, context_awaitable_promise_base>{
                    std::forward<A>(a), this};
        else
            return std::forward<A>(a);
    }

    template<typename T>
    decltype(auto) await_transform(T&& t)
    {
        using Tag = std::decay_t<T>;
        if constexpr (std::is_same_v<Tag, this_coro::environment_tag>)
        {
            assert(env_);
            struct awaiter
            {
                await_context const* env_;
                bool await_ready() const noexcept { return true; }
                void await_suspend(std::coroutine_handle<>) const noexcept {}
                await_context const* await_resume() const noexcept
                {
                    return env_;
                }
            };
            return awaiter{env_};
        }
        else if constexpr (std::is_same_v<Tag, this_coro::executor_tag>)
        {
            assert(env_);
            struct awaiter
            {
                executor_ref executor_;
                bool await_ready() const noexcept { return true; }
                void await_suspend(std::coroutine_handle<>) const noexcept {}
                executor_ref await_resume() const noexcept
                {
                    return executor_;
                }
            };
            return awaiter{env_->executor};
        }
        else if constexpr (std::is_same_v<Tag, this_coro::stop_token_tag>)
        {
            assert(env_);
            struct awaiter
            {
                std::stop_token token_;
                bool await_ready() const noexcept { return true; }
                void await_suspend(std::coroutine_handle<>) const noexcept {}
                std::stop_token await_resume() const noexcept
                {
                    return token_;
                }
            };
            return awaiter{env_->stop_token};
        }
        else if constexpr (std::is_same_v<Tag, this_coro::frame_allocator_tag>)
        {
            assert(env_);
            struct awaiter
            {
                std::pmr::memory_resource* frame_allocator_;
                bool await_ready() const noexcept { return true; }
                void await_suspend(std::coroutine_handle<>) const noexcept {}
                std::pmr::memory_resource* await_resume() const noexcept
                {
                    return frame_allocator_;
                }
            };
            return awaiter{env_->frame_allocator};
        }
        else
        {
            return static_cast<Derived*>(this)->transform_awaitable(
                std::forward<T>(t));
        }
    }
};

template<typename Derived>
class root_promise_base : public context_awaitable_promise_base<Derived>
{
protected:
    chain_state chain_;
    await_context env_;

public:
    void bind_chain(
        std::coroutine_handle<Derived> self,
        executor_ref ex,
        std::stop_token st = {},
        std::pmr::memory_resource* alloc = nullptr) noexcept
    {
        env_ = await_context{ex, std::move(st), alloc, &chain_};
        chain_.bind(self, env_.executor, alloc);
        this->set_environment(&env_);
    }

    bool chain_unwound() const noexcept { return chain_.abandoned(); }
    chain_state& state() noexcept { return chain_; }

    template<typename A>
    decltype(auto) transform_awaitable(A&& a)
    {
        using Decayed = std::decay_t<A>;
        if constexpr (ContextAwaitable<Decayed>)
        {
            return detail::root_awaiter<Decayed, root_promise_base>{
                detail::context_awaiter<Decayed, root_promise_base>{
                    std::forward<A>(a), this},
                this};
        }
        else
        {
            return std::forward<A>(a);
        }
    }
};

template<typename Derived>
class root_work_base : private frame_cb
{
    static void do_resume(frame_cb* p)
    {
        auto* self = static_cast<Derived*>(static_cast<root_work_base*>(p));
        if (self->chain_.abandoned())
            self->on_abandon();
        else
            self->on_resume();
    }

    static void do_destroy(frame_cb* p) noexcept
    {
        static_cast<Derived*>(static_cast<root_work_base*>(p))->on_abandon();
    }

protected:
    chain_state chain_;
    await_context env_;

public:
    root_work_base() noexcept
        : frame_cb(frame_cb_target<&do_resume, &do_destroy>{})
    {
    }

    root_work_base(root_work_base const&) = delete;
    root_work_base& operator=(root_work_base const&) = delete;

    std::coroutine_handle<> bind_chain(
        executor_ref ex,
        std::stop_token st = {},
        std::pmr::memory_resource* alloc = nullptr) noexcept
    {
        env_ = await_context{ex, std::move(st), alloc, &chain_};
        auto h = this->handle();
        chain_.bind(h, env_.executor, alloc);
        return h;
    }

    bool chain_unwound() const noexcept { return chain_.abandoned(); }
};

// task<T> - lazy coroutine task satisfying ContextRunnable

namespace detail {

template<typename T>
struct task_return_base
{
    std::optional<T> result_;

    template<typename U = T>
        requires std::convertible_to<U, T> && std::constructible_from<T, U>
    void return_value(U&& value) noexcept(std::is_nothrow_constructible_v<T, U>)
    {
        result_.emplace(std::forward<U>(value));
    }

    T&& result() noexcept
    {
        assert(result_.has_value());
        return std::move(*result_);
    }
};

template<>
struct task_return_base<void>
{
    void return_void() noexcept {}
};

} // namespace detail

// Simplified from Capy's task: omits lent-frame checks, the symmetric-transfer
// compiler workaround, and [[nodiscard]] on await_resume() for results<...>.
template<typename T = void>
class [[nodiscard]] task
{
    static_assert(
        (!std::is_const_v<T> && !std::is_volatile_v<T>) &&
            (std::is_void_v<T> || std::is_object_v<T>),
        "task<T> requires void or a cv-unqualified object type");

public:
    class promise_type
        : public context_awaitable_promise_base<promise_type>
        , public detail::task_return_base<T>
    {
        friend task;

        std::exception_ptr ep_;

    public:
        std::exception_ptr exception() const noexcept { return ep_; }

        task get_return_object() noexcept
        {
            return task{std::coroutine_handle<promise_type>::from_promise(*this)};
        }

        auto initial_suspend() noexcept
        {
            struct awaiter
            {
                promise_type* p_;
                bool await_ready() const noexcept { return false; }
                void await_suspend(std::coroutine_handle<>) const noexcept {}
                void await_resume() const noexcept
                {
                    set_current_frame_allocator(p_->environment()->frame_allocator);
                }
            };
            return awaiter{this};
        }

        auto final_suspend() noexcept
        {
            struct awaiter
            {
                promise_type* p_;
                bool await_ready() const noexcept { return false; }
                std::coroutine_handle<> await_suspend(
                    std::coroutine_handle<>) const noexcept
                {
                    return p_->continuation();
                }
                void await_resume() const noexcept {}
            };
            return awaiter{this};
        }

        void unhandled_exception() noexcept { ep_ = std::current_exception(); }

        template<class Awaitable>
        auto transform_awaitable(Awaitable&& a)
        {
            using A = std::decay_t<Awaitable>;
            static_assert(ContextAwaitable<A>, "task requires a ContextAwaitable");
            return detail::context_awaiter<A, promise_type>{
                std::forward<Awaitable>(a), this};
        }
    };

private:
    std::coroutine_handle<promise_type> h_;

    explicit task(std::coroutine_handle<promise_type> h) noexcept
        : h_(h)
    {
    }

public:
    ~task()
    {
        if (h_)
            h_.destroy();
    }

    task(task const&) = delete;
    task& operator=(task const&) = delete;

    task(task&& other) noexcept
        : h_(std::exchange(other.h_, nullptr))
    {
    }

    task& operator=(task&& other) noexcept
    {
        if (this != &other)
        {
            auto const next = std::exchange(other.h_, nullptr);
            if (h_)
                h_.destroy();
            h_ = next;
        }
        return *this;
    }

    bool await_ready() const noexcept { return false; }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> cont,
        await_context const* env) noexcept
    {
        assert(h_ && !h_.done());
        h_.promise().set_continuation(cont);
        h_.promise().set_environment(env);
        return h_;
    }

    auto await_resume()
    {
        assert(h_);
        if (h_.promise().ep_)
            std::rethrow_exception(h_.promise().ep_);
        if constexpr (!std::is_void_v<T>)
            return h_.promise().result();
    }

    std::coroutine_handle<promise_type> handle() const noexcept { return h_; }
    void release() noexcept { h_ = nullptr; }
};

static_assert(ContextAwaitable<task<int>>);
static_assert(ContextRunnable<task<int>>);
static_assert(ContextAwaitable<task<>>);
static_assert(ContextRunnable<task<>>);

// inline_executor - trivial synchronous executor for demo

class inline_executor;

struct inline_context : execution_context
{
    using executor_type = inline_executor;

    inline_executor get_executor() noexcept;
    void stop() noexcept { shutdown(); }
};

class inline_executor
{
    inline_context* ctx_ = nullptr;

public:
    explicit inline_executor(inline_context& ctx) noexcept
        : ctx_(&ctx)
    {
    }

    execution_context& context() const noexcept { return *ctx_; }
    void on_work_started() const noexcept {}
    void on_work_finished() const noexcept {}

    std::coroutine_handle<> dispatch(coro_chain&& c) const
    {
        if (ctx_->is_shutdown())
        {
            c.reset();
            return std::noop_coroutine();
        }
        return c.release_handle();
    }

    void post(work_item&& w) const
    {
        if (ctx_->is_shutdown())
        {
            w.reset();
            return;
        }
        w.resume();
    }

    bool operator==(inline_executor const& other) const noexcept
    {
        return ctx_ == other.ctx_;
    }
};

inline inline_executor inline_context::get_executor() noexcept
{
    return inline_executor{*this};
}

static_assert(Executor<inline_executor>);
static_assert(ExecutionContext<inline_context>);

// queue_context - deferred executor; run() drains on the calling thread

class queue_executor;

class queue_context : public execution_context
{
    friend queue_executor;

    work_queue queue_;

public:
    using executor_type = queue_executor;

    ~queue_context()
    {
        stop();
        destroy();
    }

    queue_executor get_executor() noexcept;

    void run()
    {
        while (auto w = queue_.pop())
            w.resume();
    }

    // Unwinds whatever is still queued; posts made while it does so are
    // refused because the context is already shut down.
    void stop() noexcept
    {
        shutdown();
        queue_.clear();
    }
};

class queue_executor
{
    queue_context* ctx_ = nullptr;

public:
    explicit queue_executor(queue_context& ctx) noexcept
        : ctx_(&ctx)
    {
    }

    execution_context& context() const noexcept { return *ctx_; }
    void on_work_started() const noexcept {}
    void on_work_finished() const noexcept {}

    std::coroutine_handle<> dispatch(coro_chain&& c) const
    {
        post(std::move(c));
        return std::noop_coroutine();
    }

    void post(work_item&& w) const
    {
        if (ctx_->is_shutdown())
            w.reset();
        else
            ctx_->queue_.push(std::move(w));
    }

    bool operator==(queue_executor const& other) const noexcept
    {
        return ctx_ == other.ctx_;
    }
};

inline queue_executor queue_context::get_executor() noexcept
{
    return queue_executor{*this};
}

static_assert(Executor<queue_executor>);
static_assert(ExecutionContext<queue_context>);

// Demo helper, not part of Capy: the task must complete synchronously,
// as it does on inline_executor.
template<Executor Ex, ContextRunnable Task>
auto run_sync(Ex ex, std::stop_token token, Task t)
{
    using R = decltype(t.await_resume());

    struct runner : root_work_base<runner>
    {
        Ex ex_;
        Task task_;
        bool done_ = false;
        bool abandoned_ = false;

        runner(Ex e, Task t_in) noexcept
            : ex_(std::move(e))
            , task_(std::move(t_in))
        {
        }

        void start(std::stop_token st)
        {
            auto* alloc = ex_.context().get_frame_allocator();
            auto root_h = this->bind_chain(
                executor_ref(ex_), std::move(st), alloc);
            auto h = task_.handle();
            h.promise().set_continuation(root_h);
            h.promise().set_environment(&this->env_);
            safe_resume(h);
        }

        void on_resume() noexcept { done_ = true; }

        void on_abandon() noexcept
        {
            abandoned_ = true;
            Task dead(std::move(task_));
        }
    } r(std::move(ex), std::move(t));

    r.start(std::move(token));
    assert(r.done_ || r.abandoned_);
    if (r.abandoned_)
        throw std::runtime_error("run_sync: task abandoned");
    if (auto ep = r.task_.handle().promise().exception())
        std::rethrow_exception(ep);
    if constexpr (!std::is_void_v<R>)
        return r.task_.handle().promise().result();
}

template<Executor Ex, ContextRunnable Task>
auto run_sync(Ex ex, Task t)
{
    return run_sync(std::move(ex), std::stop_token{}, std::move(t));
}

// results<Ts...>, run_async, & run

template<class... Ts>
using results = std::tuple<std::error_code, Ts...>;

template<typename A>
using awaitable_result_t =
    decltype(std::declval<std::decay_t<A>&>().await_resume());

namespace detail {

struct default_async_handler
{
    template<class... Args>
    void operator()(Args&&...) const noexcept {}

    void operator()(std::exception_ptr ep) const
    {
        if (ep)
            std::rethrow_exception(ep);
    }
};

template<class H1, class H2>
struct async_handler_pair
{
    static_assert(
        std::is_nothrow_move_constructible_v<H1> &&
            std::is_nothrow_move_constructible_v<H2>,
        "run_async handlers must be nothrow move constructible");

    H1 h1_;
    H2 h2_;

    template<class T>
    void operator()(T&& v) { h1_(std::forward<T>(v)); }
    void operator()() { h1_(); }
    void operator()(std::exception_ptr ep) { h2_(ep); }
};

template<class Ex, class Handlers>
struct run_async_op : frame_cb
{
    using invoke_fn = void (*)(void*, Handlers&);

    Ex ex_;
    Handlers handlers_;
    std::pmr::memory_resource* mr_;
    await_context env_;
    invoke_fn invoke_ = nullptr;
    void* task_promise_ = nullptr;
    std::coroutine_handle<> task_h_;
    chain_state chain_;

    run_async_op(
        Ex ex,
        Handlers h,
        std::pmr::memory_resource* mr) noexcept
        : frame_cb(frame_cb_target<&do_resume, &do_destroy>{})
        , ex_(std::move(ex))
        , handlers_(std::move(h))
        , mr_(mr ? mr : std::pmr::get_default_resource())
    {
        ex_.on_work_started();
    }

    static run_async_op* create(
        Ex ex,
        Handlers h,
        std::pmr::memory_resource* mr)
    {
        auto* res = mr ? mr : std::pmr::get_default_resource();
        void* raw = res->allocate(sizeof(run_async_op), frame_alignment);
        return ::new (raw) run_async_op(std::move(ex), std::move(h), res);
    }

    static void destroy_and_deallocate(run_async_op* op) noexcept
    {
        Ex ex(std::move(op->ex_));
        auto* mr = op->mr_;
        op->~run_async_op();
        mr->deallocate(op, sizeof(run_async_op), frame_alignment);
        ex.on_work_finished();
    }

    static void do_resume(frame_cb* p)
    {
        auto* op = static_cast<run_async_op*>(p);
        struct guard_t
        {
            run_async_op* op;
            ~guard_t() noexcept
            {
                if (op->task_h_)
                    std::exchange(op->task_h_, nullptr).destroy();
                destroy_and_deallocate(op);
            }
        };
        try
        {
            guard_t g{op};
            if (!op->chain_.abandoned())
            {
                set_current_frame_allocator(nullptr);
                op->invoke_(op->task_promise_, op->handlers_);
            }
        }
        catch (...)
        {
            std::terminate();
        }
    }

    static void do_destroy(frame_cb* p) noexcept
    {
        auto* op = static_cast<run_async_op*>(p);
        if (op->task_h_)
            std::exchange(op->task_h_, nullptr).destroy();
        destroy_and_deallocate(op);
    }

    template<ContextRunnable Task>
    static void invoke_impl(void* p, Handlers& h)
    {
        using R = decltype(std::declval<Task&>().await_resume());
        auto& prom = *static_cast<typename Task::promise_type*>(p);
        if (prom.exception())
            h(prom.exception());
        else if constexpr (std::is_void_v<R>)
            h();
        else
            h(std::move(prom.result()));
    }
};

} // namespace detail

template<Executor Ex, class Handlers>
class [[nodiscard]] run_async_wrapper
{
    using op_type = detail::run_async_op<Ex, Handlers>;
    op_type* op_;
    std::stop_token st_;
    std::pmr::memory_resource* saved_tls_;

public:
    ~run_async_wrapper()
    {
        // No task was started: destroy the unstarted frame with the op
        if (op_)
        {
            if (op_->task_h_)
                std::exchange(op_->task_h_, nullptr).destroy();
            op_type::destroy_and_deallocate(op_);
        }
        set_current_frame_allocator(saved_tls_);
    }

    run_async_wrapper(
        Ex ex,
        std::stop_token st,
        Handlers h,
        std::pmr::memory_resource* mr)
        : op_(op_type::create(std::move(ex), std::move(h), mr))
        , st_(std::move(st))
        , saved_tls_(get_current_frame_allocator())
    {
        set_current_frame_allocator(op_->mr_);
    }

    run_async_wrapper(run_async_wrapper const&) = delete;
    run_async_wrapper(run_async_wrapper&&) = delete;
    run_async_wrapper& operator=(run_async_wrapper const&) = delete;
    run_async_wrapper& operator=(run_async_wrapper&&) = delete;

    template<ContextRunnable Task>
    void operator()(Task t) &&
    {
        auto task_h = t.handle();
        auto& prom = task_h.promise();
        t.release();

        auto* op = op_;
        auto op_h = op->handle();
        op->invoke_ = &op_type::template invoke_impl<Task>;
        op->task_promise_ = &prom;
        op->task_h_ = task_h;

        prom.set_continuation(op_h);
        op->env_ = await_context{op->ex_, st_, op->mr_, &op->chain_};
        prom.set_environment(&op->env_);

        auto chain = op->chain_.bind_and_park(
            op_h, task_h, op->ex_, op->mr_);
        std::coroutine_handle<> next;
        try
        {
            next = op->ex_.dispatch(std::move(chain));
        }
        catch (...)
        {
            // The destructor destroys the op and the unstarted task
            (void)chain.release_handle();
            throw;
        }
        op_ = nullptr;
        next.resume();
    }
};

template<Executor Ex>
[[nodiscard]] auto run_async(Ex ex)
{
    auto* mr = ex.context().get_frame_allocator();
    return run_async_wrapper<Ex, detail::default_async_handler>(
        std::move(ex), {}, detail::default_async_handler{}, mr);
}

template<Executor Ex, class H1, class H2>
[[nodiscard]] auto run_async(Ex ex, H1 h1, H2 h2)
{
    auto* mr = ex.context().get_frame_allocator();
    using pair_t = detail::async_handler_pair<H1, H2>;
    return run_async_wrapper<Ex, pair_t>(
        std::move(ex), {}, pair_t{std::move(h1), std::move(h2)}, mr);
}

namespace detail {

template<ContextRunnable Task, class ExOpt>
struct run_awaitable
{
    struct return_bridge : root_work_base<return_bridge>
    {
        using root_work_base<return_bridge>::env_;
        coro_chain caller_chain_;
        executor_ref caller_ex_;
        Task* inner_ptr_ = nullptr;
        bool holds_work_ = false;

        // A parent unwound instead of resumed never reaches await_resume
        ~return_bridge() { release_work(); }

        void release_work() noexcept
        {
            if (std::exchange(holds_work_, false))
                caller_ex_.on_work_finished();
        }

        void on_resume() noexcept
        {
            auto ex = caller_ex_;
            ex.post(std::move(caller_chain_));
        }

        void on_abandon() noexcept
        {
            if (inner_ptr_ && inner_ptr_->handle())
            {
                auto h = inner_ptr_->handle();
                inner_ptr_->release();
                h.destroy();
            }
            caller_chain_.reset();
        }
    };

    std::conditional_t<std::is_void_v<ExOpt>, int, ExOpt> ex_opt_;
    std::optional<std::stop_token> st_opt_;
    std::pmr::memory_resource* mr_ = nullptr;
    await_context env_;
    std::unique_ptr<return_bridge> bridge_;
    Task inner_; // Last: destroyed first, while env_ is still valid

    bool await_ready() const noexcept { return inner_.await_ready(); }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> cont,
        await_context const* caller_env)
    {
        auto h = inner_.handle();
        auto& p = h.promise();

        std::stop_token st = st_opt_ ? *st_opt_ : caller_env->stop_token;
        auto* mr = mr_ ? mr_ : caller_env->frame_allocator;

        if constexpr (!std::is_void_v<ExOpt>)
        {
            bridge_ = std::make_unique<return_bridge>();
            auto& b = *bridge_;
            b.caller_ex_ = caller_env->executor;
            b.caller_chain_ = caller_env->park(cont);
            b.inner_ptr_ = &inner_;
            // Released once the parent resumes or is unwound. Not on the
            // post back: the parent's chain may own the executor object
            // and can be gone by the time post returns.
            b.caller_ex_.on_work_started();
            b.holds_work_ = true;
            auto root_h = b.bind_chain(executor_ref(ex_opt_), st, mr);
            p.set_continuation(root_h);
            p.set_environment(&b.env_);
            auto c = b.env_.park(h);
            try
            {
                ex_opt_.post(std::move(c));
            }
            catch (...)
            {
                // Hand ownership back before rethrowing. Through
                // context_awaiter, whose await_suspend is noexcept, the
                // exception then terminates.
                (void)c.release_handle();
                (void)b.caller_chain_.release_handle();
                bridge_.reset();
                throw;
            }
            return std::noop_coroutine();
        }
        else
        {
            env_ = await_context{
                caller_env->executor, st, mr, caller_env->chain};
            p.set_continuation(cont);
            p.set_environment(&env_);
            if (mr_)
                set_current_frame_allocator(mr);
            return h;
        }
    }

    decltype(auto) await_resume()
    {
        if (bridge_)
            bridge_->release_work();
        return inner_.await_resume();
    }
};

template<class ExOpt>
class [[nodiscard]] run_wrapper
{
    ExOpt ex_;
    std::optional<std::stop_token> st_;
    std::pmr::memory_resource* mr_ = nullptr;
    std::pmr::memory_resource* saved_tls_ = nullptr;
    bool active_tls_ = false;

public:
    ~run_wrapper()
    {
        if (active_tls_)
            set_current_frame_allocator(saved_tls_);
    }

    run_wrapper(
        ExOpt ex,
        std::optional<std::stop_token> st,
        std::pmr::memory_resource* mr) noexcept
        : ex_(std::move(ex))
        , st_(std::move(st))
        , mr_(mr)
    {
        if (mr_)
        {
            saved_tls_ = get_current_frame_allocator();
            active_tls_ = true;
            set_current_frame_allocator(mr_);
        }
    }

    run_wrapper(run_wrapper const&) = delete;
    run_wrapper(run_wrapper&&) = delete;
    run_wrapper& operator=(run_wrapper const&) = delete;
    run_wrapper& operator=(run_wrapper&&) = delete;

    template<ContextRunnable Task>
    [[nodiscard]] auto operator()(Task t) &&
    {
        if (active_tls_)
        {
            set_current_frame_allocator(saved_tls_);
            active_tls_ = false;
        }
        return run_awaitable<Task, ExOpt>{
            std::move(ex_),
            std::move(st_),
            mr_,
            {},
            nullptr,
            std::move(t)};
    }
};

template<>
class [[nodiscard]] run_wrapper<void>
{
    std::optional<std::stop_token> st_;
    std::pmr::memory_resource* mr_ = nullptr;
    std::pmr::memory_resource* saved_tls_ = nullptr;
    bool active_tls_ = false;

public:
    ~run_wrapper()
    {
        if (active_tls_)
            set_current_frame_allocator(saved_tls_);
    }

    run_wrapper(
        std::optional<std::stop_token> st,
        std::pmr::memory_resource* mr) noexcept
        : st_(std::move(st))
        , mr_(mr)
    {
        if (mr_)
        {
            saved_tls_ = get_current_frame_allocator();
            active_tls_ = true;
            set_current_frame_allocator(mr_);
        }
    }

    run_wrapper(run_wrapper const&) = delete;
    run_wrapper(run_wrapper&&) = delete;
    run_wrapper& operator=(run_wrapper const&) = delete;
    run_wrapper& operator=(run_wrapper&&) = delete;

    template<ContextRunnable Task>
    [[nodiscard]] auto operator()(Task t) &&
    {
        if (active_tls_)
        {
            set_current_frame_allocator(saved_tls_);
            active_tls_ = false;
        }
        return run_awaitable<Task, void>{
            0,
            std::move(st_),
            mr_,
            {},
            nullptr,
            std::move(t)};
    }
};

} // namespace detail

template<Executor Ex>
[[nodiscard]] auto run(Ex ex)
{
    return detail::run_wrapper<Ex>{std::move(ex), std::nullopt, nullptr};
}

[[nodiscard]] inline auto run(std::stop_token st)
{
    return detail::run_wrapper<void>{std::move(st), nullptr};
}

[[nodiscard]] inline auto run(std::pmr::memory_resource* mr)
{
    return detail::run_wrapper<void>{std::nullopt, mr};
}

[[nodiscard]] inline auto run(std::pmr::memory_resource& mr)
{
    return detail::run_wrapper<void>{std::nullopt, &mr};
}

template<Executor Ex>
[[nodiscard]] auto run(
    Ex ex,
    std::stop_token st,
    std::pmr::memory_resource* mr)
{
    return detail::run_wrapper<Ex>{std::move(ex), std::move(st), mr};
}

template<Executor Ex>
[[nodiscard]] auto run(
    Ex ex,
    std::stop_token st,
    std::pmr::memory_resource& mr)
{
    return detail::run_wrapper<Ex>{std::move(ex), std::move(st), &mr};
}

// Demo: ContextAwaitable + work_queue + root_work_base

struct immediate_value
{
    int value_;

    bool await_ready() const noexcept { return true; }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<>, await_context const*)
    {
        return std::noop_coroutine();
    }

    int await_resume() const noexcept { return value_; }
};

static_assert(ContextAwaitable<immediate_value>);

task<int> compute(int x)
{
    auto env = co_await this_coro::environment;
    std::printf("  compute(%d): has executor=%s, stop_possible=%s\n",
        x,
        env->executor ? "yes" : "no",
        env->stop_token.stop_possible() ? "yes" : "no");

    int v = co_await immediate_value{x * 10};
    co_return v + 1;
}

task<int> parent_task()
{
    auto ex = co_await this_coro::executor;
    auto alloc = co_await this_coro::frame_allocator;
    std::printf("parent_task: has executor=%s, custom_alloc=%s\n",
        ex ? "yes" : "no",
        alloc ? "yes" : "no");

    int a = co_await compute(3);
    int b = co_await compute(7);
    co_return a + b;
}

task<> void_task()
{
    auto token = co_await this_coro::stop_token;
    std::printf("void_task: stop_requested=%s\n",
        token.stop_requested() ? "yes" : "no");
    co_return;
}

// A plain callback work_node; work_queue runs it the same way as a coro_chain
struct callback_node : work_node
{
    int id;

    static void do_resume(work_node* p)
    {
        std::printf("callback_node(%d): resumed from work_queue\n",
            static_cast<callback_node*>(p)->id);
    }

    static void do_destroy(work_node*) noexcept {}

    explicit callback_node(int i) noexcept
        : work_node{&do_resume, &do_destroy, nullptr}
        , id(i)
    {
    }
};

// A custom root coroutine: root_promise_base turns an abandoned child into
// an empty optional (or false) instead of resuming past it.
class root_coro
{
public:
    struct promise_type : root_promise_base<promise_type>
    {
        root_coro get_return_object() noexcept
        {
            return root_coro{
                std::coroutine_handle<promise_type>::from_promise(*this)};
        }

        std::suspend_always initial_suspend() noexcept { return {}; }
        std::suspend_always final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::terminate(); }
    };

private:
    std::coroutine_handle<promise_type> h_;

    explicit root_coro(std::coroutine_handle<promise_type> h) noexcept
        : h_(h)
    {
    }

public:
    ~root_coro()
    {
        if (h_)
            h_.destroy();
    }

    root_coro(root_coro const&) = delete;
    root_coro& operator=(root_coro const&) = delete;

    bool start(executor_ref ex)
    {
        h_.promise().bind_chain(h_, ex);
        safe_resume(h_);
        return h_.done();
    }
};

root_coro root_demo(int& out)
{
    std::optional<int> v = co_await compute(4);
    bool completed = co_await void_task();
    out = v && completed ? *v : -1;
}

struct default_bridge_error
{
    [[noreturn]] void operator()(std::exception_ptr) const noexcept
    {
        std::terminate();
    }
};

struct default_bridge_abandon
{
    void operator()() const noexcept {}
};

// Non-coroutine root awaiting a ContextAwaitable via root_work_base
// (zero trampoline frame)
template<Executor Ex, ContextAwaitable Aw, class Callback,
         class ErrorCallback = default_bridge_error,
         class AbandonCallback = default_bridge_abandon>
class callback_bridge
    : public root_work_base<
        callback_bridge<Ex, Aw, Callback, ErrorCallback, AbandonCallback>>
{
    friend root_work_base<callback_bridge>;

    Ex ex_;
    std::optional<Aw> aw_;
    Callback cb_;
    ErrorCallback err_cb_;
    AbandonCallback abandon_cb_;

    void on_resume() noexcept
    {
        using R = decltype(aw_->await_resume());
        // The callbacks may start coroutines, whose frames must not come
        // from the awaited segment's allocator.
        detail::frame_allocator_scope tls(nullptr);
        if constexpr (std::is_void_v<R>)
        {
            try
            {
                aw_->await_resume();
            }
            catch (...)
            {
                fail(std::current_exception());
                return;
            }
            aw_.reset();
            cb_();
        }
        else
        {
            std::optional<std::remove_cvref_t<R>> v;
            try
            {
                v.emplace(aw_->await_resume());
            }
            catch (...)
            {
                fail(std::current_exception());
                return;
            }
            aw_.reset();
            cb_(std::move(*v));
        }
    }

    void fail(std::exception_ptr ep) noexcept
    {
        aw_.reset();
        err_cb_(std::move(ep));
    }

    void on_abandon() noexcept
    {
        detail::frame_allocator_scope tls(nullptr);
        aw_.reset();
        abandon_cb_();
    }

public:
    callback_bridge(
        Ex ex,
        Aw aw,
        Callback cb,
        ErrorCallback err_cb = {},
        AbandonCallback abandon_cb = {})
        : ex_(std::move(ex))
        , aw_(std::move(aw))
        , cb_(std::move(cb))
        , err_cb_(std::move(err_cb))
        , abandon_cb_(std::move(abandon_cb))
    {
    }

    void start()
    {
        auto* alloc = ex_.context().get_frame_allocator();
        auto h = this->bind_chain(executor_ref(ex_), {}, alloc);
        if (aw_->await_ready())
        {
            on_resume();
            return;
        }
        auto next = detail::call_await_suspend(&*aw_, h, &this->env_);
        if (next != std::noop_coroutine())
            safe_resume(next);
    }
};

// Dynamic structured concurrency scope built directly on root_work_base &
// coro_chain
class counting_scope
{
    std::atomic<std::size_t> count_{1}; // 1 token held for join()
    std::atomic<bool> spawned_{false};
    std::atomic<bool> has_ep_{false};
    std::atomic<bool> lost_{false};
    std::exception_ptr ep_;
    std::stop_source stop_;
    coro_chain joiner_;

    template<Executor Ex, ContextRunnable Task>
    struct branch final : root_work_base<branch<Ex, Task>>
    {
        counting_scope* scope_;
        std::pmr::memory_resource* mr_;
        Ex ex_;
        Task task_;

        branch(counting_scope* s, std::pmr::memory_resource* mr, Ex ex, Task t)
            : scope_(s), mr_(mr), ex_(std::move(ex)), task_(std::move(t)) {}

        void start()
        {
            Ex local_ex = ex_;
            executor_ref ex_ref(ex_);
            auto root_h = this->bind_chain(
                ex_ref, scope_->stop_.get_token(), mr_);
            auto task_h = task_.handle();
            task_h.promise().set_continuation(root_h);
            task_h.promise().set_environment(&this->env_);
            coro_chain c = this->env_.park(task_h);
            try
            {
                local_ex.post(std::move(c));
            }
            catch (...)
            {
                auto* s = scope_;
                auto* mr = mr_;
                std::ignore = c.release();
                {
                    Task dead(std::move(task_));
                }
                std::pmr::polymorphic_allocator<>(mr).delete_object(this);
                s->count_.fetch_sub(1, std::memory_order_relaxed);
                throw;
            }
        }

        void on_resume() noexcept
        {
            if (auto e = task_.handle().promise().exception())
                scope_->on_exception(e);
            finish(false);
        }

        void on_abandon() noexcept
        {
            {
                // unwinds c -> b -> a while chain_ and env_ are live
                Task dead(std::move(task_));
            }
            finish(true);
        }

        void finish(bool abandoned) noexcept
        {
            auto* s = scope_;
            auto* mr = mr_;
            std::pmr::polymorphic_allocator<>(mr).delete_object(this);
            s->on_branch_done(abandoned);
        }
    };

    void on_exception(std::exception_ptr e) noexcept
    {
        if (!has_ep_.exchange(true, std::memory_order_acq_rel))
            ep_ = std::move(e);
        stop_.request_stop();
    }

    void on_branch_done(bool abandoned) noexcept
    {
        if (abandoned)
            lost_.store(true, std::memory_order_relaxed);
        if (count_.fetch_sub(1, std::memory_order_acq_rel) == 1)
        {
            auto j = std::move(joiner_);
            if (lost_.load(std::memory_order_relaxed))
                j.reset(); // unwind awaiting join() caller from its root
            else
                j.post();  // resume awaiting join() caller on its executor
        }
    }

public:
    ~counting_scope()
    {
        if ((spawned_.load(std::memory_order_acquire) &&
             count_.load(std::memory_order_acquire) != 0) || joiner_)
            std::terminate(); // unjoined work or join() still parked
    }

    void request_stop() noexcept { stop_.request_stop(); }

    template<Executor Ex, ContextRunnable Task>
    void spawn(Ex ex, Task t)
    {
        auto* mr = get_current_frame_allocator();
        if (!mr)
            mr = std::pmr::get_default_resource();
        auto* b = std::pmr::polymorphic_allocator<>(mr)
            .new_object<branch<Ex, Task>>(
                this, mr, std::move(ex), std::move(t));
        count_.fetch_add(1, std::memory_order_relaxed);
        b->start();
        spawned_.store(true, std::memory_order_release);
    }

    auto join() noexcept
    {
        struct awaiter
        {
            counting_scope* s_;
            bool await_ready() const noexcept { return false; }
            std::coroutine_handle<> await_suspend(
                std::coroutine_handle<> h, await_context const* env) noexcept
            {
                assert(env);
                s_->joiner_ = env->park(h);
                if (s_->count_.fetch_sub(1, std::memory_order_acq_rel) == 1)
                {
                    auto j = std::move(s_->joiner_);
                    if (s_->lost_.load(std::memory_order_relaxed))
                    {
                        j.reset();
                        return std::noop_coroutine();
                    }
                    return j.release_handle();
                }
                return std::noop_coroutine();
            }
            void await_resume()
            {
                if (s_->ep_)
                    std::rethrow_exception(s_->ep_);
            }
        };
        return awaiter{this};
    }
};

task<int> scope_demo(inline_executor ex)
{
    std::atomic<int> sum{0};
    counting_scope scope;
    scope.spawn(ex, [](std::atomic<int>& total, int v) -> task<> {
        total.fetch_add(co_await compute(v), std::memory_order_relaxed);
    }(sum, 2));
    scope.spawn(ex, [](std::atomic<int>& total, int v) -> task<> {
        total.fetch_add(co_await compute(v), std::memory_order_relaxed);
    }(sum, 4));
    co_await scope.join();
    co_return sum.load(std::memory_order_relaxed);
}

// Range when_all & when_any (Section 5)

template<class R>
auto when_all(R&& awaitables)
{
    using Elem = std::ranges::range_value_t<R>;
    using Res = awaitable_result_t<Elem>;
    using Payload = std::tuple_element_t<1, Res>;

    return [](std::vector<Elem> items) -> task<results<std::vector<Payload>>>
    {
        auto ex = co_await this_coro::executor;
        auto parent = co_await this_coro::stop_token;
        std::vector<Payload> out(items.size());
        std::error_code first_ec;
        std::atomic<bool> has_ec{false};
        counting_scope scope;
        std::stop_callback fwd(parent, [&scope] { scope.request_stop(); });

        for (std::size_t i = 0; i < items.size(); ++i)
        {
            scope.spawn(ex, [](
                Elem item,
                Payload* slot,
                std::error_code* ec_out,
                std::atomic<bool>* has_err,
                counting_scope* sc) -> task<>
            {
                auto [ec, val] = co_await std::move(item);
                *slot = std::move(val);
                if (ec && !has_err->exchange(true, std::memory_order_acq_rel))
                {
                    *ec_out = ec;
                    sc->request_stop();
                }
            }(std::move(items[i]), &out[i], &first_ec, &has_ec, &scope));
        }
        co_await scope.join();
        co_return results<std::vector<Payload>>{first_ec, std::move(out)};
    }(std::vector<Elem>(
        std::make_move_iterator(std::ranges::begin(awaitables)),
        std::make_move_iterator(std::ranges::end(awaitables))));
}

template<class R>
auto when_any(R&& awaitables)
{
    using Elem = std::ranges::range_value_t<R>;
    using Res = awaitable_result_t<Elem>;
    using Payload = std::tuple_element_t<1, Res>;
    using Win = std::pair<std::size_t, Payload>;
    using Ret = std::variant<std::error_code, Win>;

    return [](std::vector<Elem> items) -> task<Ret>
    {
        auto ex = co_await this_coro::executor;
        auto parent = co_await this_coro::stop_token;
        std::optional<Win> winner;
        std::error_code first_ec;
        std::atomic<bool> has_winner{false};
        std::atomic<bool> has_ec{false};
        counting_scope scope;
        std::stop_callback fwd(parent, [&scope] { scope.request_stop(); });

        for (std::size_t i = 0; i < items.size(); ++i)
        {
            scope.spawn(ex, [](
                std::size_t idx,
                Elem item,
                std::optional<Win>* win_out,
                std::error_code* ec_out,
                std::atomic<bool>* won,
                std::atomic<bool>* has_err,
                counting_scope* sc) -> task<>
            {
                auto [ec, val] = co_await std::move(item);
                if (!ec)
                {
                    if (!won->exchange(true, std::memory_order_acq_rel))
                    {
                        win_out->emplace(idx, std::move(val));
                        sc->request_stop();
                    }
                }
                else if (!has_err->exchange(true, std::memory_order_acq_rel))
                {
                    *ec_out = ec;
                }
            }(i, std::move(items[i]), &winner, &first_ec, &has_winner, &has_ec,
              &scope));
        }
        co_await scope.join();
        if (winner)
            co_return Ret{std::in_place_index<1>, std::move(*winner)};
        co_return Ret{std::in_place_index<0>, first_ec};
    }(std::vector<Elem>(
        std::make_move_iterator(std::ranges::begin(awaitables)),
        std::make_move_iterator(std::ranges::end(awaitables))));
}

// Section 7.1: AwaitableSender & awaitable_sender_base

// Derived from forwarding_query_t so adaptors such as then forward it.
// The query must return executor_ref: an executor returned by value would
// die with the call and leave executor_ref dangling.
struct get_context_executor_t : stdx::forwarding_query_t
{
    template<class Env>
        requires requires(Env const& e) {
            requires std::same_as<
                std::remove_cvref_t<decltype(
                    e.query(std::declval<get_context_executor_t const&>()))>,
                executor_ref>;
        }
    executor_ref operator()(Env const& env) const noexcept
    {
        return env.query(*this);
    }
};

inline constexpr get_context_executor_t get_context_executor{};

namespace detail {

template<class T, class = void>
struct has_tuple_protocol : std::false_type
{
};

template<class T>
struct has_tuple_protocol<T, std::void_t<typename std::tuple_size<T>::type>>
    : std::bool_constant<(std::tuple_size<T>::value > 0)>
{
};

template<class T, bool = has_tuple_protocol<T>::value>
struct is_ec_outcome : std::is_same<T, std::error_code>
{
};

template<class T>
struct is_ec_outcome<T, true>
    : std::bool_constant<
        std::tuple_size_v<T> == 1 &&
        std::is_same_v<std::tuple_element_t<0, T>, std::error_code>>
{
};

template<class T>
constexpr bool is_ec_outcome_v = is_ec_outcome<T>::value;

template<class T, bool = has_tuple_protocol<T>::value>
struct is_compound_ec_result : std::false_type
{
};

template<class T>
struct is_compound_ec_result<T, true>
    : std::bool_constant<
        std::tuple_size_v<T> >= 2 &&
        std::is_same_v<std::tuple_element_t<0, T>, std::error_code>>
{
};

template<class... A, class... B>
auto concat_sigs(
    ex::completion_signatures<A...>,
    ex::completion_signatures<B...>)
    -> ex::completion_signatures<A..., B...>;

template<class Aw>
auto make_sigs()
{
    using A = std::decay_t<Aw>;
    using R = awaitable_result_t<A>;
    static_assert(
        !is_compound_ec_result<R>::value,
        "compound (error_code, payload...) results cannot split channels");

    constexpr bool nothrow_resume =
        noexcept(std::declval<A&>().await_resume());

    auto base = []
    {
        if constexpr (std::is_void_v<R>)
            return ex::completion_signatures<ex::set_value_t()>{};
        else if constexpr (is_ec_outcome_v<R>)
            return ex::completion_signatures<
                ex::set_value_t(),
                ex::set_error_t(std::error_code)>{};
        else
            return ex::completion_signatures<ex::set_value_t(R)>{};
    }();

    auto tail = []
    {
        if constexpr (nothrow_resume)
            return ex::completion_signatures<ex::set_stopped_t()>{};
        else
            return ex::completion_signatures<
                ex::set_error_t(std::exception_ptr),
                ex::set_stopped_t()>{};
    }();

    return decltype(concat_sigs(base, tail)){};
}

// Query the environment directly: today's std::stop_token does not
// model the C++26 stoppable_token concept (no callback_type).
template<class Env>
struct env_stop_token
{
    using type = stdx::never_stop_token;
};

template<class Env>
    requires requires(Env const& e) { e.query(stdx::get_stop_token); }
struct env_stop_token<Env>
{
    using type = std::remove_cvref_t<
        decltype(std::declval<Env const&>().query(stdx::get_stop_token))>;
};

template<class T>
struct is_polymorphic_allocator : std::false_type
{
};

template<class T>
struct is_polymorphic_allocator<std::pmr::polymorphic_allocator<T>>
    : std::true_type
{
};

// Only a pmr allocator has a memory_resource to lend for frames
template<class Env>
struct env_has_pmr_allocator : std::false_type
{
};

template<class Env>
    requires requires(Env const& e) { stdx::get_allocator(e); }
struct env_has_pmr_allocator<Env>
    : is_polymorphic_allocator<std::remove_cvref_t<
        decltype(stdx::get_allocator(std::declval<Env const&>()))>>
{
};

template<class Sched>
class scheduler_executor
{
    struct holder;

    Sched sched_;

    struct resume_rcvr
    {
        using receiver_concept = ex::receiver_tag;

        holder* self_;

        void set_value() && noexcept
        {
            auto c = std::move(self_->c_);
            delete self_;
            c.resume();
        }

        template<class E>
        void set_error(E&&) && noexcept { refuse(); }

        void set_stopped() && noexcept { refuse(); }

        void refuse() noexcept
        {
            auto c = std::move(self_->c_);
            delete self_;
            c.reset();
        }
    };

    struct holder
    {
        using op_t = decltype(ex::connect(
            ex::schedule(std::declval<Sched>()),
            std::declval<resume_rcvr>()));

        op_t op_;
        work_item c_;

        holder(Sched s, work_item&& c)
            : op_(ex::connect(ex::schedule(std::move(s)), resume_rcvr{this}))
            , c_(std::move(c))
        {
        }
    };

public:
    explicit scheduler_executor(Sched sched) : sched_(std::move(sched)) {}

    // Foreign schedulers have no capy execution_context; ops in
    // the sender path must not rely on context services.
    execution_context& context() const noexcept
    {
        static execution_context ctx;
        return ctx;
    }

    void on_work_started() const noexcept {}
    void on_work_finished() const noexcept {}

    bool operator==(scheduler_executor const& o) const noexcept
    {
        return sched_ == o.sched_;
    }

    void post(work_item&& c) const
    {
        auto* p = new holder(sched_, std::move(c));
        ex::start(p->op_);
    }

    std::coroutine_handle<> dispatch(coro_chain&& c) const
    {
        post(std::move(c));
        return std::noop_coroutine();
    }
};

template<class Aw, class Receiver>
struct awaitable_op_state : root_work_base<awaitable_op_state<Aw, Receiver>>
{
    using operation_state_concept = ex::operation_state_tag;
    using result_type = awaitable_result_t<Aw>;
    using env_type = decltype(ex::get_env(std::declval<Receiver const&>()));
    using stop_token_type = typename env_stop_token<env_type>::type;

    // await_context carries std::stop_token. Any other stoppable token
    // is relayed through an owned std::stop_source.
    static constexpr bool token_passthrough =
        std::is_same_v<stop_token_type, std::stop_token>;
    static constexpr bool token_bridged =
        !token_passthrough &&
        stdx::stoppable_token<stop_token_type> &&
        !stdx::unstoppable_token<stop_token_type>;

    struct on_stop
    {
        std::stop_source& src;
        void operator()() const noexcept { src.request_stop(); }
    };

    struct no_stop_callback
    {
    };

    static auto stop_cb_storage()
    {
        if constexpr (token_bridged)
            return std::type_identity<stdx::stop_callback_for_t<
                stop_token_type, on_stop>>{};
        else
            return std::type_identity<no_stop_callback>{};
    }

    static constexpr bool has_ctx_ex =
        requires(env_type const& e) { get_context_executor(e); };
    static constexpr bool has_sched =
        requires(env_type const& e) { ex::get_scheduler(e); };

    static_assert(has_ctx_ex || has_sched,
        "the receiver's environment must provide get_context_executor "
        "or get_scheduler");

    static constexpr bool has_pmr_allocator =
        env_has_pmr_allocator<env_type>::value;

    struct no_sched_bridge
    {
    };

    static auto sched_storage()
    {
        if constexpr (!has_ctx_ex && has_sched)
            return std::type_identity<scheduler_executor<
                std::remove_cvref_t<decltype(
                    ex::get_scheduler(std::declval<env_type const&>()))>>>{};
        else
            return std::type_identity<no_sched_bridge>{};
    }

    std::optional<Aw> aw_;
    Receiver rcvr_;
    // on_stop references stop_src_, so it must outlive stop_cb_
    std::stop_source stop_src_;
    std::optional<typename decltype(stop_cb_storage())::type> stop_cb_;
    std::optional<typename decltype(sched_storage())::type> sched_ex_;

    // std::stop_source allocates, so create one only for a bridged token.
    static std::stop_source make_stop_source()
    {
        if constexpr (token_bridged)
            return std::stop_source();
        else
            return std::stop_source(std::nostopstate);
    }

    awaitable_op_state(Aw aw, Receiver rcvr)
        : aw_(std::in_place, std::move(aw))
        , rcvr_(std::move(rcvr))
        , stop_src_(make_stop_source())
    {
    }

    awaitable_op_state(awaitable_op_state const&) = delete;
    awaitable_op_state(awaitable_op_state&&) = delete;
    awaitable_op_state& operator=(awaitable_op_state const&) = delete;
    awaitable_op_state& operator=(awaitable_op_state&&) = delete;

    // Held while the receiver runs. The receiver may destroy its stop
    // source on completion, so no callback may stay on its token, and a
    // frame it creates must not come from its allocator, which the frame
    // can outlive. The old allocator returns afterwards: an in-place
    // abandon runs on the stack of whatever destroyed the chain.
    class receiver_call
    {
        std::optional<frame_allocator_scope> tls_;

    public:
        explicit receiver_call(awaitable_op_state& op) noexcept
        {
            op.stop_cb_.reset();
            if constexpr (has_pmr_allocator)
                tls_.emplace(nullptr);
        }

        receiver_call(receiver_call const&) = delete;
        receiver_call& operator=(receiver_call const&) = delete;
    };

    void on_resume() noexcept { complete(); }

    void on_abandon() noexcept
    {
        aw_.reset();
        receiver_call call(*this);
        ex::set_stopped(std::move(rcvr_));
    }

    void do_complete()
    {
        if constexpr (std::is_void_v<result_type>)
        {
            aw_->await_resume();
            if (this->env_.stop_token.stop_requested())
                ex::set_stopped(std::move(rcvr_));
            else
                ex::set_value(std::move(rcvr_));
        }
        else if constexpr (is_ec_outcome_v<result_type>)
        {
            auto res = aw_->await_resume();
            std::error_code ec;
            if constexpr (std::is_same_v<result_type, std::error_code>)
            {
                ec = res;
            }
            else
            {
                using std::get;
                ec = get<0>(res);
            }
            if (!ec)
                ex::set_value(std::move(rcvr_));
            else if (ec == std::errc::operation_canceled)
                ex::set_stopped(std::move(rcvr_));
            else
                ex::set_error(std::move(rcvr_), ec);
        }
        else
        {
            auto res = aw_->await_resume();
            if (this->env_.stop_token.stop_requested())
                ex::set_stopped(std::move(rcvr_));
            else
                ex::set_value(std::move(rcvr_), std::move(res));
        }
    }

    void complete() noexcept
    {
        receiver_call call(*this);
        if constexpr (noexcept(std::declval<Aw&>().await_resume()))
        {
            do_complete();
        }
        else
        {
            try
            {
                do_complete();
            }
            catch (...)
            {
                ex::set_error(std::move(rcvr_), std::current_exception());
            }
        }
    }

    void start() noexcept
    {
        auto renv = ex::get_env(rcvr_);

        executor_ref ctx_ex = [&]() -> executor_ref
        {
            if constexpr (has_ctx_ex)
            {
                return get_context_executor(renv);
            }
            else
            {
                sched_ex_.emplace(ex::get_scheduler(renv));
                return executor_ref(*sched_ex_);
            }
        }();

        std::stop_token st;
        if constexpr (token_passthrough)
        {
            st = renv.query(stdx::get_stop_token);
        }
        else if constexpr (token_bridged)
        {
            stop_cb_.emplace(renv.query(stdx::get_stop_token),
                             on_stop{stop_src_});
            st = stop_src_.get_token();
        }

        std::pmr::memory_resource* fa = nullptr;
        if constexpr (has_pmr_allocator)
            fa = stdx::get_allocator(renv).resource();

        auto h = this->bind_chain(ctx_ex, std::move(st), fa);

        // Frames allocated during await_suspend use the receiver's allocator.
        std::optional<frame_allocator_scope> tls;
        if (fa)
            tls.emplace(fa);

        if (aw_->await_ready())
        {
            complete();
            return;
        }
        auto next = detail::call_await_suspend(&*aw_, h, &this->env_);
        if (next != std::noop_coroutine())
            safe_resume(next);
    }
};

} // namespace detail

template<class Derived>
struct awaitable_sender_base
{
    using sender_concept = ex::sender_tag;

    template<class Sndr, class... Env>
    static consteval auto get_completion_signatures() noexcept
    {
        return decltype(detail::make_sigs<Derived>()){};
    }

    template<class Receiver>
    auto connect(Receiver rcvr) &&
        -> detail::awaitable_op_state<Derived, Receiver>
    {
        return detail::awaitable_op_state<Derived, Receiver>(
            static_cast<Derived&&>(*this), std::move(rcvr));
    }

    template<class Receiver>
    auto connect(Receiver rcvr) const&
        -> detail::awaitable_op_state<Derived, Receiver>
    {
        return detail::awaitable_op_state<Derived, Receiver>(
            static_cast<Derived const&>(*this), std::move(rcvr));
    }
};

template<class S>
concept AwaitableSender =
    ContextAwaitable<S> &&
    ex::sender<S>;

class read_op : public awaitable_sender_base<read_op>
{
    std::error_code ec_{};

public:
    read_op() = default;
    explicit read_op(std::error_code ec) noexcept : ec_(ec) {}

    bool await_ready() const noexcept { return false; }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> h,
        await_context const* env)
    {
        auto c = env->park(h);
        try
        {
            env->executor.post(std::move(c));
        }
        catch (...)
        {
            // h is not suspended for good, so c must not unwind it
            std::ignore = c.release_handle();
            throw;
        }
        return std::noop_coroutine();
    }

    results<> await_resume() noexcept { return {ec_}; }
};

static_assert(AwaitableSender<read_op>);

// Paper snippet verification (Sections 3, 4, 5, and 7)

namespace paper_snippets {

inline task<> f() { co_return; }
inline task<> my_coroutine() { co_return; }
inline task<> server_main() { co_return; }
inline task<int> compute() { co_return 42; }
inline task<> sensitive_op() { co_return; }
inline task<> alloc_heavy_op() { co_return; }

struct mock_stream
{
    auto read_some(std::vector<char>& buf)
    {
        struct op
        {
            std::size_t n;

            bool await_ready() const noexcept { return true; }

            void await_suspend(
                std::coroutine_handle<>, await_context const*) noexcept
            {
            }

            results<std::size_t> await_resume() const noexcept
            {
                return {std::error_code{}, n};
            }
        };
        return op{buf.size()};
    }
};

inline task<> section_3_coro_checks()
{
    co_await f();

    mock_stream stream;
    std::vector<char> buf(16);
    auto [ec, n] = co_await stream.read_some(buf);
    assert(!ec && n == 16);

    auto token = co_await this_coro::stop_token;

    if (token.stop_requested())
        co_return;
}

// Section 3.2, matching the two mutually exclusive resumption branches
inline void section_3_2_defer(inline_executor ex, coro_chain chain)
{
    // Either defer the parked chain from an async completion callback:
    ex.post(std::move(chain));
}

inline std::coroutine_handle<>
section_3_2_resume_inline(inline_executor ex, coro_chain chain)
{
    // or inside await_suspend, transfer inline when already on ex:
    return ex.dispatch(std::move(chain));
}

// Section 4.2 cross-library composition across three independent namespaces
struct row
{
    std::vector<char> buf;
};

struct response
{
    std::error_code ec;
    std::size_t bytes = 0;
};

namespace net {

struct stream
{
    executor_ref expected_ex;
    std::pmr::memory_resource* expected_mr = nullptr;
    std::size_t written = 0;

    auto write_some(std::vector<char> const& buf)
    {
        struct write_awaitable
        {
            stream* self;
            std::size_t len;

            bool await_ready() const noexcept { return false; }

            std::coroutine_handle<> await_suspend(
                std::coroutine_handle<> h, await_context const* env) noexcept
            {
                assert(env->executor == self->expected_ex);
                assert(env->frame_allocator == self->expected_mr);
                assert(!env->stop_token.stop_requested());
                self->written += len;
                return env->executor.dispatch(env->park(h));
            }

            results<std::size_t> await_resume() const noexcept
            {
                return {std::error_code{}, len};
            }
        };
        return write_awaitable{this, buf.size()};
    }
};

} // namespace net

namespace db {

template<class T>
class [[nodiscard]] query_task
{
public:
    class promise_type : public context_awaitable_promise_base<promise_type>
    {
        std::optional<T> value_;
        std::exception_ptr ep_;

    public:
        query_task get_return_object() noexcept
        {
            return query_task{
                std::coroutine_handle<promise_type>::from_promise(*this)};
        }

        auto initial_suspend() noexcept
        {
            struct awaiter
            {
                promise_type* p_;
                bool await_ready() const noexcept { return false; }
                void await_suspend(std::coroutine_handle<>) const noexcept {}
                void await_resume() const noexcept
                {
                    set_current_frame_allocator(
                        p_->environment()->frame_allocator);
                }
            };
            return awaiter{this};
        }

        auto final_suspend() noexcept
        {
            struct awaiter
            {
                promise_type* p_;
                bool await_ready() const noexcept { return false; }
                std::coroutine_handle<> await_suspend(
                    std::coroutine_handle<>) const noexcept
                {
                    return p_->continuation();
                }
                void await_resume() const noexcept {}
            };
            return awaiter{this};
        }

        void return_value(T v) { value_.emplace(std::move(v)); }
        void unhandled_exception() noexcept { ep_ = std::current_exception(); }

        template<class Awaitable>
        auto transform_awaitable(Awaitable&& a)
        {
            using A = std::decay_t<Awaitable>;
            static_assert(
                ContextAwaitable<A>, "query_task requires a ContextAwaitable");
            return detail::context_awaiter<A, promise_type>{
                std::forward<Awaitable>(a), this};
        }

        T result()
        {
            if (ep_)
                std::rethrow_exception(ep_);
            return std::move(*value_);
        }
    };

private:
    std::coroutine_handle<promise_type> h_;

    explicit query_task(std::coroutine_handle<promise_type> h) noexcept
        : h_(h)
    {
    }

public:
    ~query_task()
    {
        if (h_)
            h_.destroy();
    }

    query_task(query_task&& o) noexcept : h_(std::exchange(o.h_, nullptr)) {}
    query_task(query_task const&) = delete;
    query_task& operator=(query_task const&) = delete;

    bool await_ready() const noexcept { return false; }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> cont, await_context const* env) noexcept
    {
        h_.promise().set_continuation(cont);
        h_.promise().set_environment(env);
        return h_;
    }

    T await_resume() { return h_.promise().result(); }
};

static_assert(ContextAwaitable<query_task<row>>);
static_assert(!ContextRunnable<query_task<row>>);

inline query_task<row> fetch_row(int id)
{
    auto st = co_await this_coro::stop_token;
    auto* mr = co_await this_coro::frame_allocator;
    assert(st.stop_possible() && !st.stop_requested());
    assert(mr != nullptr && get_current_frame_allocator() == mr);
    co_return row{std::vector<char>(static_cast<std::size_t>(id), 'x')};
}

} // namespace db

namespace http {

template<class T>
class [[nodiscard]] task
{
public:
    class promise_type : public context_awaitable_promise_base<promise_type>
    {
        std::optional<T> value_;
        std::exception_ptr ep_;

    public:
        std::exception_ptr exception() const noexcept { return ep_; }

        task get_return_object() noexcept
        {
            return task{
                std::coroutine_handle<promise_type>::from_promise(*this)};
        }

        auto initial_suspend() noexcept
        {
            struct awaiter
            {
                promise_type* p_;
                bool await_ready() const noexcept { return false; }
                void await_suspend(std::coroutine_handle<>) const noexcept {}
                void await_resume() const noexcept
                {
                    set_current_frame_allocator(
                        p_->environment()->frame_allocator);
                }
            };
            return awaiter{this};
        }

        auto final_suspend() noexcept
        {
            struct awaiter
            {
                promise_type* p_;
                bool await_ready() const noexcept { return false; }
                std::coroutine_handle<> await_suspend(
                    std::coroutine_handle<>) const noexcept
                {
                    return p_->continuation();
                }
                void await_resume() const noexcept {}
            };
            return awaiter{this};
        }

        void return_value(T v) { value_.emplace(std::move(v)); }
        void unhandled_exception() noexcept { ep_ = std::current_exception(); }

        template<class Awaitable>
        auto transform_awaitable(Awaitable&& a)
        {
            using A = std::decay_t<Awaitable>;
            static_assert(
                ContextAwaitable<A>, "http::task requires a ContextAwaitable");
            return detail::context_awaiter<A, promise_type>{
                std::forward<Awaitable>(a), this};
        }

        T&& result() noexcept { return std::move(*value_); }
    };

private:
    std::coroutine_handle<promise_type> h_;

    explicit task(std::coroutine_handle<promise_type> h) noexcept : h_(h) {}

public:
    ~task()
    {
        if (h_)
            h_.destroy();
    }

    task(task&& o) noexcept : h_(std::exchange(o.h_, nullptr)) {}
    task(task const&) = delete;
    task& operator=(task const&) = delete;

    bool await_ready() const noexcept { return false; }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> cont, await_context const* env) noexcept
    {
        h_.promise().set_continuation(cont);
        h_.promise().set_environment(env);
        return h_;
    }

    T await_resume()
    {
        if (h_.promise().exception())
            std::rethrow_exception(h_.promise().exception());
        return h_.promise().result();
    }

    std::coroutine_handle<promise_type> handle() const noexcept { return h_; }
    void release() noexcept { h_ = nullptr; }
};

static_assert(ContextAwaitable<task<response>>);
static_assert(ContextRunnable<task<response>>);

} // namespace http

// independent task and awaitable types from separate libraries
// compose across headers while sharing await_context automatically
inline http::task<response> handle_get(net::stream& sock, int id)
{
    row r = co_await db::fetch_row(id);             // db::query_task<row>
    auto [ec, n] = co_await sock.write_some(r.buf); // leaf awaitable
    co_return response{ec, n};
}

inline task<> section_4_6_run_checks(
    inline_executor worker_ex,
    std::stop_source& source,
    std::pmr::memory_resource* pool)
{
    co_await run(worker_ex)(compute());
    co_await run(source.get_token())(sensitive_op());
    co_await run(pool)(alloc_heavy_op());
    co_await run(worker_ex, source.get_token(), pool)(compute());
}

inline task<results<std::size_t>> make_read_task(std::size_t n)
{
    co_return results<std::size_t>{std::error_code{}, n};
}

// Section 5, as two alternatives so that `reads` is moved from only once
inline task<> section_5_when_all(std::vector<task<results<std::size_t>>> reads)
{
    // Either wait for every read:
    auto [ec, counts] = co_await when_all(std::move(reads));
    assert(!ec && counts.size() == 2);
}

inline task<> section_5_when_any(std::vector<task<results<std::size_t>>> reads)
{
    // or wait for the first read that succeeds:
    auto result = co_await when_any(std::move(reads));
    assert(result.index() == 1);
}

// The paper's `namespace ex = std::execution;` is the file-scope alias, and
// std::this_thread is spelled stdx::this_thread so the shim and stdexec work.
inline task<> section_7_1_dual_protocol_checks(bool& sender_completed)
{
    auto on_read = [&] { sender_completed = true; };

    auto [ec] = co_await read_op{};           // as a ContextAwaitable
    stdx::this_thread::sync_wait(             // as a P2300 sender
        ex::then(read_op{}, on_read));
    assert(!ec);
}

class demo_service : public execution_context::service
{
    bool shut_down_ = false;
    int factor_ = 1;

public:
    explicit demo_service(execution_context&, int factor = 1) noexcept
        : factor_(factor)
    {
    }

    bool is_shut_down() const noexcept { return shut_down_; }
    int factor() const noexcept { return factor_; }

protected:
    void shutdown() override { shut_down_ = true; }
};

// Creates a service from shutdown(), which must neither deadlock nor
// leave the new service running.
class reentrant_service : public execution_context::service
{
    execution_context& ctx_;

public:
    explicit reentrant_service(execution_context& ctx) noexcept
        : ctx_(ctx)
    {
    }

protected:
    void shutdown() override { (void)ctx_.use_service<demo_service>(); }
};

inline void run_all(inline_context& ctx)
{
    auto ex = ctx.get_executor();

    // Section 3.1-3.4
    std::coroutine_handle<> h = std::noop_coroutine();
    h.resume(); // resumes on the current thread - which may be wrong
    {
        chain_state cs;
        await_context env{executor_ref(ex), {}, nullptr, &cs};
        cs.bind(h, env.executor, nullptr);
        section_3_2_defer(ex, env.park(h));
        assert(section_3_2_resume_inline(ex, env.park(h)) == h);
    }
    run_sync(ex, section_3_coro_checks());
    run_async(ex)(my_coroutine());

    // Section 4.2 cross-library composition & Section 4.3 work_queue / coro_chain
    {
        inline_context cross_ctx;
        std::stop_source src;
        std::pmr::monotonic_buffer_resource arena;
        cross_ctx.set_frame_allocator(&arena);
        auto cross_ex = cross_ctx.get_executor();
        net::stream sock{executor_ref(cross_ex), &arena, 0};
        detail::frame_allocator_scope scope(&arena);
        response resp = run_sync(
            cross_ex, src.get_token(), handle_get(sock, 24));
        assert(!resp.ec && resp.bytes == 24 && sock.written == 24);
    }
    {
        int order[3] = {};
        int pos = 0;
        struct seq_node : work_node
        {
            int id;
            int* out;
            int* idx;

            static void run(work_node* p)
            {
                auto* s = static_cast<seq_node*>(p);
                s->out[(*s->idx)++] = s->id;
            }

            static void nop(work_node*) noexcept {}

            seq_node(int i, int* o, int* k) noexcept
                : work_node{&run, &nop, nullptr}, id(i), out(o), idx(k)
            {
            }
        };
        seq_node n1{1, order, &pos};
        seq_node n2{2, order, &pos};
        seq_node n3{3, order, &pos};
        work_queue q0;
        work_queue q1;
        work_queue q2;
        q0.push_front(work_item{});
        assert(q0.empty());
        q1.push_front(work_item{&n2});
        q0.splice(std::move(q1));
        assert(q1.empty() && !q0.empty());
        q0.splice(q0);
        q0.push_front(work_item{&n1});
        q2.push(work_item{&n3});
        q0.splice(std::move(q2));
        assert(q2.empty());
        while (auto w = q0.pop())
            w.resume();
        assert(pos == 3 && order[0] == 1 && order[1] == 2 && order[2] == 3);

        chain_state cs;
        cs.bind(std::noop_coroutine(), executor_ref(ex), nullptr);
        coro_chain cc = cs.bind_and_park(
            std::noop_coroutine(), std::noop_coroutine(), executor_ref(ex));
        void* raw = cc.release_address();
        assert(!cc && raw == static_cast<void*>(&cs));
        coro_chain restored = coro_chain::from_address(raw);
        assert(restored.release_handle() == std::noop_coroutine());
    }

    // Section 4.3 executor_ref
    executor_ref ref(ex);
    assert(ref.target<inline_executor>() == &ex);
    assert(!ref.target<queue_executor>() && ref == executor_ref(ex));

    // Section 4.4 service lifecycle
    {
        inline_context svc_ctx;
        auto& s1 = svc_ctx.make_service<demo_service>(7);
        auto& s2 = svc_ctx.use_service<demo_service>();
        assert(&s1 == &s2 && s2.factor() == 7 && !s2.is_shut_down());
        svc_ctx.stop();
        assert(s2.is_shut_down() && svc_ctx.is_shutdown());
    }
    {
        inline_context svc_ctx;
        (void)svc_ctx.use_service<reentrant_service>();
        svc_ctx.stop();
        assert(svc_ctx.use_service<demo_service>().is_shut_down());
    }

    // Section 4.6 run_async & run
#if defined(__clang__)
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wunused-parameter"
#elif defined(__GNUC__)
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-parameter"
#elif defined(_MSC_VER)
#pragma warning(push)
#pragma warning(disable : 4100)
#endif
    run_async(ex)(server_main());

    run_async(ex,
        [](int result)         { /* use result */   },
        [](std::exception_ptr) { /* handle error */ }
    )(compute());
#if defined(__clang__)
#pragma clang diagnostic pop
#elif defined(__GNUC__)
#pragma GCC diagnostic pop
#elif defined(_MSC_VER)
#pragma warning(pop)
#endif

    int async_out = 0;
    run_async(ex,
        [&](int r)             { async_out = r; },
        [](std::exception_ptr) { std::terminate(); }
    )(compute());
    assert(async_out == 42);

    inline_context worker_ctx;
    std::stop_source source;
    std::pmr::monotonic_buffer_resource arena;
    run_sync(
        ex,
        section_4_6_run_checks(worker_ctx.get_executor(), source, &arena));

    // Section 5 when_all & when_any
    {
        std::vector<task<results<std::size_t>>> reads;
        reads.push_back(make_read_task(1));
        reads.push_back(make_read_task(2));
        run_sync(ex, section_5_when_all(std::move(reads)));
    }
    {
        std::vector<task<results<std::size_t>>> reads;
        reads.push_back(make_read_task(3));
        run_sync(ex, section_5_when_any(std::move(reads)));
    }

    // Section 7.1 AwaitableSender dual-protocol
    bool sender_completed = false;
    run_sync(ex, section_7_1_dual_protocol_checks(sender_completed));
    assert(sender_completed);
}

} // namespace paper_snippets

// Error, cancellation, and abandonment paths the paper listings do not reach

namespace coverage {

class frame_probe
{
    int& destroyed_;

public:
    ~frame_probe() { ++destroyed_; }

    explicit frame_probe(int& destroyed) noexcept
        : destroyed_(destroyed)
    {
    }

    frame_probe(frame_probe const&) = delete;
    frame_probe& operator=(frame_probe const&) = delete;
};

task<> add_to(int& total, int v, int& destroyed)
{
    frame_probe probe(destroyed);
    total += co_await immediate_value{v};
}

task<> fail_after_suspend(int& destroyed)
{
    frame_probe probe(destroyed);
    co_await read_op{};
    throw std::runtime_error("branch failed");
}

task<int> deferred_value(int v, int& destroyed)
{
    frame_probe probe(destroyed);
    co_await read_op{};
    co_return v;
}

task<int> failing_value()
{
    int v = co_await immediate_value{0};
    if (v == 0)
        throw std::runtime_error("awaitable failed");
    co_return v;
}

task<results<std::size_t>> read_result(std::error_code ec, std::size_t n)
{
    co_return results<std::size_t>{ec, n};
}

task<> join_on(queue_executor qex, int& total, int& destroyed)
{
    counting_scope scope;
    scope.spawn(qex, add_to(total, 1, destroyed));
    scope.spawn(qex, add_to(total, 2, destroyed));
    co_await scope.join();
}

task<> join_failing(queue_executor qex, int& destroyed, bool& caught)
{
    counting_scope scope;
    scope.spawn(qex, fail_after_suspend(destroyed));
    int total = 0;
    scope.spawn(qex, add_to(total, 1, destroyed));
    try
    {
        co_await scope.join();
    }
    catch (std::runtime_error const&)
    {
        caught = true;
    }
}

// Parks the chain in q, as an I/O object queues a pending operation
struct park_on
{
    queue_executor q;

    bool await_ready() const noexcept { return false; }

    void await_suspend(std::coroutine_handle<> h, await_context const* env)
    {
        q.post(env->park(h));
    }

    void await_resume() const noexcept {}
};

task<> parked_branch(queue_executor qex, int& destroyed)
{
    frame_probe probe(destroyed);
    co_await park_on{qex};
}

task<> join_abandoned(inline_executor ex, queue_executor qex, int& destroyed)
{
    frame_probe probe(destroyed);
    counting_scope scope;
    scope.spawn(ex, parked_branch(qex, destroyed));
    scope.spawn(ex, parked_branch(qex, destroyed));
    co_await scope.join();
    std::terminate(); // the branches are abandoned, so this never resumes
}

void scope_checks(inline_executor ex)
{
    {
        queue_context qctx;
        int total = 0;
        int destroyed = 0;
        bool done = false;
        run_async(ex,
            [&] { done = true; },
            [](std::exception_ptr) { std::terminate(); }
        )(join_on(qctx.get_executor(), total, destroyed));
        assert(!done);
        qctx.run();
        assert(done && total == 3 && destroyed == 2);
        std::printf("counting_scope: parked join() resumed by last branch\n");
    }
    {
        queue_context qctx;
        int destroyed = 0;
        bool caught = false;
        run_async(ex)(join_failing(qctx.get_executor(), destroyed, caught));
        qctx.run();
        assert(caught && destroyed == 2);
        std::printf("counting_scope: branch exception rethrown by join()\n");
    }
    {
        queue_context qctx;
        int destroyed = 0;
        bool completed = false;
        run_async(ex,
            [&] { completed = true; },
            [&](std::exception_ptr) { completed = true; }
        )(join_abandoned(ex, qctx.get_executor(), destroyed));
        qctx.stop();
        assert(!completed && destroyed == 3);
        std::printf("counting_scope: shutdown unwound branches and joiner\n");
    }
}

task<> combinator_failures()
{
    auto io_error = std::make_error_code(std::errc::io_error);
    auto timed_out = std::make_error_code(std::errc::timed_out);

    std::vector<task<results<std::size_t>>> all;
    all.push_back(read_result({}, 1));
    all.push_back(read_result(io_error, 0));
    auto [ec, counts] = co_await when_all(std::move(all));
    assert(ec == io_error && counts.size() == 2);

    std::vector<task<results<std::size_t>>> any;
    any.push_back(read_result(io_error, 0));
    any.push_back(read_result(timed_out, 0));
    auto r = co_await when_any(std::move(any));
    assert(r.index() == 0 && std::get<0>(r) == io_error);
}

void bridge_checks(inline_executor ex)
{
    bool failed = false;
    callback_bridge error_bridge(ex, failing_value(),
        [](int) { std::terminate(); },
        [&](std::exception_ptr ep) { failed = ep != nullptr; });
    error_bridge.start();
    assert(failed);
    std::printf("callback_bridge: awaitable exception reached error callback\n");

    queue_context qctx;
    int destroyed = 0;
    bool abandoned = false;
    callback_bridge abandon_bridge(qctx.get_executor(),
        deferred_value(7, destroyed),
        [](int) { std::terminate(); },
        default_bridge_error{},
        [&] { abandoned = true; });
    abandon_bridge.start();
    qctx.stop();
    assert(abandoned && destroyed == 1);
    std::printf("callback_bridge: shutdown reached abandon callback\n");
}

// Refuses all work, so run_async must clean up when dispatch throws
class refusing_executor
{
    execution_context* ctx_;

public:
    explicit refusing_executor(execution_context& ctx) noexcept
        : ctx_(&ctx)
    {
    }

    execution_context& context() const noexcept { return *ctx_; }
    void on_work_started() const noexcept {}
    void on_work_finished() const noexcept {}

    std::coroutine_handle<> dispatch(coro_chain&&) const
    {
        throw std::runtime_error("refused");
    }

    void post(work_item&&) const { throw std::runtime_error("refused"); }

    bool operator==(refusing_executor const& other) const noexcept
    {
        return ctx_ == other.ctx_;
    }
};

static_assert(Executor<refusing_executor>);

void launch_checks(inline_context& ctx)
{
    int destroyed = 0;
    bool caught = false;
    try
    {
        run_async(refusing_executor(ctx))(deferred_value(1, destroyed));
    }
    catch (std::runtime_error const&)
    {
        caught = true;
    }
    assert(caught && destroyed == 0);
    std::printf("run_async: refused dispatch destroyed the unstarted task\n");
}

enum class outcome
{
    none,
    value,
    error,
    stopped
};

// Supplies get_context_executor, so the op needs no scheduler bridge
struct context_receiver
{
    using receiver_concept = ex::receiver_tag;

    struct env
    {
        executor_ref ex;

        executor_ref query(get_context_executor_t const&) const noexcept
        {
            return ex;
        }
    };

    executor_ref ex;
    outcome* out;

    env get_env() const noexcept { return {ex}; }
    void set_value() && noexcept { *out = outcome::value; }
    void set_error(std::error_code) && noexcept { *out = outcome::error; }
    void set_stopped() && noexcept { *out = outcome::stopped; }
};

// Supplies a pmr allocator and records the frame allocator current when
// it is called, which must not be its own
struct pmr_receiver
{
    using receiver_concept = ex::receiver_tag;

    struct env
    {
        executor_ref ex;
        std::pmr::memory_resource* mr;

        executor_ref query(get_context_executor_t const&) const noexcept
        {
            return ex;
        }

        std::pmr::polymorphic_allocator<>
        query(stdx::get_allocator_t const&) const noexcept
        {
            return mr;
        }
    };

    executor_ref ex;
    std::pmr::memory_resource* mr;
    outcome* out;
    std::pmr::memory_resource** seen;

    env get_env() const noexcept { return {ex, mr}; }

    void record(outcome o) noexcept
    {
        *out = o;
        *seen = get_current_frame_allocator();
    }

    void set_value() && noexcept { record(outcome::value); }
    void set_error(std::error_code) && noexcept { record(outcome::error); }
    void set_stopped() && noexcept { record(outcome::stopped); }
};

void receiver_allocator_checks()
{
    std::pmr::monotonic_buffer_resource arena;
    auto* outer = std::pmr::new_delete_resource();
    detail::frame_allocator_scope caller(outer);

    {
        queue_context qctx;
        auto qex = qctx.get_executor();
        auto o = outcome::none;
        std::pmr::memory_resource* seen = &arena;
        auto op = ex::connect(read_op{}, pmr_receiver{qex, &arena, &o, &seen});
        ex::start(op);
        qctx.run();
        assert(o == outcome::value && seen != &arena);
        assert(get_current_frame_allocator() == outer);
    }
    std::printf("read_op sender: receiver ran without its allocator installed\n");

    {
        queue_context qctx;
        auto qex = qctx.get_executor();
        auto o = outcome::none;
        std::pmr::memory_resource* seen = &arena;
        auto op = ex::connect(read_op{}, pmr_receiver{qex, &arena, &o, &seen});
        ex::start(op);
        qctx.stop();
        assert(o == outcome::stopped && seen != &arena);
        assert(get_current_frame_allocator() == outer);
    }
    std::printf("read_op sender: in-place abandon kept the caller's allocator\n");
}

void sender_checks(inline_executor iex)
{
    auto o = outcome::none;
    {
        auto op = ex::connect(read_op{}, context_receiver{iex, &o});
        ex::start(op);
    }
    assert(o == outcome::value);
    std::printf("read_op sender: completed on get_context_executor\n");

    bool threw = false;
    try
    {
        stdx::this_thread::sync_wait(
            read_op{std::make_error_code(std::errc::io_error)});
    }
    catch (std::system_error const& e)
    {
        threw = e.code() == std::errc::io_error;
    }
    assert(threw);
    std::printf("read_op sender: error_code completed set_error\n");

    auto r = stdx::this_thread::sync_wait(
        read_op{std::make_error_code(std::errc::operation_canceled)});
    assert(!r);
    std::printf("read_op sender: operation_canceled completed set_stopped\n");

    queue_context qctx;
    auto qex = qctx.get_executor();
    o = outcome::none;
    auto op = ex::connect(read_op{}, context_receiver{qex, &o});
    ex::start(op);
    assert(o == outcome::none);
    qctx.stop();
    assert(o == outcome::stopped);
    std::printf("read_op sender: abandoned at shutdown completed set_stopped\n");
}

} // namespace coverage

int run_demo()
{
    inline_context ctx;
    auto ex = ctx.get_executor();

    std::printf("--- Running parent_task ---\n");
    int result = run_sync(ex, parent_task());
    std::printf("result = %d\n\n", result);

    std::printf("--- Running void_task with stop token ---\n");
    std::stop_source source;
    run_sync(ex, source.get_token(), void_task());

    std::printf("--- Running void_task with stop requested ---\n");
    source.request_stop();
    run_sync(ex, source.get_token(), void_task());

    std::printf("\n--- Running work_queue with callback_node ---\n");
    callback_node cb_node{42};
    work_queue q;
    q.push(&cb_node);
    while (auto item = q.pop())
        item.resume();

    std::printf("\n--- Running root_promise_base root coroutine ---\n");
    int root_out = 0;
    {
        auto root = root_demo(root_out);
        bool finished = root.start(ex);
        assert(finished && root_out == 41);
    }
    std::printf("root coroutine received: %d\n", root_out);

    std::printf("\n--- Running root_work_base callback_bridge ---\n");
    callback_bridge bridge(ex, compute(5), [](int v) {
        std::printf("callback_bridge received: %d\n", v);
    });
    bridge.start();

    callback_bridge void_bridge(ex, void_task(), []() {
        std::printf("callback_bridge void_task completed\n");
    });
    void_bridge.start();

    std::printf("\n--- Running counting_scope ---\n");
    int scope_sum = run_sync(ex, scope_demo(ex));
    std::printf("counting_scope sum = %d\n", scope_sum);

    std::printf("\n--- Running error, cancellation, and abandonment paths ---\n");
    coverage::scope_checks(ex);
    run_sync(ex, coverage::combinator_failures());
    std::printf("when_all / when_any: first error reported\n");
    coverage::bridge_checks(ex);
    coverage::sender_checks(ex);
    coverage::receiver_allocator_checks();
    coverage::launch_checks(ctx);

    std::printf("\n--- Running P4003R4 paper snippet suite ---\n");
    paper_snippets::run_all(ctx);
    std::printf("P4003R4 paper snippet suite passed (senders: %s).\n",
        CAPY_DEMO_SENDERS);

    std::printf("\nAll concept checks passed. Protocol works.\n");
    return 0;
}

} // namespace capy

int main() { return capy::run_demo(); }
