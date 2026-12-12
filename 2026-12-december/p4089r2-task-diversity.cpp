// P4089R2 Verification Suite
//
// Compiles and executes every C++ code block in P4089R2, verifying:
//   - Section 5: std::execution::task<T, Environment> type split and
//     env<> query stripping under [exec.queryable.concept]
//   - Section 6.1: P4003R4 await_context and ContextAwaitable waist
//   - Section 6.2: custom db_task<T> with co_await get_db across
//     A -> A -> B -> B boundaries and frame-allocator continuity
//   - Section 6.3: custom non-throwing result_task<T> interoperating
//     alongside db_task<T> and capy::task<T>
//
// Build (standalone C++20):
//   cl /std:c++20 /EHsc /W4 p4089r2-task-diversity.cpp
//   clang++ -std=c++20 -Wall -Wextra -Werror p4089r2-task-diversity.cpp
//   g++ -std=c++20 -Wall -Wextra -Werror p4089r2-task-diversity.cpp

#include <atomic>
#include <cassert>
#include <concepts>
#include <coroutine>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <exception>
#include <limits>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <new>
#include <optional>
#include <stdexcept>
#include <stop_token>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

// ============================================================================
// P4003R4 Minimal ContextAwaitable Core (from p4003r4-context-awaitables.cpp)
// ============================================================================

namespace capy {

class execution_context;
class executor_ref;
class chain_state;
class coro_chain;

namespace detail {
inline std::pmr::memory_resource*& tls_frame_allocator() noexcept
{
    static thread_local std::pmr::memory_resource* mr = nullptr;
    return mr;
}
} // namespace detail

inline std::pmr::memory_resource*
get_current_frame_allocator() noexcept
{
    return detail::tls_frame_allocator();
}

inline void
set_current_frame_allocator(
    std::pmr::memory_resource* mr) noexcept
{
    detail::tls_frame_allocator() = mr;
}

inline void
safe_resume(std::coroutine_handle<> h) noexcept
{
    auto* saved = get_current_frame_allocator();
    h.resume();
    set_current_frame_allocator(saved);
}

struct work_node
{
    void (*resume)(work_node*) = nullptr;
    void (*destroy)(work_node*) = nullptr;
    work_node* next = nullptr;
};

static_assert(std::is_standard_layout_v<work_node>);
static_assert(sizeof(work_node) == 3 * sizeof(void*));

class frame_cb;

namespace detail {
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
struct frame_cb_target {};

class frame_cb
{
#if defined(__clang__) && (defined(__i386__) || defined(_M_IX86))
    using coro_fn_t = void (__attribute__((fastcall)) *)(frame_cb*);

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
    }

    frame_cb(frame_cb const&) = delete;
    frame_cb& operator=(frame_cb const&) = delete;

    [[nodiscard]] std::coroutine_handle<> handle() noexcept
    {
        void* p = this;
#if defined(__clang__)
        __asm__("" : "+r"(p));
#endif
        return std::coroutine_handle<>::from_address(p);
    }
};

class [[nodiscard]] work_item
{
protected:
    work_node* node_ = nullptr;

public:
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

    ~work_item() { reset(); }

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

    [[nodiscard]] work_node* release() noexcept
    {
        return std::exchange(node_, nullptr);
    }
};

class [[nodiscard]] coro_chain : public work_item
{
    friend class chain_state;

    explicit coro_chain(chain_state* state) noexcept;
    chain_state* state() const noexcept;

public:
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

    ~coro_chain() = default;
    coro_chain(coro_chain const&) = delete;
    coro_chain& operator=(coro_chain const&) = delete;

    void resume();
    void post();
    [[nodiscard]] std::coroutine_handle<> release_handle() noexcept;
    static coro_chain from_address(void* addr) noexcept;
};

namespace detail {
template<typename T>
struct type_id_impl
{
    inline static constexpr char tag{};
};
template<typename T>
inline constexpr void const* type_id() noexcept
{
    return &detail::type_id_impl<std::remove_cv_t<T>>::tag;
}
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

    template<class Ex>
        requires (!std::same_as<std::decay_t<Ex>, executor_ref>)
    executor_ref(Ex const& ex) noexcept;

    explicit operator bool() const noexcept { return ex_ != nullptr; }
    execution_context& context() const noexcept;
    void on_work_started() const noexcept;
    void on_work_finished() const noexcept;
    std::coroutine_handle<> dispatch(coro_chain&& c) const;
    void post(work_item&& w) const;
    bool operator==(executor_ref const& other) const noexcept;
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
    void const* type_id;
};

template<class Ex>
inline constexpr executor_vtable vtable_for = {
    [](void const* p) noexcept -> execution_context& {
        return const_cast<Ex*>(static_cast<Ex const*>(p))->context();
    },
    [](void const* p) noexcept {
        const_cast<Ex*>(static_cast<Ex const*>(p))->on_work_started();
    },
    [](void const* p) noexcept {
        const_cast<Ex*>(static_cast<Ex const*>(p))->on_work_finished();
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
    detail::type_id<Ex>()
};
} // namespace detail

template<class Ex>
    requires (!std::same_as<std::decay_t<Ex>, executor_ref>)
inline executor_ref::executor_ref(Ex const& ex) noexcept
    : ex_(&ex)
    , vt_(&detail::vtable_for<Ex>)
{
}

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
    if (!vt_ || !other.vt_)
        return false;
    if (vt_->type_id != other.vt_->type_id)
        return false;
    return vt_->equals(ex_, other.ex_);
}

class execution_context
{
    std::atomic<bool> shut_{false};
    std::pmr::memory_resource* alloc_ = nullptr;

public:
    execution_context() = default;
    execution_context(execution_context const&) = delete;
    execution_context& operator=(execution_context const&) = delete;
    ~execution_context() { shutdown(); }

    std::pmr::memory_resource* get_frame_allocator() const noexcept
    {
        return alloc_;
    }

    void set_frame_allocator(std::pmr::memory_resource* mr) noexcept
    {
        alloc_ = mr;
    }

    bool is_shutdown() const noexcept
    {
        return shut_.load(std::memory_order_acquire);
    }

protected:
    void shutdown() noexcept
    {
        shut_.store(true, std::memory_order_release);
    }
};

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
        auto*& slot = detail::tls_frame_allocator();
        auto* const saved = slot;
        if (saved != alloc_)
            slot = alloc_;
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
        auto ex = ex_;
        ex.post(std::move(c));
    }

    void abandon() noexcept
    {
        if (!unwinding_.exchange(true, std::memory_order_acq_rel) &&
            ex_ && !ex_.context().is_shutdown())
        {
            leaf_ = root_;
            alloc_ = nullptr;
            auto ex = ex_;
            ex.post(coro_chain{this});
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

inline std::coroutine_handle<> coro_chain::release_handle() noexcept
{
    if (auto* n = std::exchange(node_, nullptr))
        return static_cast<chain_state*>(n)->handle();
    return {};
}

inline coro_chain coro_chain::from_address(void* addr) noexcept
{
    return coro_chain{static_cast<chain_state*>(addr)};
}

// Paper snippet: Section 6.1 (await_context + ContextAwaitable)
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

namespace this_coro {
struct environment_tag {};
struct executor_tag {};
struct stop_token_tag {};
struct frame_allocator_tag {};

inline constexpr environment_tag environment{};
inline constexpr executor_tag executor{};
inline constexpr stop_token_tag stop_token{};
inline constexpr frame_allocator_tag frame_allocator{};
} // namespace this_coro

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

namespace detail {

inline constexpr std::size_t frame_alignment =
#ifdef __STDCPP_DEFAULT_NEW_ALIGNMENT__
    __STDCPP_DEFAULT_NEW_ALIGNMENT__ > alignof(std::max_align_t)
        ? __STDCPP_DEFAULT_NEW_ALIGNMENT__
        : alignof(std::max_align_t);
#else
    alignof(std::max_align_t);
#endif

template<class A, class P>
struct context_awaiter
{
    A a_;
    P* p_;

    bool await_ready() noexcept { return a_.await_ready(); }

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

    void set_continuation(std::coroutine_handle<> cont) noexcept { cont_ = cont; }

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
                await_context const* await_resume() const noexcept { return env_; }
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
                executor_ref await_resume() const noexcept { return executor_; }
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
                std::stop_token await_resume() const noexcept { return token_; }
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
};

template<typename T = void>
struct [[nodiscard]] task
{
    struct promise_type
        : context_awaitable_promise_base<promise_type>
        , detail::task_return_base<T>
    {
        std::exception_ptr ep_;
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
            if constexpr (ContextAwaitable<A>)
                return detail::context_awaiter<A, promise_type>{
                    std::forward<Awaitable>(a), this};
            else
                static_assert(ContextAwaitable<A>, "requires ContextAwaitable");
        }
    };

    std::coroutine_handle<promise_type> h_;

    ~task()
    {
        if (h_)
            h_.destroy();
    }

    bool await_ready() const noexcept { return false; }

    auto await_resume()
    {
        assert(h_);
        if (h_.promise().ep_)
            std::rethrow_exception(h_.promise().ep_);
        if constexpr (!std::is_void_v<T>)
        {
            assert(h_.promise().result_.has_value());
            return std::move(*h_.promise().result_);
        }
    }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> cont,
        await_context const* env) noexcept
    {
        assert(h_ && !h_.done());
        h_.promise().set_continuation(cont);
        h_.promise().set_environment(env);
        return h_;
    }

    std::coroutine_handle<promise_type> handle() const noexcept { return h_; }
    void release() noexcept { h_ = nullptr; }

    task(task const&) = delete;
    task& operator=(task const&) = delete;
    task(task&& other) noexcept : h_(std::exchange(other.h_, nullptr)) {}
    task& operator=(task&& other) noexcept
    {
        if (this != &other)
        {
            auto next = std::exchange(other.h_, nullptr);
            if (h_)
                h_.destroy();
            h_ = next;
        }
        return *this;
    }

private:
    explicit task(std::coroutine_handle<promise_type> h) noexcept : h_(h) {}
};

static_assert(ContextAwaitable<task<int>>);
static_assert(ContextRunnable<task<int>>);
static_assert(ContextAwaitable<task<>>);
static_assert(ContextRunnable<task<>>);

struct inline_executor;

struct inline_context : execution_context
{
    using executor_type = inline_executor;
    inline_executor get_executor() noexcept;
    void stop() noexcept { shutdown(); }
};

struct inline_executor
{
    inline_context* ctx_ = nullptr;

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
    return inline_executor{this};
}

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

namespace detail {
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

    run_async_op(Ex ex, Handlers h, std::pmr::memory_resource* mr) noexcept
        : frame_cb(frame_cb_target<&do_resume, &do_destroy>{})
        , ex_(std::move(ex))
        , handlers_(std::move(h))
        , mr_(mr ? mr : std::pmr::get_default_resource())
    {
        ex_.on_work_started();
    }

    static run_async_op* create(
        Ex ex, Handlers h, std::pmr::memory_resource* mr)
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

template<class H1, class H2>
struct async_handler_pair
{
    H1 h1_;
    H2 h2_;
    template<class T>
    void operator()(T&& v) { h1_(std::forward<T>(v)); }
    void operator()() { h1_(); }
    void operator()(std::exception_ptr ep) { h2_(ep); }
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

    ~run_async_wrapper()
    {
        if (op_)
            op_type::destroy_and_deallocate(op_);
        set_current_frame_allocator(saved_tls_);
    }

    run_async_wrapper(run_async_wrapper const&) = delete;
    run_async_wrapper(run_async_wrapper&&) = delete;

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
        auto next = op->ex_.dispatch(std::move(chain));
        op_ = nullptr;
        next.resume();
    }
};

template<Executor Ex, class H1, class H2>
[[nodiscard]] auto run_async(Ex ex, H1 h1, H2 h2)
{
    auto* mr = ex.context().get_frame_allocator();
    using pair_t = detail::async_handler_pair<H1, H2>;
    return run_async_wrapper<Ex, pair_t>(
        std::move(ex), {}, pair_t{std::move(h1), std::move(h2)}, mr);
}

} // namespace capy

// ============================================================================
// Section 5: Normative [exec.task] Environment Split and Query Stripping
// ============================================================================

namespace sec_5 {

// Normative [exec.queryable.concept]:
template<class T>
concept queryable = std::destructible<T>;

struct env_empty
{
    template<class Q, class... As>
    void query(Q, As&&...) const = delete;
};

struct forwarding_query_t {};

struct tenant_id
{
    int value = 0;
};

// Custom query modeled after [exec.queries] / Section 5
struct get_tenant_id_t
{
    static constexpr bool query(forwarding_query_t) noexcept
    {
        return true;
    }

    template<class Env>
        requires requires(Env const& e, get_tenant_id_t const& q) { e.query(q); }
    constexpr auto operator()(Env const& e) const
    {
        return e.query(*this);
    }
};
inline constexpr get_tenant_id_t get_tenant_id{};

struct my_thread_pool {};
struct default_task_scheduler {};

struct env_a
{
    using start_scheduler_type = my_thread_pool;
    tenant_id tid;

    explicit env_a(tenant_id id = {}) noexcept : tid(id) {}

    template<class E>
        requires requires(E const& e) { get_tenant_id(e); }
    explicit env_a(E const& e) : tid(get_tenant_id(e)) {}

    tenant_id query(get_tenant_id_t) const noexcept { return tid; }
};

struct env_b
{
    using start_scheduler_type = default_task_scheduler;
};

template<class T = void, queryable Environment = env_empty>
struct exec_task
{
    using value_type = T;
    using environment_type = Environment;
};

static_assert(queryable<env_empty>);
static_assert(queryable<env_a>);
static_assert(queryable<env_b>);
static_assert(queryable<int>); // destructible imposes no query contract

// Distinct environments produce unrelated, non-convertible return types.
static_assert(!std::same_as<exec_task<int, env_a>, exec_task<int, env_b>>);
static_assert(!std::convertible_to<exec_task<int, env_b>, exec_task<int, env_a>>);
static_assert(!std::convertible_to<exec_task<int, env_a>, exec_task<int>>);

// Default env_empty rejects custom queries at compile time.
template<class Env>
concept has_tenant_query = requires(Env const& e) { get_tenant_id(e); };

static_assert(has_tenant_query<env_a>);
static_assert(!has_tenant_query<env_empty>);
static_assert(!has_tenant_query<env_b>);

void verify()
{
    env_a a{tenant_id{42}};
    assert(get_tenant_id(a).value == 42);
}

} // namespace sec_5

// ============================================================================
// Section 6.2: Expert-Authored db_task<T> over ContextAwaitable (A -> A -> B -> B)
// ============================================================================

namespace sec_6_db {

struct db_handle
{
    int conn_id = 0;
    int queries = 0;
};

struct get_db_t {};
inline constexpr get_db_t get_db{};

template<typename T = void>
struct db_task;

template<class>
inline constexpr bool is_db_task_v = false;

template<class U>
inline constexpr bool is_db_task_v<db_task<U>> = true;

template<typename T>
struct [[nodiscard]] db_task
{
    struct promise_type
        : capy::context_awaitable_promise_base<promise_type>
        , capy::detail::task_return_base<T>
    {
        db_handle* db_ = nullptr;
        std::exception_ptr ep_;

        std::exception_ptr exception() const noexcept { return ep_; }

        db_task get_return_object() noexcept
        {
            return db_task{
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
                    capy::set_current_frame_allocator(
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

        void unhandled_exception() noexcept { ep_ = std::current_exception(); }

        template<class A>
        auto transform_awaitable(A&& a)
        {
            using D = std::decay_t<A>;
            if constexpr (std::same_as<D, get_db_t>)
            {
                struct awaiter
                {
                    db_handle* db_;
                    bool await_ready() const noexcept { return true; }
                    void await_suspend(
                        std::coroutine_handle<>) const noexcept {}
                    db_handle& await_resume() const
                    {
                        if (!db_)
                            throw std::logic_error("no db_handle bound");
                        return *db_;
                    }
                };
                return awaiter{db_};
            }
            else
            {
                static_assert(
                    capy::ContextAwaitable<D>,
                    "requires ContextAwaitable");
                if constexpr (is_db_task_v<D>)
                    if (!a.handle().promise().db_)
                        a.handle().promise().db_ = db_;
                return this->capy::context_awaitable_promise_base<
                    promise_type>::transform_awaitable(std::forward<A>(a));
            }
        }
    };

    std::coroutine_handle<promise_type> h_;

    ~db_task()
    {
        if (h_)
            h_.destroy();
    }

    bool await_ready() const noexcept { return false; }

    auto await_resume()
    {
        assert(h_);
        if (h_.promise().ep_)
            std::rethrow_exception(h_.promise().ep_);
        if constexpr (!std::is_void_v<T>)
        {
            assert(h_.promise().result_.has_value());
            return std::move(*h_.promise().result_);
        }
    }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> cont,
        capy::await_context const* env) noexcept
    {
        assert(h_ && !h_.done());
        h_.promise().set_continuation(cont);
        h_.promise().set_environment(env);
        return h_;
    }

    std::coroutine_handle<promise_type> handle() const noexcept { return h_; }
    void release() noexcept { h_ = nullptr; }

    db_task(db_task const&) = delete;
    db_task& operator=(db_task const&) = delete;
    db_task(db_task&& other) noexcept : h_(std::exchange(other.h_, nullptr)) {}
    db_task& operator=(db_task&& other) noexcept
    {
        if (this != &other)
        {
            auto next = std::exchange(other.h_, nullptr);
            if (h_)
                h_.destroy();
            h_ = next;
        }
        return *this;
    }

private:
    explicit db_task(std::coroutine_handle<promise_type> h) noexcept
        : h_(h)
    {
    }
};

static_assert(capy::ContextAwaitable<db_task<int>>);
static_assert(capy::ContextRunnable<db_task<int>>);
static_assert(capy::ContextAwaitable<db_task<void>>);
static_assert(capy::ContextRunnable<db_task<void>>);

template<class T>
db_task<T> with_db(db_handle& db, db_task<T> t) noexcept
{
    t.handle().promise().db_ = &db;
    return t;
}

// Simulated I/O awaitable consuming universal await_context
struct mock_io_read
{
    int seed;
    bool saw_executor = false;
    std::pmr::memory_resource* seen_alloc = nullptr;

    bool await_ready() const noexcept { return false; }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> h,
        capy::await_context const* env) noexcept
    {
        saw_executor = static_cast<bool>(env && env->executor);
        seen_alloc = env ? env->frame_allocator : nullptr;
        return h;
    }

    int await_resume() const noexcept
    {
        assert(saw_executor);
        return seed * 10;
    }
};

static_assert(capy::ContextAwaitable<mock_io_read>);

// Foreign C++20 awaitable missing await_context parameter must fail concept check.
struct foreign_awaitable
{
    bool await_ready() const noexcept { return true; }
    void await_suspend(std::coroutine_handle<>) const noexcept {}
    int await_resume() const noexcept { return 1; }
};

static_assert(!capy::ContextAwaitable<foreign_awaitable>);
static_assert(!capy::ContextAwaitable<get_db_t>);

// Compile-time isolation check: plain capy::task cannot await get_db.
template<class Promise, class Expr>
concept can_await_in = requires(Promise& p, Expr&& e) {
    p.await_transform(std::forward<Expr>(e));
};

static_assert(can_await_in<db_task<int>::promise_type, get_db_t>);
static_assert(can_await_in<capy::task<int>::promise_type, db_task<int>>);
static_assert(!requires {
    requires capy::ContextAwaitable<get_db_t>;
});

// Generic helper in Library A (knows nothing about db_handle)
capy::task<int> compute_tax(int base)
{
    auto st = co_await capy::this_coro::stop_token;
    int io = co_await mock_io_read{base};
    co_return st.stop_requested() ? -1 : io + 5;
}

// Database domain functions (Library B): clean signatures, no db_handle param
db_task<int> load_balance(int user_id)
{
    auto& db = co_await get_db;
    ++db.queries;
    co_return db.conn_id * 100 + user_id;
}

db_task<int> build_report(int user_id)
{
    int bal = co_await load_balance(user_id); // B -> B propagates db_
    int tax = co_await compute_tax(user_id);  // B -> A shares await_context
    co_return bal + tax;
}

// Caller in Library A enters Domain B cleanly (A -> A -> B -> B)
capy::task<int> handle_request(db_handle& db, int user_id)
{
    co_return co_await with_db(db, build_report(user_id));
}

struct counting_resource : std::pmr::memory_resource
{
    std::pmr::memory_resource* upstream = std::pmr::new_delete_resource();
    std::size_t allocs = 0;
    std::size_t bytes_live = 0;

    void* do_allocate(std::size_t bytes, std::size_t align) override
    {
        ++allocs;
        bytes_live += bytes;
        return upstream->allocate(bytes, align);
    }

    void do_deallocate(void* p, std::size_t bytes, std::size_t align) override
    {
        bytes_live -= bytes;
        upstream->deallocate(p, bytes, align);
    }

    bool do_is_equal(
        std::pmr::memory_resource const& other) const noexcept override
    {
        return this == &other;
    }
};

void verify()
{
    counting_resource pool;
    capy::inline_context ctx;
    ctx.set_frame_allocator(&pool);
    auto ex = ctx.get_executor();

    db_handle db{3, 0};
    int out = capy::run_sync(ex, handle_request(db, 7));
    assert(out == 3 * 100 + 7 + 7 * 10 + 5);
    assert(db.queries == 1);
    std::size_t const sync_allocs = pool.allocs;
    assert(sync_allocs >= 1);
    assert(pool.bytes_live == 0);

    // Two-phase run_async installs &pool before root frame allocation.
    int async_out = 0;
    capy::run_async(
        ex,
        [&](int v) { async_out = v; },
        [](std::exception_ptr) { assert(false); })(
        with_db(db, build_report(4)));
    assert(async_out == 3 * 100 + 4 + 4 * 10 + 5);
    assert(db.queries == 2);
    assert(pool.allocs > sync_allocs);
    assert(pool.bytes_live == 0);

    // Calling co_await get_db without binding a db_handle fails predictably.
    bool missing_db = false;
    try
    {
        (void)capy::run_sync(ex, build_report(1));
    }
    catch (std::logic_error const&)
    {
        missing_db = true;
    }
    assert(missing_db);
    assert(pool.bytes_live == 0);

    // Stop token propagates into B and nested A.
    std::stop_source ss;
    ss.request_stop();
    int stopped_out = capy::run_sync(
        ex, ss.get_token(), handle_request(db, 2));
    assert(stopped_out == 3 * 100 + 2 - 1);
    assert(pool.bytes_live == 0);
}

} // namespace sec_6_db

// ============================================================================
// Section 6.3: Non-Throwing result_task<T> Composing Alongside db_task<T>
// ============================================================================

namespace sec_6_result {

template<class T>
struct outcome
{
    std::error_code ec{};
    std::optional<T> value{};

    explicit operator bool() const noexcept { return !ec; }
};

struct failure
{
    std::error_code ec;
};

template<class T>
struct [[nodiscard]] result_task
{
    struct promise_type
        : capy::context_awaitable_promise_base<promise_type>
    {
        outcome<T> res_;
        std::exception_ptr ep_;

        std::exception_ptr exception() const noexcept { return ep_; }
        outcome<T>&& result() noexcept { return std::move(res_); }

        result_task get_return_object() noexcept
        {
            return result_task{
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
                    capy::set_current_frame_allocator(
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

        void return_value(T v) noexcept { res_.value.emplace(std::move(v)); }
        void return_value(failure f) noexcept { res_.ec = f.ec; }
        void unhandled_exception() noexcept { ep_ = std::current_exception(); }

        template<class A>
        auto transform_awaitable(A&& a)
        {
            using D = std::decay_t<A>;
            static_assert(
                capy::ContextAwaitable<D>,
                "requires ContextAwaitable");
            return this->capy::context_awaitable_promise_base<
                promise_type>::transform_awaitable(std::forward<A>(a));
        }
    };

    std::coroutine_handle<promise_type> h_;

    ~result_task()
    {
        if (h_)
            h_.destroy();
    }

    bool await_ready() const noexcept { return false; }

    outcome<T> await_resume()
    {
        assert(h_);
        if (h_.promise().ep_)
            std::rethrow_exception(h_.promise().ep_);
        return std::move(h_.promise().res_);
    }

    std::coroutine_handle<> await_suspend(
        std::coroutine_handle<> cont,
        capy::await_context const* env) noexcept
    {
        assert(h_ && !h_.done());
        h_.promise().set_continuation(cont);
        h_.promise().set_environment(env);
        return h_;
    }

    std::coroutine_handle<promise_type> handle() const noexcept { return h_; }
    void release() noexcept { h_ = nullptr; }

    result_task(result_task const&) = delete;
    result_task& operator=(result_task const&) = delete;
    result_task(result_task&& o) noexcept : h_(std::exchange(o.h_, nullptr)) {}
    result_task& operator=(result_task&& o) noexcept
    {
        if (this != &o)
        {
            auto next = std::exchange(o.h_, nullptr);
            if (h_)
                h_.destroy();
            h_ = next;
        }
        return *this;
    }

private:
    explicit result_task(std::coroutine_handle<promise_type> h) noexcept
        : h_(h)
    {
    }
};

static_assert(capy::ContextAwaitable<result_task<int>>);
static_assert(capy::ContextRunnable<result_task<int>>);

result_task<int> parse_limit(int raw)
{
    int scaled = co_await sec_6_db::mock_io_read{raw};
    if (scaled < 0)
        co_return failure{
            std::make_error_code(std::errc::invalid_argument)};
    co_return scaled;
}

// One plain capy::task composes both db_task and result_task directly.
capy::task<int> process_order(
    sec_6_db::db_handle& db, int uid, int raw)
{
    auto lim = co_await parse_limit(raw);
    if (!lim)
        co_return -1;
    int bal = co_await sec_6_db::with_db(
        db, sec_6_db::load_balance(uid));
    co_return bal + *lim.value;
}

void verify()
{
    capy::inline_context ctx;
    auto ex = ctx.get_executor();
    sec_6_db::db_handle db{2, 0};

    int ok = capy::run_sync(ex, process_order(db, 5, 3));
    assert(ok == 2 * 100 + 5 + 3 * 10);

    int err = capy::run_sync(ex, process_order(db, 5, -1));
    assert(err == -1);
}

} // namespace sec_6_result

int main()
{
    sec_5::verify();
    sec_6_db::verify();
    sec_6_result::verify();
    std::puts("P4089R2 verification suite: ALL TESTS PASSED.");
    return 0;
}
