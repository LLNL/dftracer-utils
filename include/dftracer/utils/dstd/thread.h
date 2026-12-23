// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DSTD_THREAD_H
#define DFTRACER_UTILS_DSTD_THREAD_H

#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/expected.h>
#include <dftracer/utils/dstd/hasher.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <pthread.h>

#include <cerrno>
#include <cstddef>
#include <cstring>
#include <type_traits>
#include <utility>

namespace dftracer::utils::dstd {

/**
 * @brief A thread on pthread_create whose start block comes from
 * memory::detail::allocate, so it counts in the memory budget.
 *
 * The destructor joins a thread that is still joinable, so a Thread never
 * ends the process the way a joinable std::thread does. The constructor ends
 * the process when the thread cannot be created. A caller that can go on
 * without the thread uses @ref try_start.
 */
class Thread {
   public:
    /// Names a thread for comparison, as std::thread::id does.
    class Id {
       public:
        Id() noexcept = default;
        bool operator==(const Id& other) const noexcept;
        bool operator!=(const Id& other) const noexcept {
            return !(*this == other);
        }
        /// Ids that compare equal hash equal. The empty id hashes to 0.
        std::size_t hash() const noexcept;

       private:
        friend class Thread;
        explicit Id(pthread_t handle) noexcept : handle_(handle), set_(true) {}
        pthread_t handle_{};
        bool set_{false};
    };

    Thread() noexcept = default;

    /// Runs `fn()` on a new thread. A non-empty `name` is the name a debugger
    /// and `top -H` show, cut to 15 bytes on Linux. A non-zero `stack_size` in
    /// bytes is rounded up to the page size and the system minimum, and zero
    /// keeps the system default (512 KiB on macOS, often 8 MiB on Linux).
    template <class Fn>
        requires std::is_invocable_v<std::decay_t<Fn>&>
    explicit Thread(Fn&& fn, StringView name = {}, std::size_t stack_size = 0) {
        using Body = std::decay_t<Fn>;
        auto start = dstd::make_unique<Start<Body>>(std::forward<Fn>(fn), name);
        launch(&Start<Body>::run, start.get(), stack_size);
        (void)start.release();
    }

    /// Like the constructor, but a thread that cannot be created, or whose
    /// start block the heap refuses, is an error.
    template <class Fn>
        requires std::is_invocable_v<std::decay_t<Fn>&>
    static Expected<Thread, Error> try_start(Fn&& fn, StringView name = {},
                                             std::size_t stack_size = 0) {
        using Body = std::decay_t<Fn>;
        void* raw = memory::detail::try_allocate(sizeof(Start<Body>),
                                                 alignof(Start<Body>));
        if (raw == nullptr) return Unexpected(make_error(ENOMEM));
        UniquePtr<Start<Body>> start(
            ::new (raw) Start<Body>(std::forward<Fn>(fn), name));
        Thread t;
        const int rc = t.create(&Start<Body>::run, start.get(), stack_size);
        if (rc != 0) return Unexpected(make_error(rc));
        (void)start.release();
        return t;
    }

    Thread(Thread&& other) noexcept
        : handle_(other.handle_), joinable_(other.joinable_) {
        other.joinable_ = false;
    }
    /// Joins the thread this one held before taking `other`.
    Thread& operator=(Thread&& other) noexcept;
    Thread(const Thread&) = delete;
    Thread& operator=(const Thread&) = delete;

    ~Thread() { join(); }

    bool joinable() const noexcept { return joinable_; }
    /// Waits for the thread to end. Does nothing when not joinable.
    void join() noexcept;
    /// Lets the thread run on alone. Its body must not use anything that ends
    /// before the process does.
    void detach() noexcept;

    Id id() const noexcept { return joinable_ ? Id(handle_) : Id(); }
    static Id current_id() noexcept { return Id(pthread_self()); }
    /// Hardware threads the machine reports, 0 when it cannot tell.
    static unsigned hardware_concurrency() noexcept;

   private:
    // The name is kept cut, as the system keeps it, so a start allocates
    // only its own block.
    static constexpr std::size_t NAME_MAX_BYTES = 15;

    template <class Body>
    struct Start {
        Body body;
        char name[NAME_MAX_BYTES];
        std::size_t name_size;
        Start(Body&& b, StringView n) : body(std::move(b)) { keep_name(n); }
        Start(const Body& b, StringView n) : body(b) { keep_name(n); }

        void keep_name(StringView n) noexcept {
            name_size = n.size() < NAME_MAX_BYTES ? n.size() : NAME_MAX_BYTES;
            if (name_size != 0) std::memcpy(name, n.data(), name_size);
        }

        static void run(void* raw) {
            UniquePtr<Start> self(static_cast<Start*>(raw));
            if (self->name_size != 0)
                set_current_name(StringView(self->name, self->name_size));
            self->body();
        }
    };

    static void set_current_name(StringView name) noexcept;
    static Error make_error(int rc);
    void launch(void (*run)(void*), void* arg, std::size_t stack_size);
    int create(void (*run)(void*), void* arg, std::size_t stack_size) noexcept;

    pthread_t handle_{};
    bool joinable_{false};
};

template <>
struct Hash<Thread::Id> {
    using is_avalanching = void;
    std::size_t operator()(const Thread::Id& id) const noexcept {
        return id.hash();
    }
};

}  // namespace dftracer::utils::dstd

#endif  // DFTRACER_UTILS_DSTD_THREAD_H
