// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_RUNTIME_TASK_HANDLE_H
#define DFTRACER_UTILS_PYTHON_RUNTIME_TASK_HANDLE_H

#include <Python.h>
#include <dftracer/utils/common/typedefs.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/stop_token.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/gil.h>
#include <dftracer/utils/runtime/runtime.h>

#include <atomic>
#include <condition_variable>
#include <mutex>
#include <utility>

namespace dftracer::utils::python::runtime {

/// Call before a native thread that does not hold the GIL takes it. False once
/// the interpreter exits: the thread must then not touch Python. After true,
/// call @ref leave_python when the GIL is released again.
bool enter_python();
void leave_python();

/// Calls `fn()` with the GIL held, and takes it first on a thread that has
/// none. It does nothing once the interpreter exits: `fn` is not called, and a
/// thread that wanted to let go of Python objects leaves them to the process
/// exit.
template <typename Fn>
void with_gil(Fn &&fn) {
    if (!Py_IsInitialized()) return;
    if (core::holds_gil()) {
        fn();
        return;
    }
    if (!enter_python()) return;
    PyGILState_STATE gil = PyGILState_Ensure();
    fn();
    PyGILState_Release(gil);
    leave_python();
}

/// The type-erased completion of a native task, shared by the Python handle
/// and the task that fills it. The task stores its result here and marks the
/// state done on the worker that ran it, so a handle dropped before the end
/// only drops its reference and the task finishes on its own. Nothing waits on
/// a thread: blocking calls wait on a condition variable and done callbacks run
/// on the worker that finished the task.
///
/// A task that fails with a Python exception (a plan builder that raised) keeps
/// that exception here. Each get() raises the same exception object, and the
/// last owner of the state lets it go, with the GIL taken for it.
class AsyncState {
   public:
    virtual ~AsyncState();

    /// Blocks until the task ends. Call it with the GIL released.
    void wait();
    bool done() const { return done_.load(std::memory_order_acquire); }
    /// Converts the finished task's result, or sets the Python exception and
    /// gives null. Call it with the GIL held, after wait().
    virtual PyObject *to_python() = 0;

    /// Shows the exception the state owns to the collector, for the tp_traverse
    /// of the handle: the exception can reach the handle through its traceback,
    /// and the collector must see that cycle. It shows nothing while the task
    /// runs, because a worker may be taking the exception then.
    ///
    /// It never shows the handle that add_callback holds or the callbacks it
    /// queued: a running task owns them until it ends, as a thread owns what
    /// it runs on. Showing them would let the collector free a pending handle
    /// that only its own callback holds, and the callback would be lost. They
    /// are released when the task ends, and a cycle through them is then
    /// plain garbage.
    int traverse(visitproc visit, void *arg) const {
        return done() ? owned_.traverse(visit, arg) : 0;
    }
    /// Lets go of the exception for the tp_clear of the handle, once the task
    /// has ended. The GIL must be held.
    void clear() {
        if (done()) owned_.release();
    }

    /// Asks the task to stop. It then ends with a Cancelled error.
    void cancel() { stop_.request_stop(runtime_->executor()); }

    /// Queues `fn` to be called as `fn(handle)` when the task ends, on the
    /// pool worker that finishes it, which takes the GIL for the call. A slow
    /// callback holds that worker. False when the task has ended, and the
    /// caller runs `fn` itself. Call it with the GIL held.
    bool add_callback(PyObject *handle, PyObject *fn);

    const dstd::String &name() const { return name_; }
    common::TaskIndex id() const { return id_.load(std::memory_order_relaxed); }
    void set_id(common::TaskIndex id) {
        id_.store(id, std::memory_order_relaxed);
    }
    const coro::StopSource &stop() const { return stop_; }

    /// Ends the state with `error` when the runtime refused the task.
    virtual void refuse(dstd::Error error) = 0;

   protected:
    AsyncState(dstd::String name, coro::StopSource stop,
               dstd::SharedPtr<Runtime> runtime)
        : name_(std::move(name)),
          stop_(std::move(stop)),
          runtime_(std::move(runtime)) {}

    /// Marks the state done, wakes the waiters and runs the callbacks. Called
    /// once, after the result is stored.
    void finish();

    /// Takes the Python exception that `error` stands for, if any. Call it
    /// before @ref finish; it needs no GIL.
    void own_exception(const dstd::Error &error) { owned_.claim(error); }
    /// Sets the Python exception for the failed task: the one it owns, or else
    /// the one `error` maps to. The GIL must be held.
    void raise_error(const dstd::Error &error) const {
        core::set_py_error(error, owned_);
    }

   private:
    dstd::String name_;
    std::atomic<common::TaskIndex> id_{-1};
    coro::StopSource stop_;
    dstd::SharedPtr<Runtime> runtime_;

    std::mutex mutex_;
    std::condition_variable ended_;
    std::atomic<bool> done_{false};
    dstd::Vector<PyObject *> callbacks_;
    PyObject *owner_{nullptr};
    core::OwnedException owned_;
};

/// The state of a task that gives a @ref coro::TaskResult of `T`. `Convert` is
/// called as `PyObject *(coro::TaskResult<T> &)` with the GIL held, for a task
/// that gave a value, and may move the value out. For an error the state sets
/// the Python exception itself and `Convert` is not called.
template <typename T, typename Convert>
class TypedAsyncState final : public AsyncState {
   public:
    TypedAsyncState(dstd::String name, Convert convert, coro::StopSource stop,
                    dstd::SharedPtr<Runtime> runtime)
        : AsyncState(std::move(name), std::move(stop), std::move(runtime)),
          convert_(std::move(convert)) {}

    PyObject *to_python() override {
        if (!*result_) {
            raise_error(result_->error());
            return nullptr;
        }
        return convert_(*result_);
    }

    void complete(coro::TaskResult<T> result) {
        result_.emplace(std::move(result));
        result_->discard();
        if (!*result_) own_exception(result_->error());
        finish();
    }

    void refuse(dstd::Error error) override {
        if (!done())
            complete(coro::TaskResult<T>(
                dstd::Unexpected<dstd::Error>(std::move(error))));
    }

   private:
    Convert convert_;
    dstd::Optional<coro::TaskResult<T>> result_;
};

/// Runs `task` linked to `token` and stores how it ended in `state`. It never
/// throws, so an error or a stop reaches the state as a value.
template <typename T, typename Convert>
coro::CoroTask<void> run_into_state(
    dstd::SharedPtr<TypedAsyncState<T, Convert>> state, coro::CoroTask<T> task,
    coro::StopToken token) {
    auto linked = coro::with_stop_token(std::move(task), std::move(token));
    auto settled = co_await coro::settle(std::move(linked));
    if (settled.error) {
        state->complete(coro::TaskResult<T>(
            dstd::Unexpected<dstd::Error>(std::move(*settled.error))));
    } else if (settled.stopped) {
        state->complete(coro::TaskResult<T>(
            dstd::Unexpected<dstd::Error>(coro::detail::stopped_error())));
    } else {
        state->complete(coro::TaskResult<T>(std::move(*settled.value)));
    }
}

/// A new Python TaskHandle over `state`, or null with a Python error set.
PyObject *new_task_handle(dstd::SharedPtr<AsyncState> state);

/// Starts `task` on `runtime` and returns a Python TaskHandle that converts its
/// result with `convert`. The task owns its inputs; the handle can be dropped
/// before it ends.
template <typename T, typename Convert>
PyObject *submit_task_handle(dstd::SharedPtr<Runtime> runtime,
                             coro::CoroTask<T> task, dstd::StringView name,
                             Convert convert) {
    coro::StopSource stop;
    auto state = dstd::make_shared<TypedAsyncState<T, Convert>>(
        dstd::String(name), std::move(convert), stop, runtime);
    auto submitted = runtime->submit(
        run_into_state<T, Convert>(state, std::move(task), stop.token()), name);
    state->set_id(submitted.id);
    if (submitted.done()) {
        auto ended = submitted.future.get();
        if (!ended) state->refuse(ended.error());
    }
    return new_task_handle(std::move(state));
}

int init_task_handle(PyObject *m);

}  // namespace dftracer::utils::python::runtime

#endif  // DFTRACER_UTILS_PYTHON_RUNTIME_TASK_HANDLE_H
