// SPDX-License-Identifier: MIT
#include <dftracer/utils/dstd/no_destructor.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/errc.h>
#include <dftracer/utils/python/core/errors.h>

#include <atomic>
#include <mutex>
#include <new>
#include <stdexcept>
#include <utility>

namespace dftracer::utils::python::core {

PyObject *g_dft_error = nullptr;
PyObject *g_dft_value_error = nullptr;
PyObject *g_dft_not_found_error = nullptr;
PyObject *g_dft_io_error = nullptr;
PyObject *g_dft_parse_error = nullptr;
PyObject *g_dft_compression_error = nullptr;
PyObject *g_dft_duql_error = nullptr;
PyObject *g_dft_reader_error = nullptr;
PyObject *g_dft_indexer_error = nullptr;
PyObject *g_dft_pipeline_error = nullptr;
PyObject *g_dft_aggregation_error = nullptr;

namespace {

// Create exception "dftracer.utils.dftracer_utils_ext.<short_name>", register
// it on m, and keep a strong ref in *slot.
int add_exc(PyObject *m, const char *short_name, PyObject *base,
            PyObject **slot) {
    dstd::String qualified("dftracer.utils.dftracer_utils_ext.");
    qualified.append(short_name);
    PyObject *exc = PyErr_NewException(qualified.c_str(), base, nullptr);
    if (exc == nullptr) return -1;
    Py_INCREF(exc);  // keep one strong ref in *slot in addition to the module's
    if (PyModule_AddObject(m, short_name, exc) < 0) {
        Py_DECREF(exc);  // undo AddObject's intended steal
        Py_DECREF(exc);  // undo our INCREF
        return -1;
    }
    *slot = exc;
    return 0;
}

}  // namespace

int init_py_errors(PyObject *m) {
    if (add_exc(m, "DFTUtilsError", PyExc_RuntimeError, &g_dft_error) < 0)
        return -1;
    struct ErrorSpec {
        const char *name;
        PyObject **slot;
        PyObject **extra_base;
    };
    const ErrorSpec specs[] = {
        {"DFTUtilsValueError", &g_dft_value_error, &PyExc_ValueError},
        {"DFTUtilsNotFoundError", &g_dft_not_found_error, &PyExc_KeyError},
        {"DFTUtilsIOError", &g_dft_io_error, nullptr},
        {"DFTUtilsParseError", &g_dft_parse_error, nullptr},
        {"DFTUtilsCompressionError", &g_dft_compression_error, nullptr},
        {"DFTUtilsDuqlError", &g_dft_duql_error, nullptr},
        {"DFTUtilsReaderError", &g_dft_reader_error, nullptr},
        {"DFTUtilsIndexerError", &g_dft_indexer_error, nullptr},
        {"DFTUtilsPipelineError", &g_dft_pipeline_error, nullptr},
        {"DFTUtilsAggregationError", &g_dft_aggregation_error, nullptr},
    };
    for (const ErrorSpec &spec : specs) {
        PyObject *bases = spec.extra_base == nullptr
                              ? nullptr
                              : PyTuple_Pack(2, g_dft_error, *spec.extra_base);
        if (spec.extra_base != nullptr && bases == nullptr) return -1;
        const int status = add_exc(
            m, spec.name, bases != nullptr ? bases : g_dft_error, spec.slot);
        Py_XDECREF(bases);
        if (status < 0) return -1;
    }
    // KeyError.__str__ quotes the message; keep the plain one.
    PyObject *plain_str =
        PyObject_GetAttrString(PyExc_BaseException, "__str__");
    if (plain_str == nullptr) return -1;
    const int str_status =
        PyObject_SetAttrString(g_dft_not_found_error, "__str__", plain_str);
    Py_DECREF(plain_str);
    return str_status < 0 ? -1 : 0;
}

PyObject *py_error_type_for(common::ErrorCode code) {
    switch (code) {
        case common::ErrorCode::InvalidArgument:
            return g_dft_value_error;
        case common::ErrorCode::NotFound:
            return g_dft_not_found_error;
        case common::ErrorCode::NoSpace:
        case common::ErrorCode::Io:
            return g_dft_io_error;
        case common::ErrorCode::Parse:
            return g_dft_parse_error;
        case common::ErrorCode::Compression:
            return g_dft_compression_error;
        case common::ErrorCode::Duql:
            return g_dft_duql_error;
        case common::ErrorCode::Reader:
            return g_dft_reader_error;
        case common::ErrorCode::Indexer:
            return g_dft_indexer_error;
        case common::ErrorCode::Pipeline:
            return g_dft_pipeline_error;
        case common::ErrorCode::Aggregation:
            return g_dft_aggregation_error;
        case common::ErrorCode::Unknown:
        case common::ErrorCode::Internal:
        case common::ErrorCode::MemoryBudgetExceeded:
            return g_dft_error;
    }
    return g_dft_error;
}

PyObject *py_error_type_for(const dftracer::utils::dstd::Error &error) {
    // Domain-specific types take precedence over the portable-condition map.
    if (error.domain().id == dftracer::utils::duql::ERROR_DOMAIN.id)
        return g_dft_duql_error;
    if (error.condition() == dftracer::utils::dstd::Condition::OutOfMemory)
        return PyExc_MemoryError;
    return py_error_type_for(common::errorcode_of(error));
}

namespace {

std::atomic<bool> g_exit_cancel{false};
std::atomic<unsigned long> g_exit_thread{0};

bool set_exit_cancel(const dftracer::utils::dstd::Error &error) {
    if (!error.is(dftracer::utils::dstd::Condition::Cancelled) ||
        !g_exit_cancel.load(std::memory_order_acquire) ||
        PyThread_get_thread_ident() ==
            g_exit_thread.load(std::memory_order_relaxed)) {
        return false;
    }
    // Bare, so its code is 0. A subclass or a message would be printed.
    PyErr_SetNone(PyExc_SystemExit);
    return true;
}

}  // namespace

namespace {

// A Python exception that a callback raised, kept until the error that stands
// for it reaches Python. The error is held too: while it is, the block of its
// message is alive, so the address of the message names it and no other.
struct HeldException {
    dstd::Error error;
    PyObject *type = nullptr;
    PyObject *value = nullptr;
    PyObject *trace = nullptr;
};

struct HeldExceptions {
    std::mutex mutex;
    dstd::Vector<HeldException> items;
};

// The cap is for an error that nobody claims and that never reaches Python.
constexpr std::size_t MAX_HELD_EXCEPTIONS = 32;

HeldExceptions &held_exceptions() {
    static dstd::NoDestructor<HeldExceptions> held;
    return *held;
}

const char *message_key(const dstd::Error &error) {
    return error.message().data();
}

// The references go outside the lock: letting go of one can run Python code.
void release(HeldException &held) {
    Py_XDECREF(held.type);
    Py_XDECREF(held.value);
    Py_XDECREF(held.trace);
    held.type = held.value = held.trace = nullptr;
}

// Removes the exception that `error` stands for from the list and gives it.
// Empty when it stands for none.
dstd::Optional<HeldException> take_held(const dstd::Error &error) {
    dstd::Optional<HeldException> found;
    const char *key = message_key(error);
    if (key == nullptr) return found;
    HeldExceptions &held = held_exceptions();
    std::lock_guard<std::mutex> lock(held.mutex);
    for (auto it = held.items.begin(); it != held.items.end(); ++it) {
        if (message_key(it->error) != key) continue;
        found = std::move(*it);
        held.items.erase(it);
        break;
    }
    return found;
}

// Raises the exception that `error` stands for, once. False when it stands
// for none.
bool raise_held(const dstd::Error &error) {
    dstd::Optional<HeldException> found = take_held(error);
    if (!found) return false;
    PyErr_Restore(found->type, found->value, found->trace);
    return true;
}

}  // namespace

dftracer::utils::dstd::Error take_py_exception(
    dftracer::utils::dstd::StringView fallback) {
    PyObject *type = nullptr;
    PyObject *value = nullptr;
    PyObject *trace = nullptr;
    PyErr_Fetch(&type, &value, &trace);
    PyErr_NormalizeException(&type, &value, &trace);
    PyObject *str = value != nullptr ? PyObject_Str(value) : nullptr;
    const char *text = str != nullptr ? PyUnicode_AsUTF8(str) : nullptr;
    if (text == nullptr) PyErr_Clear();
    dstd::Error error = dstd::Error::from_format<"{}">(
        dstd::Condition::InvalidArgument,
        text != nullptr ? dstd::StringView(text) : fallback);
    Py_XDECREF(str);
    HeldException taken{error, type, value, trace};
    if (type == nullptr || message_key(error) == nullptr) {
        release(taken);
        return error;
    }
    dstd::Optional<HeldException> evicted;
    {
        HeldExceptions &held = held_exceptions();
        std::lock_guard<std::mutex> lock(held.mutex);
        if (held.items.size() >= MAX_HELD_EXCEPTIONS) {
            evicted = std::move(held.items.front());
            held.items.erase(held.items.begin());
        }
        held.items.push_back(std::move(taken));
    }
    if (evicted) release(*evicted);
    return error;
}

bool OwnedException::claim(const dstd::Error &error) {
    dstd::Optional<HeldException> found = take_held(error);
    if (!found) return false;
    type_ = std::exchange(found->type, nullptr);
    value_ = std::exchange(found->value, nullptr);
    trace_ = std::exchange(found->trace, nullptr);
    return true;
}

bool OwnedException::raise() const {
    if (type_ == nullptr) return false;
    Py_INCREF(type_);
    Py_XINCREF(value_);
    Py_XINCREF(trace_);
    PyErr_Restore(type_, value_, trace_);
    return true;
}

void OwnedException::release() {
    Py_XDECREF(std::exchange(type_, nullptr));
    Py_XDECREF(std::exchange(value_, nullptr));
    Py_XDECREF(std::exchange(trace_, nullptr));
}

void mark_exit_cancel() noexcept {
    g_exit_thread.store(PyThread_get_thread_ident(), std::memory_order_relaxed);
    g_exit_cancel.store(true, std::memory_order_release);
}

void set_py_error(const dftracer::utils::dstd::Error &error) {
    if (set_exit_cancel(error)) return;
    if (raise_held(error)) return;
    PyErr_SetString(py_error_type_for(error), error.c_str());
}

void set_py_error(const dftracer::utils::dstd::Error &error,
                  const OwnedException &owned) {
    if (set_exit_cancel(error)) return;
    if (owned.raise()) return;
    set_py_error(error);
}

void set_typed_py_error(const std::exception &e) {
    if (const auto *de = dynamic_cast<const PyErrorException *>(&e)) {
        if (set_exit_cancel(de->error())) return;
        if (raise_held(de->error())) return;
        PyErr_SetString(py_error_type_for(de->error()), e.what());
    } else if (dynamic_cast<const std::invalid_argument *>(&e)) {
        PyErr_SetString(g_dft_value_error, e.what());
    } else if (dynamic_cast<const std::out_of_range *>(&e)) {
        PyErr_SetString(PyExc_KeyError, e.what());
    } else if (dynamic_cast<const std::bad_alloc *>(&e)) {
        PyErr_NoMemory();
    } else {
        PyErr_SetString(g_dft_error, e.what());
    }
}

}  // namespace dftracer::utils::python::core
