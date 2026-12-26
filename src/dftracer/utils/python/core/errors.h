// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_CORE_ERRORS_H
#define DFTRACER_UTILS_PYTHON_CORE_ERRORS_H

#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/python/core/error_exception.h>

#include <exception>

namespace dftracer::utils::python::core {

// Typed Python exception objects
extern PyObject *g_dft_error;              // DFTUtilsError (base)
extern PyObject *g_dft_value_error;        // DFTUtilsValueError
extern PyObject *g_dft_not_found_error;    // DFTUtilsNotFoundError
extern PyObject *g_dft_io_error;           // DFTUtilsIOError
extern PyObject *g_dft_parse_error;        // DFTUtilsParseError
extern PyObject *g_dft_compression_error;  // DFTUtilsCompressionError
extern PyObject *g_dft_duql_error;         // DFTUtilsDuqlError
extern PyObject *g_dft_reader_error;       // DFTUtilsReaderError
extern PyObject *g_dft_indexer_error;      // DFTUtilsIndexerError
extern PyObject *g_dft_pipeline_error;     // DFTUtilsPipelineError
extern PyObject *g_dft_aggregation_error;  // DFTUtilsAggregationError

// Register the exception hierarchy on module `m`. Returns 0 on success, or -1
// with a Python error set.
int init_py_errors(PyObject *m);

// Map a coarse ErrorCode to its Python exception type (borrowed reference).
// Falls back to the DFTUtilsError base for UNKNOWN/INTERNAL.
PyObject *py_error_type_for(dftracer::utils::common::ErrorCode code);
/// Domain-aware: maps a domain error (e.g. the duql domain) to its Python
/// type, falling back to the portable-condition map.
PyObject *py_error_type_for(const dftracer::utils::dstd::Error &error);

// Set the current Python error from a caught C++ exception. PyErrorException
// maps by its error, std::invalid_argument to DFTUtilsValueError,
// std::out_of_range to KeyError, std::bad_alloc to MemoryError and anything
// else to the DFTUtilsError base. DFTUtilsValueError also derives from
// ValueError and DFTUtilsNotFoundError from KeyError (with the plain message
// as its str), so `except ValueError` and `except KeyError` keep catching them.
void set_typed_py_error(const std::exception &e);

// Set the current Python error from an error value, with the Python type
// py_error_type_for chooses for it.
void set_py_error(const dftracer::utils::dstd::Error &error);

/// An error for the Python exception that is pending on this thread: the
/// exception is taken and cleared, and its message is the error's. The
/// exception is kept, so that set_py_error and set_typed_py_error raise it as
/// it was (its own type, KeyboardInterrupt and SystemExit as themselves, its
/// traceback) when this error, or a copy of it, reaches Python; each exception
/// is raised once. An owner that outlives the error claims it with
/// @ref OwnedException. An exception that nobody claims goes with the last copy
/// of its error. `fallback` is the message of an exception that has none to
/// read. The GIL must be held.
dftracer::utils::dstd::Error take_py_exception(
    dftracer::utils::dstd::StringView fallback);

/// Lets go of the exceptions whose error went before anything raised them. The
/// interpreter calls it soon after such an error went, and the exit hook calls
/// it last. The GIL must be held.
void free_dropped_exceptions();

/// The Python exception that one owner keeps for an error that
/// @ref take_py_exception made: it leaves the error and lives as long as its
/// owner. The owner raises the same exception object as often as it likes.
class OwnedException {
   public:
    OwnedException() = default;
    OwnedException(const OwnedException &) = delete;
    OwnedException &operator=(const OwnedException &) = delete;
    /// The references are not let go here: call @ref release first, or they
    /// stay until the process ends.
    ~OwnedException() = default;

    /// Takes the exception that `error`, or a copy of it, stands for out of it.
    /// False when it stands for none. Call it once on an empty
    /// object. It needs no GIL, and it does not touch a reference count.
    bool claim(const dftracer::utils::dstd::Error &error);
    bool empty() const { return type_ == nullptr; }
    /// Sets the exception as the pending one, the same object each time. False
    /// when empty. The GIL must be held.
    bool raise() const;
    /// Lets go of the references. The GIL must be held.
    void release();
    /// Shows the references to the collector, for the tp_traverse of the owner.
    int traverse(visitproc visit, void *arg) const {
        Py_VISIT(type_);
        Py_VISIT(value_);
        Py_VISIT(trace_);
        return 0;
    }

   private:
    PyObject *type_ = nullptr;
    PyObject *value_ = nullptr;
    PyObject *trace_ = nullptr;
};

/// Like @ref set_py_error, but raises the exception that `owned` holds in
/// place of the one that `error` stands for. An empty `owned` changes nothing.
void set_py_error(const dftracer::utils::dstd::Error &error,
                  const OwnedException &owned);

/// Marks that an exit handler on this thread is about to cancel work that
/// other threads wait for. From then on, both setters above raise a cancelled
/// error as a bare SystemExit on any other thread: those threads are daemon
/// threads, and threading ends a thread on exactly SystemExit without writing
/// to stderr, which the interpreter flushes as it exits.
void mark_exit_cancel() noexcept;

}  // namespace dftracer::utils::python::core

#endif  // DFTRACER_UTILS_PYTHON_CORE_ERRORS_H
