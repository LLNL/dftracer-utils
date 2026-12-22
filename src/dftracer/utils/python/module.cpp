// SPDX-License-Identifier: MIT
#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/logging.h>
#include <dftracer/utils/common/memory_budget.h>
#include <dftracer/utils/common/memory_config.h>
#include <dftracer/utils/common/versions.h>
#include <dftracer/utils/common/worker_share.h>
#include <dftracer/utils/dataframe/lazy/cursors.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/memory/config.h>
#include <dftracer/utils/memory/detail/manager.h>
#include <dftracer/utils/plugins/abi_version.h>
#include <dftracer/utils/python/core/arrow_batch_capsule.h>
#include <dftracer/utils/python/core/arrow_stream_capsule.h>
#include <dftracer/utils/python/core/call.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/method.h>
#include <dftracer/utils/python/formats/bind.h>
#include <dftracer/utils/python/frame/columnar_eval.h>
#include <dftracer/utils/python/frame/dataframe.h>
#include <dftracer/utils/python/frame/lazyframe.h>
#include <dftracer/utils/python/frame/op_runner.h>
#include <dftracer/utils/python/frame/ops.h>
#include <dftracer/utils/python/frame/series.h>
#include <dftracer/utils/python/frame/udf_python.h>
#include <dftracer/utils/python/index/batch_indexer.h>
#include <dftracer/utils/python/index/index.h>
#include <dftracer/utils/python/index/indexer.h>
#include <dftracer/utils/python/plugins/plugin_host.h>
#include <dftracer/utils/python/runtime/runtime.h>
#include <dftracer/utils/python/runtime/task_handle.h>
#include <dftracer/utils/python/store/store.h>
#include <dftracer/utils/python/trace/distribution.h>
#include <dftracer/utils/python/trace/streaming_iterator.h>
#include <dftracer/utils/python/trace/table_codec.h>
#include <dftracer/utils/python/trace/trace_viewer.h>
#include <dftracer/utils/python/trace/trace_writer.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/system_metrics.h>

namespace {

PyObject* py_set_log_level(PyObject*, PyObject* args) {
    const char* name = nullptr;
    if (!PyArg_ParseTuple(args, "s", &name)) return nullptr;
    auto lvl = dftracer::utils::common::logger::level_from_name(name);
    if (!lvl) {
        PyErr_Format(PyExc_ValueError, "invalid log level: '%s'", name);
        return nullptr;
    }
    dftracer::utils::common::logger::set_level(*lvl);
    Py_RETURN_NONE;
}

PyObject* py_get_log_level(PyObject*, PyObject*) {
    return PyUnicode_FromString(dftracer::utils::common::logger::level_name(
        dftracer::utils::common::logger::level()));
}

PyObject* py_set_log_color(PyObject*, PyObject* args) {
    const char* mode = nullptr;
    if (!PyArg_ParseTuple(args, "s", &mode)) return nullptr;
    const dftracer::utils::dstd::StringView m(mode);
    dftracer::utils::common::logger::ColorMode cm;
    if (m == "auto") {
        cm = dftracer::utils::common::logger::ColorMode::Auto;
    } else if (m == "always") {
        cm = dftracer::utils::common::logger::ColorMode::Always;
    } else if (m == "never") {
        cm = dftracer::utils::common::logger::ColorMode::Never;
    } else {
        PyErr_Format(PyExc_ValueError,
                     "invalid color mode: '%s' (auto|always|never)", mode);
        return nullptr;
    }
    dftracer::utils::common::logger::set_color(cm);
    Py_RETURN_NONE;
}

PyObject* py_memory_budget_advice(PyObject*, PyObject* args, PyObject* kwds) {
    unsigned long long required = 0, available = 0;
    if (!dftracer::utils::python::core::parse_kw<"K|K:_memory_budget_advice">(
            args, kwds, {"required_bytes", "available_bytes"}, &required,
            &available))
        return nullptr;
    const auto a = dftracer::utils::common::memory_budget_advice(
        static_cast<std::size_t>(required),
        static_cast<std::size_t>(available));
    const dftracer::utils::dstd::String warning =
        dftracer::utils::common::format_memory_budget_warning(a);
    return Py_BuildValue(
        "(OKKKKs)", a.fits ? Py_True : Py_False,
        (unsigned long long)a.required_bytes, (unsigned long long)a.peak_bytes,
        (unsigned long long)a.available_bytes,
        (unsigned long long)a.suggested_nodes, warning.c_str());
}

// _worker_share(workers, pin=False) -> (threads, io_threads, memory_budget)
PyObject* py_worker_share(PyObject*, PyObject* args) {
    unsigned long long workers = 0;
    int pin = 0;
    if (!PyArg_ParseTuple(args, "K|p:_worker_share", &workers, &pin))
        return nullptr;
    const auto share = dftracer::utils::common::worker_share(
        static_cast<std::size_t>(workers), pin != 0);
    if (!share) {
        dftracer::utils::python::core::set_py_error(share.error());
        return nullptr;
    }
    return Py_BuildValue("(KKK)", (unsigned long long)share->threads,
                         (unsigned long long)share->io_threads,
                         (unsigned long long)share->memory_budget);
}

// _apply_worker_share(threads, io_threads, memory_budget) -> None: the memory
// budget takes `memory_budget`, and the process runtime, when it exists, takes
// the thread counts (a runtime made later reads the environment).
PyObject* py_apply_worker_share(PyObject*, PyObject* args) {
    unsigned long long threads = 0, io_threads = 0, memory_budget = 0;
    if (!PyArg_ParseTuple(args, "KKK:_apply_worker_share", &threads,
                          &io_threads, &memory_budget))
        return nullptr;
    auto config = dftracer::utils::common::memory_config_from_env();
    if (!config) {
        dftracer::utils::python::core::set_py_error(config.error());
        return nullptr;
    }
    config->budget = static_cast<std::size_t>(memory_budget);
    dftracer::utils::memory::configure(*config);
    if (auto rt = dftracer::utils::peek_default_runtime()) {
        dftracer::utils::RuntimeSettings settings;
        settings.threads = static_cast<std::size_t>(threads);
        settings.io_threads = static_cast<std::size_t>(io_threads);
        rt->configure(settings);
    }
    Py_RETURN_NONE;
}

// _process_memory_budget() -> int: the memory budget now in effect, in bytes.
PyObject* py_process_memory_budget(PyObject*, PyObject*) {
    return PyLong_FromSize_t(dftracer::utils::memory::config().budget);
}

// _group_by_spills() -> int: the group-bys that wrote their states to disk.
PyObject* py_group_by_spills(PyObject*, PyObject*) {
    return PyLong_FromUnsignedLongLong(
        dftracer::utils::dataframe::lazy_internal::group_by_spills());
}

PyObject* py_set_fatal_fd(PyObject*, PyObject* args) {
    int fd = 0;
    if (!PyArg_ParseTuple(args, "i", &fd)) return nullptr;
    dftracer::utils::memory::detail::set_fatal_fd(fd);
    Py_RETURN_NONE;
}

// scan_file(path, index_dir="", format="") -> LazyFrame: a deferred scan over
// `path`, planned by the reader that claims it, or by the one `format` names.
// `index_dir` names the index directory that lets the scan skip chunks; empty
// means the index beside the file. A file no reader claims, a tie between two,
// or an unknown format is an error the plan keeps and collect() returns.
PyObject* py_scan_file(PyObject*, PyObject* args) {
    const char* path = nullptr;
    const char* index_dir = "";
    const char* format = "";
    if (!PyArg_ParseTuple(args, "s|ss", &path, &index_dir, &format))
        return nullptr;
    if (!dftracer::utils::python::core::ensure_plugins()) return nullptr;
    return dftracer::utils::python::frame::wrap_lazyframe(
        dftracer::utils::dataframe::LazyFrame::scan_file(
            dftracer::utils::dstd::StringView(path),
            dftracer::utils::dstd::StringView(index_dir),
            dftracer::utils::dstd::StringView(format)));
}

// _load_plugin(path) / _unload_plugin(path): the process-wide plugin set of
// dftracer.utils.load_plugin. An error of either names the path.
PyObject* py_load_plugin(PyObject*, PyObject* args) {
    const char* path = nullptr;
    if (!PyArg_ParseTuple(args, "s", &path)) return nullptr;
    if (!dftracer::utils::python::core::ensure_plugins()) return nullptr;
    return dftracer::utils::python::core::guard([&]() -> PyObject* {
        dftracer::utils::python::core::py_unwrap(
            dftracer::utils::plugins::host::load_plugin(path));
        Py_RETURN_NONE;
    });
}

PyObject* py_unload_plugin(PyObject*, PyObject* args) {
    const char* path = nullptr;
    if (!PyArg_ParseTuple(args, "s", &path)) return nullptr;
    return dftracer::utils::python::core::guard([&]() -> PyObject* {
        dftracer::utils::python::core::py_unwrap(
            dftracer::utils::plugins::host::unload_plugin(path));
        Py_RETURN_NONE;
    });
}

// _bind_types(*, Series=None, DataFrame=None, LazyFrame=None,
// TraceViewer=None): the Python classes the native factories build. Each is
// checked to derive from its native type; one that is not given keeps the
// native type.
PyObject* py_bind_types(PyObject*, PyObject* args, PyObject* kwds) {
    PyObject* given[4] = {};
    if (!dftracer::utils::python::core::parse_kw<"|$OOOO">(
            args, kwds, {"Series", "DataFrame", "LazyFrame", "TraceViewer"},
            &given[0], &given[1], &given[2], &given[3]))
        return nullptr;
    const TypeBinding bindings[4] = {
        dftracer::utils::python::frame::series_binding(),
        dftracer::utils::python::frame::dataframe_binding(),
        dftracer::utils::python::frame::lazyframe_binding(),
        dftracer::utils::python::trace::trace_viewer_binding()};
    for (int i = 0; i < 4; ++i)
        if (given[i] && !check_binding(bindings[i], given[i])) return nullptr;
    for (int i = 0; i < 4; ++i)
        if (given[i]) bind_type(bindings[i], given[i]);
    Py_RETURN_NONE;
}

PyMethodDef dftracer_utils_methods[] = {
    {"_bind_types", DFTRACER_UTILS_PYCFUNCTION(py_bind_types),
     METH_VARARGS | METH_KEYWORDS,
     "_bind_types(*, Series=None, DataFrame=None, LazyFrame=None, "
     "TraceViewer=None) -> None\n\n"
     "Make the native factories build these Python subclasses of the native\n"
     "types, so a native method returns the public class."},
    {"_load_plugin", py_load_plugin, METH_VARARGS,
     "_load_plugin(path: str) -> None\n\n"
     "Load the plugin at `path` into the process, or join it if loaded."},
    {"_unload_plugin", py_unload_plugin, METH_VARARGS,
     "_unload_plugin(path: str) -> None\n\n"
     "End one _load_plugin of `path`; an error while a scan through one of "
     "its\n"
     "formats is open."},
    {"scan_file", py_scan_file, METH_VARARGS,
     "scan_file(path: str, index_dir: str = '', format: str = '') -> "
     "LazyFrame\n\n"
     "A deferred scan over `path`, read by the reader that claims it (a "
     "plugin\n"
     "file format, or the built-in trace reader) or by the one `format` "
     "names.\n"
     "Nothing runs until collect(), which returns the error of a file no\n"
     "format claims."},
    {"_memory_budget_advice",
     DFTRACER_UTILS_PYCFUNCTION(py_memory_budget_advice),
     METH_VARARGS | METH_KEYWORDS,
     "_memory_budget_advice(required_bytes, available_bytes=0) -> tuple\n\n"
     "(fits, required_bytes, peak_bytes, available_bytes, suggested_nodes,\n"
     "warning); dftracer.utils.memory_budget_advice wraps it."},
    {"_worker_share", py_worker_share, METH_VARARGS,
     "_worker_share(workers: int, pin: bool = False) -> tuple[int, int, "
     "int]\n\n"
     "(threads, io_threads, memory_budget) of one of `workers` processes."},
    {"_apply_worker_share", py_apply_worker_share, METH_VARARGS,
     "_apply_worker_share(threads: int, io_threads: int, memory_budget: int) "
     "-> None\n\n"
     "Set the memory budget and the process runtime's thread counts."},
    {"_process_memory_budget", py_process_memory_budget, METH_NOARGS,
     "_process_memory_budget() -> int\n\nThe memory budget in effect, bytes."},
    {"_group_by_spills", py_group_by_spills, METH_NOARGS,
     "_group_by_spills() -> int\n\nHow many group-bys of this process wrote "
     "their states to disk."},
    {"_set_fatal_fd", py_set_fatal_fd, METH_VARARGS,
     "_set_fatal_fd(fd: int) -> None\n\n"
     "Write the text of a native abort to `fd` in place of stderr."},
    {"set_log_level", py_set_log_level, METH_VARARGS,
     "set_log_level(level: str) -> None\n\n"
     "Set the C++ logger level (trace|debug|info|warn|error|off)."},
    {"get_log_level", py_get_log_level, METH_NOARGS,
     "get_log_level() -> str\n\nReturn the current C++ logger level."},
    {"set_log_color", py_set_log_color, METH_VARARGS,
     "set_log_color(mode: str) -> None\n\n"
     "Set the logger color mode (auto|always|never)."},
    {NULL, NULL, 0, NULL},
};

}  // namespace

static PyModuleDef dftracer_utils_module = {
    PyModuleDef_HEAD_INIT,
    "dftracer_utils_ext",                        /* m_name */
    "DFTracer utils module with indexer, reader, "
    "and utility bindings",                      /* m_doc */
    -1,                                          /* m_size */
    dftracer_utils_methods,                      /* m_methods */
    NULL,                                        /* m_slots */
    NULL,                                        /* m_traverse */
    NULL,                                        /* m_clear */
    NULL                                         /* m_free */
};

PyMODINIT_FUNC PyInit_dftracer_utils_ext(void);  // declared before use

PyMODINIT_FUNC PyInit_dftracer_utils_ext(void) {
    PyObject* m;
    // numpy and pandas may still hold blocks of ours when the interpreter
    // exits.
    dftracer::utils::memory::detail::set_exit_check(false);
    m = PyModule_Create(&dftracer_utils_module);
    if (m == NULL) return NULL;
    // The aggregation CF shard count, so distributed callers split the shard
    // space without hardcoding it (single source of truth).
    PyModule_AddIntConstant(
        m, "NUM_SHARDS",
        dftracer::utils::trace::index::schemas::dft::agg::AGG_KEY_NUM_SHARDS);
    // A JIT plugin built in a source tree stamps this version, so it matches
    // the host it is loaded into.
    if (PyModule_AddIntConstant(m, "PLUGIN_ABI_VERSION",
                                DFTRACER_UTILS_PLUGIN_ABI_VERSION) < 0)
        return NULL;
    // The dftu.table format the writers and readers speak.
    if (PyModule_AddStringConstant(m, "TABLE_FORMAT_VERSION",
                                   DFTRACER_UTILS_TABLE_FORMAT_VERSION_STRING) <
        0)
        return NULL;
    {
        const auto& patterns =
            dftracer::utils::common::constants::indexer::INPUT_FILE_PATTERNS;
        constexpr std::size_t pattern_count =
            sizeof(patterns) / sizeof(patterns[0]);
        PyObject* t = PyTuple_New(static_cast<Py_ssize_t>(pattern_count));
        if (!t) return NULL;
        for (std::size_t i = 0; i < pattern_count; ++i) {
            PyObject* s = PyUnicode_FromString(patterns[i]);
            if (!s) {
                Py_DECREF(t);
                return NULL;
            }
            PyTuple_SET_ITEM(t, static_cast<Py_ssize_t>(i), s);
        }
        if (PyModule_AddObject(m, "INPUT_FILE_PATTERNS", t) < 0) {
            Py_DECREF(t);
            return NULL;
        }
    }
    // Configure the C++ logger for the extension: picks up
    // DFTRACER_UTILS_LOG_LEVEL and auto color (on only when stderr is a TTY),
    // matching the CLI binaries. Without this the logger runs on bare defaults.
    dftracer::utils::common::logger::init();
    if (auto configured = dftracer::utils::common::configure_memory_from_env();
        !configured) {
        PyErr_SetString(PyExc_ImportError, configured.error().format().c_str());
        return NULL;
    }
    using Init = int (*)(PyObject*);
    static constexpr Init INITS[] = {
        dftracer::utils::python::core::init_py_errors,
        dftracer::utils::python::index::init_checkpoint_indexer,
        dftracer::utils::python::index::init_indexer,
        dftracer::utils::python::runtime::init_task_handle,
        dftracer::utils::python::runtime::init_runtime,
        dftracer::utils::python::store::init_store,
        dftracer::utils::python::formats::init_formats,
        dftracer::utils::python::core::init_arrow_batch_capsule,
        dftracer::utils::python::trace::init_arrow_streaming_iterator,
        dftracer::utils::python::core::init_arrow_batch_stream,
        dftracer::utils::python::trace::init_trace_viewer,
        dftracer::utils::python::trace::init_trace_writer,
        dftracer::utils::python::trace::init_table_codec,
        dftracer::utils::python::plugins::init_plugin_host,
        dftracer::utils::python::frame::init_op_runner,
        dftracer::utils::python::frame::init_ops,
        dftracer::utils::python::index::init_index,
        dftracer::utils::python::trace::init_distribution,
        dftracer::utils::python::frame::init_series,
        dftracer::utils::python::frame::init_dataframe,
        dftracer::utils::python::frame::init_lazyframe,
        dftracer::utils::python::frame::init_columnar_eval,
        dftracer::utils::python::frame::init_udf_python};
    for (Init init : INITS)
        if (init(m) < 0) return NULL;
    return m;
}
