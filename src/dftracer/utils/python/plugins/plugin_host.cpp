// SPDX-License-Identifier: MIT
#define PY_SSIZE_T_CLEAN
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/internal/lazyframe_handle.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/plugins/host/config.h>
#include <dftracer/utils/plugins/host/plugins.h>
#include <dftracer/utils/plugins/result_registry.h>
#include <dftracer/utils/python/core/call.h>
#include <dftracer/utils/python/core/dict_helpers.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/list_helpers.h>
#include <dftracer/utils/python/core/method.h>
#include <dftracer/utils/python/core/runtime_mixin.h>
#include <dftracer/utils/python/core/seq_helpers.h>
#include <dftracer/utils/python/core/str_helpers.h>
#include <dftracer/utils/python/core/type_helpers.h>
#include <dftracer/utils/python/frame/dataframe.h>
#include <dftracer/utils/python/frame/lazyframe.h>
#include <dftracer/utils/python/plugins/plugin_host.h>
#include <dftracer/utils/python/runtime/runtime.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <dftracer/utils/trace/views/view.h>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <new>
#include <utility>
#include <variant>

using dftracer::utils::python::core::parse_kw;

using namespace dftracer::utils;

namespace {

using dftracer::utils::Runtime;
using dftracer::utils::plugins::NamedResult;
using dftracer::utils::plugins::NamedResultRegistry;
using dftracer::utils::plugins::OwnedDataFrame;
using dftracer::utils::plugins::OwnedLazyFrame;
using dftracer::utils::python::core::parse_seq;
using dftracer::utils::python::core::parse_string_seq;
using plugins::host::ConfigTree;
using plugins::host::PluginRun;
using plugins::host::Plugins;

}  // namespace

namespace dftracer::utils::python::plugins {

// A host object's mutable side: the built set (immutable once constructed) and
// the named results of the most recent run or session.
struct PluginHostState : dftracer::utils::dstd::HeapObject {
    dftracer::utils::dstd::Optional<Plugins> set;
    NamedResultRegistry results;
    // wire id -> attribute name, so a caller indexes results[...] with the
    // plugin's declared name rather than its package-qualified wire identity.
    dftracer::utils::dstd::HashMap<dftracer::utils::dstd::String,
                                   dftracer::utils::dstd::String>
        result_names;
};

}  // namespace dftracer::utils::python::plugins

namespace {

using dftracer::utils::python::plugins::PluginHostState;

PluginHostState* state_of(PluginHostObject* self) {
    return static_cast<PluginHostState*>(self->host_ptr);
}

// The set built at construction. NULL with a Python error set if construction
// did not leave a built set (should not happen: __init__ raises on failure).
const Plugins* built_set(PluginHostObject* self) {
    PluginHostState* st = state_of(self);
    if (!st->set) {
        PyErr_SetString(PyExc_RuntimeError, "Plugins set was not built");
        return nullptr;
    }
    return &*st->set;
}

// Expand any directory in `inputs` to its trace files, index (unless
// disabled), then drive every loaded plugin as a fold over one fused scan.
coro::CoroTask<void> run_host_scan(
    dftracer::utils::coro::Scope& scope,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path> inputs,
    dftracer::utils::dstd::Path index_dir, const Plugins* plugins,
    bool auto_index, PluginRun* out) {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path> files;
    for (const auto& p : inputs) {
        const auto is_dir = dftracer::utils::dstd::fs::is_directory(p);
        if (is_dir.has_value() && *is_dir) {
            dftracer::utils::runtime::fs::FindOptions options;
            options.patterns = dftracer::utils::runtime::fs::names_of(
                dftracer::utils::common::constants::indexer::
                    INPUT_FILE_PATTERNS);
            options.skip_dirs = dftracer::utils::runtime::fs::names_of(
                dftracer::utils::common::constants::indexer::SCAN_SKIP_DIRS);
            options.with_stat = false;
            options.skip_unreadable = true;
            auto found = co_await dftracer::utils::runtime::fs::find_all(
                scope, p, std::move(options));
            auto entries = co_await std::move(found);
            for (auto& e : entries) files.push_back(std::move(e.path));
        } else {
            files.push_back(p);
        }
    }
    std::sort(files.begin(), files.end());
    if (files.empty()) {
        auto failure =
            dftracer::utils::coro::fail_with(dftracer::utils::dstd::Error(
                dftracer::utils::common::ErrorCode::NotFound,
                "no trace files found"));
        co_await failure;
    }

    if (auto_index) {
        auto refreshing =
            dftracer::utils::trace::index::build::ensure_indexes_fresh(
                {}, files, index_dir);
        auto fresh = co_await refreshing;
        co_await std::move(fresh);
    }

    dftracer::utils::dstd::Vector<trace::views::ViewFile> view_files;
    view_files.reserve(files.size());
    for (const auto& f : files) {
        trace::views::ViewFile vf;
        vf.file_path = f;
        vf.index_path = trace::internal::determine_index_path(f, index_dir);
        view_files.push_back(std::move(vf));
    }
    trace::views::View view =
        trace::views::View::from_files(std::move(view_files));
    auto run = co_await plugins->run(view);
    *out = co_await std::move(run);
}

bool collect_inputs(
    PyObject* traces,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path>& out) {
    if (PyUnicode_Check(traces)) {
        const char* s = as_utf8(traces);
        if (!s) return false;
        out.emplace_back(dftracer::utils::dstd::StringView(s));
        return true;
    }
    return dftracer::utils::python::core::parse_path_seq(
        traces, "traces must be a str or list[str]", out);
}

// Convert one emitted result to Python: an opaque blob to bytes, a native
// frame to a DataFrame and a lazy plan to a LazyFrame. Returns a new
// reference, or nullptr with a Python error set.
PyObject* result_to_py(NamedResult& result) {
    if (auto* blob =
            std::get_if<dftracer::utils::dstd::Vector<std::byte>>(&result))
        return PyBytes_FromStringAndSize(
            reinterpret_cast<const char*>(blob->data()),
            static_cast<Py_ssize_t>(blob->size()));
    if (auto* frame = std::get_if<OwnedDataFrame>(&result)) {
        // Adopt the handle's columns into a native DataFrame (shared buffers,
        // zero-copy) and hand it back as a DataFrame; the OwnedDataFrame frees
        // the emptied handle.
        dftu_dataframe* h = frame->get();
        dataframe::DataFrame df;
        std::int32_t n = dftu_dataframe_num_columns(h);
        df.names.reserve(static_cast<std::size_t>(n));
        df.columns.reserve(static_cast<std::size_t>(n));
        for (std::int32_t i = 0; i < n; ++i) {
            const char* nm = dftu_dataframe_column_name(h, i);
            df.names.emplace_back(nm ? nm : "");
            df.columns.emplace_back(
                dataframe::Series{dftu_dataframe_column(h, nm)});
        }
        return dftracer::utils::python::frame::wrap_dataframe(std::move(df));
    }
    if (auto* lazy = std::get_if<OwnedLazyFrame>(&result)) {
        // Move the plan out into the native Python LazyFrame wrapper; the
        // OwnedLazyFrame frees the emptied handle. The plan must be
        // self-contained (see the emit_lazyframe contract).
        dataframe::LazyFrame lf =
            std::move(dataframe::lazyframe_handle_unwrap(lazy->get()));
        return dftracer::utils::python::frame::wrap_lazyframe(std::move(lf));
    }
    PyErr_SetString(PyExc_RuntimeError, "plugin emitted an unknown result");
    return nullptr;
}

PyObject* results_to_dict(PluginHostState* st) {
    PyObject* d = PyDict_New();
    if (!d) return nullptr;
    for (auto& [wire_name, result] : st->results.results()) {
        PyObject* val = result_to_py(result);
        if (!val) {
            Py_DECREF(d);
            return nullptr;
        }
        auto it = st->result_names.find(wire_name);
        const char* key = it != st->result_names.end() ? it->second.c_str()
                                                       : wire_name.c_str();
        if (PyDict_SetItemString(d, key, val) < 0) {
            Py_DECREF(val);
            Py_DECREF(d);
            return nullptr;
        }
        Py_DECREF(val);
    }
    return d;
}

PyObject* ph_new(PyTypeObject* type, PyObject*, PyObject*) {
    PluginHostObject* self = (PluginHostObject*)type->tp_alloc(type, 0);
    if (!self) return nullptr;
    self->runtime_obj = nullptr;
    self->host_ptr = new PluginHostState();
    return (PyObject*)self;
}

void ph_dealloc(PluginHostObject* self) {
    delete state_of(self);
    Py_XDECREF(self->runtime_obj);
    Py_TYPE(self)->tp_free((PyObject*)self);
}

bool parse_result_names(
    PyObject* obj,
    dftracer::utils::dstd::HashMap<dftracer::utils::dstd::String,
                                   dftracer::utils::dstd::String>& out) {
    if (!obj || obj == Py_None) return true;
    if (!PyDict_Check(obj)) {
        PyErr_SetString(PyExc_TypeError, "result_names must be a dict or None");
        return false;
    }
    PyObject *key = nullptr, *value = nullptr;
    Py_ssize_t pos = 0;
    while (PyDict_Next(obj, &pos, &key, &value)) {
        const char* k = as_utf8(key);
        const char* v = k ? as_utf8(value) : nullptr;
        if (!k || !v) {
            if (!PyUnicode_Check(key) || !PyUnicode_Check(value))
                PyErr_SetString(PyExc_TypeError,
                                "result_names keys and values must be str");
            return false;
        }
        out.emplace(k, v);
    }
    return true;
}

// __init__(specs, result_names=None, runtime=None): specs is a sequence of
// (path, config_json_or_None) pairs; config_json is a JSON object string (the
// Python wrapper serializes a dict). Builds the set now - dlopen, the ABI
// gate, and capability resolution all run here, so a load/symbol/ABI/
// capability failure raises ImportError from the constructor.
int ph_init(PluginHostObject* self, PyObject* args, PyObject* kwds) {
    PyObject* specs = nullptr;
    PyObject* result_names_obj = nullptr;
    PyObject* runtime_arg = nullptr;
    if (!parse_kw<"O|OO">(args, kwds, {"specs", "result_names", "runtime"},
                          &specs, &result_names_obj, &runtime_arg))
        return -1;
    if (bind_runtime_arg(self, runtime_arg) != 0) return -1;

    PluginHostState* st = state_of(self);
    if (!parse_result_names(result_names_obj, st->result_names)) return -1;

    Plugins::Builder builder;
    PyObject* iter = PyObject_GetIter(specs);
    if (!iter) return -1;
    PyObject* item;
    while ((item = PyIter_Next(iter)) != nullptr) {
        const char* path = nullptr;
        const char* config_json = nullptr;
        bool ok = PyArg_ParseTuple(item, "s|z", &path, &config_json) != 0;
        if (ok) {
            if (config_json) {
                auto tree = ConfigTree::from_json_string(config_json);
                if (tree) {
                    builder.add(dftracer::utils::dstd::Path(
                                    dftracer::utils::dstd::StringView(path)),
                                std::move(*tree));
                } else {
                    PyErr_SetString(
                        dftracer::utils::python::core::g_dft_value_error
                            ? dftracer::utils::python::core::g_dft_value_error
                            : PyExc_ValueError,
                        tree.error().c_str());
                    ok = false;
                }
            } else {
                builder.add(dftracer::utils::dstd::Path(
                    dftracer::utils::dstd::StringView(path)));
            }
        }
        Py_DECREF(item);
        if (!ok) {
            Py_DECREF(iter);
            return -1;
        }
    }
    Py_DECREF(iter);
    if (PyErr_Occurred()) return -1;

    auto built = builder.build();
    if (!built) {
        PyErr_SetString(
            PyExc_ImportError,
            dftracer::utils::dstd::String(built.error().message()).c_str());
        return -1;
    }
    st->set.emplace(std::move(*built));
    return 0;
}

// run(traces, index_dir=None, auto_index=True) -> (results, stats). Drives the
// fused scan with the GIL released.
PyObject* ph_run(PluginHostObject* self, PyObject* args, PyObject* kwds) {
    PyObject* traces = nullptr;
    const char* index_dir = nullptr;
    int auto_index = 1;
    if (!parse_kw<"O|zp">(args, kwds, {"traces", "index_dir", "auto_index"},
                          &traces, &index_dir, &auto_index))
        return nullptr;

    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path> inputs;
    if (!collect_inputs(traces, inputs)) return nullptr;

    Runtime* rt = resolve_runtime(self);
    const Plugins* plugins = built_set(self);
    if (!plugins) return nullptr;
    dftracer::utils::dstd::Path index_dir_s{
        dftracer::utils::dstd::StringView(index_dir ? index_dir : "")};
    PluginRun run;
    if (!run_blocking([&] {
            dftracer::utils::python::core::py_unwrap(
                rt->submit(dftracer::utils::coro::with_scope(
                               [&](dftracer::utils::coro::Scope& scope) {
                                   return run_host_scan(
                                       scope, std::move(inputs),
                                       std::move(index_dir_s), plugins,
                                       auto_index != 0, &run);
                               }),
                           "plugin-host-run")
                    .get());
        }))
        return nullptr;

    PyObject* stats_dict = PyDict_New();
    if (!stats_dict) return nullptr;
    if (dict_set_i64(stats_dict, "events_scanned",
                     (long long)run.stats.events_scanned) < 0 ||
        dict_set_i64(stats_dict, "events_matched",
                     (long long)run.stats.events_matched) < 0) {
        Py_DECREF(stats_dict);
        return nullptr;
    }

    PluginHostState* st = state_of(self);
    st->results = std::move(run.results);
    PyObject* results_dict = results_to_dict(st);
    if (!results_dict) {
        Py_DECREF(stats_dict);
        return nullptr;
    }
    return Py_BuildValue("NN", results_dict, stats_dict);
}

// Set dict[key] to a new Python list of `items`; false with the Python error
// set on failure.
bool dict_set_list(
    PyObject* d, const char* key,
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::String> items) {
    return dict_set_steal(d, key, str_list_from(items)) == 0;
}

struct ListField {
    const char* key;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>
        Plugins::PluginInfo::* member;
};

constexpr ListField LIST_FIELDS[] = {
    {"provides", &Plugins::PluginInfo::provides},
    {"consumes", &Plugins::PluginInfo::consumes},
    {"ops", &Plugins::PluginInfo::ops},
    {"udfs", &Plugins::PluginInfo::udfs},
    {"udafs", &Plugins::PluginInfo::udafs},
    {"states", &Plugins::PluginInfo::states},
    {"providers", &Plugins::PluginInfo::providers},
    {"nodes", &Plugins::PluginInfo::nodes},
    {"index_extensions", &Plugins::PluginInfo::index_extensions},
    {"file_formats", &Plugins::PluginInfo::file_formats},
    {"sinks", &Plugins::PluginInfo::sinks},
    {"reads", &Plugins::PluginInfo::reads},
    {"config_keys", &Plugins::PluginInfo::config_keys}};

// describe() -> list[dict]: one plain dict per loaded plugin, in registration
// order. The Python wrapper turns each into a typed PluginInfo record.
PyObject* ph_describe(PluginHostObject* self, PyObject*) {
    const Plugins* plugins = built_set(self);
    if (!plugins) return nullptr;
    auto infos = plugins->describe();

    PyObject* out = PyList_New(0);
    if (!out) return nullptr;
    for (const auto& info : infos) {
        PyObject* d = PyDict_New();
        if (!d) {
            Py_DECREF(out);
            return nullptr;
        }
        // A failed insert leaves the Python error set; `ok` carries it out.
        bool ok = dict_set_str(d, "path", info.path.c_str()) == 0 &&
                  dict_set_u64(d, "abi_version", info.abi_version) == 0 &&
                  dict_set_bool(d, "has_plan_duql", info.has_plan_duql) == 0 &&
                  dict_set_bool(d, "has_fold", info.has_fold) == 0;
        for (const ListField& field : LIST_FIELDS) {
            if (!ok) break;
            ok = dict_set_list(d, field.key, info.*field.member);
        }
        if (!ok || PyList_Append(out, d) < 0) {
            Py_DECREF(d);
            Py_DECREF(out);
            return nullptr;
        }
        Py_DECREF(d);
    }
    return out;
}

PyMethodDef ph_methods[] = {
    {"describe", DFTRACER_UTILS_PYCFUNCTION(ph_describe), METH_NOARGS,
     "describe() -> list[dict]: one record per loaded plugin, in registration "
     "order, naming every kind it registered (ops, udfs, udafs, states, "
     "providers, nodes, index_extensions, file_formats, sinks) and whether it "
     "carries a fold."},
    {"run", DFTRACER_UTILS_PYCFUNCTION(ph_run), METH_VARARGS | METH_KEYWORDS,
     "run(traces, index_dir=None, auto_index=True) -> (dict, dict): fold every "
     "plugin over one fused scan. Returns ({name: bytes | DataFrame | "
     "LazyFrame}, "
     "{events_scanned, events_matched})."},
    {nullptr, nullptr, 0, nullptr}};

}  // namespace

PyTypeObject PluginHostType = {
    .ob_base = PyVarObject_HEAD_INIT(nullptr, 0).tp_name =
        "dftracer.utils.dftracer_utils_ext.Plugins",
    .tp_basicsize = sizeof(PluginHostObject),
    .tp_dealloc = (destructor)ph_dealloc,
    .tp_flags = Py_TPFLAGS_DEFAULT,
    .tp_doc = "Load and run compiled DFTracer plugins over trace files.",
    .tp_methods = ph_methods,
    .tp_init = (initproc)ph_init,
    .tp_new = ph_new,
};

int dftracer::utils::python::plugins::init_plugin_host(PyObject* m) {
    return register_type(m, &PluginHostType, "Plugins");
}

PyObject* dftracer::utils::python::plugins::plugin_host_results_dict(
    PyObject* host) {
    if (!PyObject_TypeCheck(host, &PluginHostType)) {
        PyErr_SetString(PyExc_TypeError, "expected a Plugins instance");
        return nullptr;
    }
    return results_to_dict(state_of((PluginHostObject*)host));
}

const plugins::host::Plugins*
dftracer::utils::python::plugins::plugin_host_plugins(PyObject* host) {
    if (!PyObject_TypeCheck(host, &PluginHostType)) {
        PyErr_SetString(PyExc_TypeError, "expected a Plugins instance");
        return nullptr;
    }
    return built_set((PluginHostObject*)host);
}

dftracer::utils::plugins::NamedResultRegistry*
dftracer::utils::python::plugins::plugin_host_results(PyObject* host) {
    if (!PyObject_TypeCheck(host, &PluginHostType)) {
        PyErr_SetString(PyExc_TypeError, "expected a Plugins instance");
        return nullptr;
    }
    return &state_of((PluginHostObject*)host)->results;
}
