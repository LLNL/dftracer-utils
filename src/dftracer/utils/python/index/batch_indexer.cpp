// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/coro/task.h>
#include <dftracer/utils/coro/when_all.h>
#include <dftracer/utils/dstd/hash/hash_combine.h>
#include <dftracer/utils/dstd/hash_map.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/string_intern.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/transparent_string_hash.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/duql/query.h>
#include <dftracer/utils/fileio/file_helpers.h>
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
#include <dftracer/utils/python/index/batch_indexer.h>
#include <dftracer/utils/python/index/indexer.h>
#include <dftracer/utils/python/runtime/runtime.h>
#include <dftracer/utils/python/runtime/task_handle.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/resolve_and_build.h>
#include <dftracer/utils/trace/index/build/resolver.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer_factory.h>
#include <dftracer/utils/trace/index/indexer.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/record_schema.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/system_metrics.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>

#include <algorithm>
#include <chrono>
#include <cstdio>

using dftracer::utils::python::core::guard;
using dftracer::utils::python::core::parse_kw;

using namespace dftracer::utils;

using dftracer::utils::Runtime;
using namespace dftracer::utils::trace::index::build;
using namespace dftracer::utils::trace::index::schemas::dft::agg;

// ---------------------------------------------------------------------------
// BatchIndexer - directory-level indexer with resolve/build pattern
// ---------------------------------------------------------------------------

static void Indexer_dealloc(IndexerObject* self) {
    Py_XDECREF(self->runtime_obj);
    Py_XDECREF(self->files);
    Py_XDECREF(self->index_dir);
    Py_XDECREF(self->group_keys);
    Py_XDECREF(self->bloom_fields);
    Py_XDECREF(self->extensions);
    Py_XDECREF(self->schema);
    Py_XDECREF(self->format);
    Py_XDECREF(self->summaries);
    Py_TYPE(self)->tp_free((PyObject*)self);
}

static PyObject* Indexer_new(PyTypeObject* type, PyObject*, PyObject*) {
    IndexerObject* self = (IndexerObject*)type->tp_alloc(type, 0);
    if (self) {
        self->runtime_obj = nullptr;
        self->files = nullptr;
        self->index_dir = nullptr;
        self->require_checkpoint = 1;
        self->require_bloom = 1;
        self->build_bloom = 1;
        self->bloom_fields = nullptr;
        self->extensions = nullptr;
        self->memory_budget = 0;
        self->schema = nullptr;
        self->format = nullptr;
        self->summaries = nullptr;
        self->false_positive_rate = ChunkIndexerConfig{}.false_positive_rate;
        self->expected_entries =
            ChunkIndexerConfig{}.expected_entries_per_chunk;
        self->path_budget = ChunkIndexerConfig{}.path_budget;
        self->stats_share = ChunkIndexerConfig{}.stats_share;
        self->auto_max_distinct = ChunkIndexerConfig{}.auto_max_distinct;
        self->time_interval_ms = 1000.0;
        self->group_keys = nullptr;
        self->compute_percentiles = 1;
        self->group_by_file = 1;
        self->checkpoint_size = dftracer::utils::common::constants::indexer::
            DEFAULT_CHECKPOINT_SIZE;
        self->parallelism = 0;
    }
    return (PyObject*)self;
}

static int Indexer_init(IndexerObject* self, PyObject* args, PyObject* kwds) {
    PyObject* files_arg = nullptr;
    const char* index_dir = "";
    int require_checkpoint = 1;
    int require_bloom = 1;
    int build_bloom = 1;
    double time_interval_ms = 1000.0;
    PyObject* group_keys_obj = Py_None;
    int compute_percentiles = 1;
    int group_by_file = 1;
    Py_ssize_t checkpoint_size = static_cast<Py_ssize_t>(
        dftracer::utils::common::constants::indexer::DEFAULT_CHECKPOINT_SIZE);
    Py_ssize_t parallelism = 0;
    PyObject* runtime_arg = nullptr;
    PyObject* bloom_fields_obj = Py_None;
    double false_positive_rate = self->false_positive_rate;
    Py_ssize_t expected_entries =
        static_cast<Py_ssize_t>(self->expected_entries);
    Py_ssize_t path_budget = static_cast<Py_ssize_t>(self->path_budget);
    double stats_share = self->stats_share;
    Py_ssize_t auto_max_distinct =
        static_cast<Py_ssize_t>(self->auto_max_distinct);
    PyObject* extensions_obj = Py_None;
    unsigned long long memory_budget = 0;
    PyObject* schema_obj = Py_None;
    PyObject* format_obj = Py_None;
    PyObject* summaries_obj = Py_None;

    if (!dftracer::utils::python::core::ensure_plugins()) return -1;
    if (!parse_kw<"O|spppdOppnnOOdnndnOKOOO">(
            args, kwds,
            {"files",
             "index_dir",
             "require_checkpoint",
             "require_bloom",
             "build_bloom",
             "time_interval_ms",
             "group_keys",
             "compute_percentiles",
             "group_by_file",
             "checkpoint_size",
             "parallelism",
             "runtime",
             "bloom_fields",
             "false_positive_rate",
             "expected_entries",
             "path_budget",
             "stats_share",
             "auto_max_distinct",
             "extensions",
             "memory_budget",
             "schema",
             "format",
             "summaries"},
            &files_arg, &index_dir, &require_checkpoint, &require_bloom,
            &build_bloom, &time_interval_ms, &group_keys_obj,
            &compute_percentiles, &group_by_file, &checkpoint_size,
            &parallelism, &runtime_arg, &bloom_fields_obj, &false_positive_rate,
            &expected_entries, &path_budget, &stats_share, &auto_max_distinct,
            &extensions_obj, &memory_budget, &schema_obj, &format_obj,
            &summaries_obj)) {
        return -1;
    }
    if (!(false_positive_rate > 0.0 && false_positive_rate < 1.0)) {
        PyErr_SetString(PyExc_ValueError,
                        "false_positive_rate must be in (0, 1)");
        return -1;
    }
    if (expected_entries <= 0) {
        PyErr_SetString(PyExc_ValueError, "expected_entries must be > 0");
        return -1;
    }
    if (auto_max_distinct <= 0) {
        PyErr_SetString(PyExc_ValueError, "auto_max_distinct must be > 0");
        return -1;
    }
    if (path_budget < 0) {
        PyErr_SetString(PyExc_ValueError, "path_budget must be >= 0");
        return -1;
    }
    if (!(stats_share > 0.0 && stats_share <= 1.0)) {
        PyErr_SetString(PyExc_ValueError, "stats_share must be in (0, 1]");
        return -1;
    }
    self->path_budget = static_cast<std::size_t>(path_budget);
    self->stats_share = stats_share;
    self->auto_max_distinct = static_cast<std::size_t>(auto_max_distinct);
    if (bloom_fields_obj != Py_None) {
        dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> check;
        if (!dftracer::utils::python::core::parse_string_seq(
                bloom_fields_obj, "bloom_fields must be a sequence of str",
                check))
            return -1;
        Py_INCREF(bloom_fields_obj);
        self->bloom_fields = bloom_fields_obj;
    }
    self->memory_budget = memory_budget;
    if (schema_obj != Py_None) {
        if (!PyUnicode_Check(schema_obj)) {
            PyErr_SetString(PyExc_TypeError, "schema must be a str or None");
            return -1;
        }
        Py_INCREF(schema_obj);
        Py_XSETREF(self->schema, schema_obj);
    }
    if (format_obj != Py_None) {
        if (!PyUnicode_Check(format_obj)) {
            PyErr_SetString(PyExc_TypeError, "format must be a str or None");
            return -1;
        }
        Py_INCREF(format_obj);
        Py_XSETREF(self->format, format_obj);
    }
    if (summaries_obj != Py_None) {
        if (!PyDict_Check(summaries_obj)) {
            PyErr_SetString(PyExc_TypeError,
                            "summaries must be a dict of path to a list of "
                            "summary names, or None");
            return -1;
        }
        Py_INCREF(summaries_obj);
        Py_XSETREF(self->summaries, summaries_obj);
    }
    self->false_positive_rate = false_positive_rate;
    self->expected_entries = static_cast<std::size_t>(expected_entries);
    if (extensions_obj != Py_None) {
        dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> check;
        if (!dftracer::utils::python::core::parse_string_seq(
                extensions_obj, "extensions must be a sequence of str", check))
            return -1;
        Py_INCREF(extensions_obj);
        Py_XSETREF(self->extensions, extensions_obj);
    }

    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> input_paths;
    if (!dftracer::utils::python::core::parse_trace_files(files_arg,
                                                          input_paths))
        return -1;
    if (input_paths.empty()) {
        PyErr_SetString(PyExc_ValueError, "files must name at least one path");
        return -1;
    }

    if (bind_runtime_arg(self, runtime_arg) != 0) return -1;

    self->index_dir = PyUnicode_FromString(index_dir);
    self->require_checkpoint = require_checkpoint;
    self->require_bloom = require_bloom;
    self->build_bloom = build_bloom;
    self->time_interval_ms = time_interval_ms;
    self->compute_percentiles = compute_percentiles;
    self->group_by_file = group_by_file;
    self->checkpoint_size = static_cast<std::size_t>(checkpoint_size);
    self->parallelism = static_cast<std::size_t>(parallelism);

    self->files = PyList_New(static_cast<Py_ssize_t>(input_paths.size()));
    if (!self->files) return -1;
    for (std::size_t i = 0; i < input_paths.size(); ++i) {
        PyObject* item = PyUnicode_FromString(input_paths[i].c_str());
        if (!item) return -1;
        PyList_SET_ITEM(self->files, static_cast<Py_ssize_t>(i), item);
    }

    // Store group_keys
    if (group_keys_obj && group_keys_obj != Py_None) {
        Py_INCREF(group_keys_obj);
        self->group_keys = group_keys_obj;
    } else {
        self->group_keys = nullptr;
    }

    return 0;
}

// The args fields the bloom tier covers, as the index names them. False with
// a Python error set when bloom_fields holds a non-str.
static bool requested_bloom_fields(
    IndexerObject* self,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>& out) {
    if (!self->bloom_fields) {
        out.clear();
        return true;
    }
    out.clear();
    if (!dftracer::utils::python::core::parse_string_seq(
            self->bloom_fields, "bloom_fields must be a sequence of str", out))
        return false;
    return true;
}

static Runtime* get_batch_indexer_runtime(IndexerObject* self) {
    if (self->runtime_obj) {
        return ((RuntimeObject*)self->runtime_obj)->runtime.get();
    }
    return dftracer::utils::python::runtime::get_default_runtime();
}

static AggregationConfig build_aggregation_config(IndexerObject* self) {
    AggregationConfig config;
    config.time_interval_us =
        static_cast<std::uint64_t>(self->time_interval_ms * 1000.0);

    if (self->group_keys && PyList_Check(self->group_keys)) {
        Py_ssize_t n = PyList_Size(self->group_keys);
        for (Py_ssize_t i = 0; i < n; i++) {
            const char* s = as_utf8(PyList_GetItem(self->group_keys, i));
            if (s) config.extra_group_keys.emplace_back(s);
        }
    }

    config.compute_percentiles = self->compute_percentiles != 0;
    config.group_by_file = self->group_by_file != 0;
    return config;
}

static dftracer::utils::dstd::Optional<
    dftracer::utils::trace::index::IndexerOptions>
indexer_options(IndexerObject* self) {
    dftracer::utils::trace::index::IndexerOptions o;
    const char* index_dir = as_utf8(self->index_dir);
    o.index_dir = dstd::Path(dstd::StringView(index_dir ? index_dir : ""));
    o.checkpoint_size = self->checkpoint_size;
    o.parallelism = self->parallelism;
    o.checkpoints = self->require_checkpoint;
    o.aggregation = build_aggregation_config(self);
    o.runtime = get_batch_indexer_runtime(self);
    o.memory_budget = self->memory_budget;
    if (self->schema) {
        const char* p = as_utf8(self->schema);
        o.schema = p ? p : "";
    }
    if (self->format) {
        const char* p = as_utf8(self->format);
        o.format = p ? p : "";
    }
    if (self->summaries) {
        PyObject* key = nullptr;
        PyObject* value = nullptr;
        Py_ssize_t pos = 0;
        while (PyDict_Next(self->summaries, &pos, &key, &value)) {
            const char* path = PyUnicode_Check(key) ? as_utf8(key) : nullptr;
            if (!path) {
                if (!PyErr_Occurred())
                    PyErr_SetString(PyExc_TypeError,
                                    "summaries keys must be str paths");
                return dftracer::utils::dstd::nullopt;
            }
            dftracer::utils::trace::index::SummaryChoice choice;
            choice.path = path;
            if (PyUnicode_Check(value)) {
                PyErr_SetString(PyExc_TypeError,
                                "summaries values must be lists of str, not "
                                "a str");
                return dftracer::utils::dstd::nullopt;
            }
            if (!dftracer::utils::python::core::parse_string_seq(
                    value, "summaries values must be sequences of str",
                    choice.summaries))
                return dftracer::utils::dstd::nullopt;
            o.summaries.push_back(std::move(choice));
        }
    }
    if (!self->build_bloom) {
        o.bloom.reset();
        return o;
    }
    auto& b = *o.bloom;
    if (!requested_bloom_fields(self, b.fields))
        return dftracer::utils::dstd::nullopt;
    b.required = self->require_bloom;
    b.false_positive_rate = self->false_positive_rate;
    b.path_budget = self->path_budget;
    b.stats_share = self->stats_share;
    b.auto_max_distinct = self->auto_max_distinct;
    b.expected_entries_per_chunk = self->expected_entries;
    if (self->extensions) o.extensions.clear();
    if (self->extensions &&
        !dftracer::utils::python::core::parse_string_seq(
            self->extensions, "extensions must be a sequence of str",
            o.extensions))
        return dftracer::utils::dstd::nullopt;
    return o;
}

static dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>
indexer_paths(IndexerObject* self) {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> paths;
    if (self->files && PyList_Check(self->files)) {
        Py_ssize_t n = PyList_Size(self->files);
        for (Py_ssize_t i = 0; i < n; i++) {
            const char* s = as_utf8(PyList_GetItem(self->files, i));
            if (s) paths.emplace_back(s);
        }
    }
    return paths;
}

// Runs `fn` on an Indexer over this object's paths and options, GIL released.
template <class Fn>
static bool with_indexer(IndexerObject* self, Fn fn) {
    auto options = indexer_options(self);
    if (!options) return false;
    auto paths = indexer_paths(self);
    return run_blocking([&] {
        fn(dftracer::utils::python::core::py_unwrap(
            dftracer::utils::trace::index::Indexer::open(std::move(paths),
                                                         std::move(*options))));
    });
}

static PyObject* status_dict(
    const dftracer::utils::trace::index::IndexStatus& st) {
    PyObject* dict = PyDict_New();
    if (!dict) return nullptr;
    dict_set_steal(dict, "total_files", PyLong_FromSize_t(st.total));
    dict_set_steal(dict, "index_dir",
                   PyUnicode_FromString(st.index_path.c_str()));
    dict_set_steal(dict, "aggregation_interval_us",
                   PyLong_FromUnsignedLongLong(st.aggregation_interval_us));
    dict_set_steal(dict, "needs_rebuild",
                   PyBool_FromLong(st.aggregation_needs_rebuild));
    dict_set_steal(dict, "ready", str_list_from(st.ready));
    dict_set_steal(dict, "needs_work", str_list_from(st.needs_work));
    dict_set_steal(dict, "truncated", str_list_from(st.truncated));
    return dict;
}

// Runs `fn` on an Indexer, which returns an IndexStatus result, and gives the
// status as a dict.
template <class Fn>
static PyObject* indexer_status_call(IndexerObject* self, Fn fn) {
    dftracer::utils::trace::index::IndexStatus st;
    if (!with_indexer(self, [&](dftracer::utils::trace::index::Indexer ix) {
            st = dftracer::utils::python::core::py_unwrap(fn(ix));
        }))
        return nullptr;
    return status_dict(st);
}

// Runs `fn` on an Indexer, which returns a String, and gives it as a str.
template <class Fn>
static PyObject* indexer_text_call(IndexerObject* self, Fn fn) {
    dftracer::utils::dstd::String text;
    if (!with_indexer(self, [&](dftracer::utils::trace::index::Indexer ix) {
            text = fn(ix);
        }))
        return nullptr;
    return PyUnicode_FromStringAndSize(text.data(),
                                       static_cast<Py_ssize_t>(text.size()));
}

// ---------------------------------------------------------------------------
// status() - check what exists vs needs building
// ---------------------------------------------------------------------------

static PyObject* Indexer_status(IndexerObject* self,
                                PyObject* Py_UNUSED(ignored)) {
    return indexer_status_call(
        self,
        [](dftracer::utils::trace::index::Indexer& ix) { return ix.status(); });
}

// ---------------------------------------------------------------------------
// build() - build missing index tiers
// ---------------------------------------------------------------------------

static bool parse_force(PyObject* args, PyObject* kwds, int& force) {
    return dftracer::utils::python::core::parse_kw<"|p">(args, kwds, {"force"},
                                                         &force);
}

static PyObject* Indexer_build(IndexerObject* self, PyObject* args,
                               PyObject* kwds) {
    int force = 0;
    if (!parse_force(args, kwds, force)) return nullptr;
    return indexer_status_call(
        self, [force](dftracer::utils::trace::index::Indexer& ix) {
            return force ? ix.rebuild() : ix.build();
        });
}

static dftracer::utils::coro::CoroTask<
    dftracer::utils::dstd::Result<dftracer::utils::trace::index::IndexStatus>>
open_and_build(
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> paths,
    dftracer::utils::trace::index::IndexerOptions options, bool force,
    dftracer::utils::coro::Scope& scope) {
    using namespace dftracer::utils;
    auto opened =
        trace::index::Indexer::open(std::move(paths), std::move(options));
    if (!opened) co_return dstd::Unexpected<dstd::Error>(opened.error());
    trace::index::Indexer ix = std::move(*opened);
    auto building = force ? ix.rebuild(scope) : ix.build(scope);
    co_return co_await std::move(building);
}

static PyObject* Indexer_build_async(IndexerObject* self, PyObject* args,
                                     PyObject* kwds) {
    using namespace dftracer::utils;
    int force_flag = 0;
    if (!parse_force(args, kwds, force_flag)) return nullptr;
    auto options = indexer_options(self);
    if (!options) return nullptr;
    auto task = coro::with_scope(
        [paths = indexer_paths(self), options = std::move(*options),
         force = force_flag != 0](coro::Scope& scope) mutable {
            return open_and_build(std::move(paths), std::move(options), force,
                                  scope);
        });
    return python::runtime::submit_task_handle(
        shared_runtime(self), std::move(task), "indexer-build",
        [](dstd::Result<trace::index::IndexStatus>& result) -> PyObject* {
            return status_dict(*result);
        });
}

// ---------------------------------------------------------------------------
// ensure() - build what is missing or stale; no-op when fresh
// ---------------------------------------------------------------------------

static PyObject* Indexer_ensure(IndexerObject* self,
                                PyObject* Py_UNUSED(ignored)) {
    return indexer_status_call(
        self,
        [](dftracer::utils::trace::index::Indexer& ix) { return ix.build(); });
}

static PyObject* Indexer_manifest(IndexerObject* self,
                                  PyObject* Py_UNUSED(ignored)) {
    return indexer_text_call(
        self, [](dftracer::utils::trace::index::Indexer& ix) {
            return dftracer::utils::trace::index::to_json(
                dftracer::utils::python::core::py_unwrap(ix.manifest()));
        });
}

// An indexer explain method: the query str, answered as the text `fn` makes of
// the explanation.
template <class Fn>
static PyObject* indexer_explain_of(IndexerObject* self, PyObject* args,
                                    Fn fn) {
    const char* text = nullptr;
    if (!PyArg_ParseTuple(args, "s", &text)) return nullptr;
    return indexer_text_call(
        self, [&](dftracer::utils::trace::index::Indexer& ix) {
            return fn(
                dftracer::utils::python::core::py_unwrap(ix.explain(text)));
        });
}

static PyObject* Indexer_explain(IndexerObject* self, PyObject* args) {
    return indexer_explain_of(self, args, [](const auto& explained) {
        return dftracer::utils::trace::index::to_json(explained);
    });
}

static PyObject* Indexer_explain_text(IndexerObject* self, PyObject* args) {
    return indexer_explain_of(self, args, [](const auto& explained) {
        return dftracer::utils::trace::index::to_text(explained);
    });
}

// An indexer method that takes the name of an extension and answers with a
// status.
template <class Fn>
static PyObject* indexer_extension_of(IndexerObject* self, PyObject* args,
                                      Fn fn) {
    const char* name = nullptr;
    if (!PyArg_ParseTuple(args, "s", &name)) return nullptr;
    return indexer_status_call(self,
                               [&](dftracer::utils::trace::index::Indexer& ix) {
                                   return fn(ix, name);
                               });
}

static PyObject* Indexer_rebuild_extension(IndexerObject* self,
                                           PyObject* args) {
    return indexer_extension_of(
        self, args,
        [](dftracer::utils::trace::index::Indexer& ix, const char* name) {
            return ix.rebuild_extension(name);
        });
}

static PyObject* Indexer_drop_extension(IndexerObject* self, PyObject* args) {
    return indexer_extension_of(
        self, args,
        [](dftracer::utils::trace::index::Indexer& ix, const char* name) {
            return ix.drop_extension(name);
        });
}

static PyObject* Indexer_get_checkpoint_indexer(IndexerObject* self,
                                                PyObject* args) {
    const char* file_path = nullptr;
    if (!PyArg_ParseTuple(args, "s", &file_path)) {
        return nullptr;
    }

    // Determine index path using BatchIndexer's index_dir setting
    const char* index_dir = as_utf8(self->index_dir);
    const dftracer::utils::dstd::Path index_path =
        dftracer::utils::trace::internal::determine_index_path(
            dftracer::utils::dstd::PathView(
                dftracer::utils::dstd::StringView(file_path)),
            dftracer::utils::dstd::PathView(
                dftracer::utils::dstd::StringView(index_dir ? index_dir : "")));

    // Create IndexerObject
    CheckpointIndexerObject* indexer =
        (CheckpointIndexerObject*)CheckpointIndexerType.tp_alloc(
            &CheckpointIndexerType, 0);
    if (!indexer) {
        return nullptr;
    }

    indexer->handle = nullptr;
    indexer->gz_path = PyUnicode_FromString(file_path);
    indexer->index_path = PyUnicode_FromString(index_path.c_str());
    indexer->checkpoint_size = self->checkpoint_size;
    indexer->build_bloom = 0;

    // Share runtime reference
    if (self->runtime_obj) {
        Py_INCREF(self->runtime_obj);
        indexer->runtime_obj = self->runtime_obj;
    } else {
        indexer->runtime_obj = nullptr;
    }

    // Create the native handle
    {
        auto created =
            dftracer::utils::trace::index::gzip::CheckpointIndexerFactory::
                try_create(dftracer::utils::dstd::PathView(
                               dftracer::utils::dstd::StringView(file_path)),
                           index_path, self->checkpoint_size, false);
        if (!created) {
            Py_DECREF((PyObject*)indexer);
            const auto message = created.error().message();
            PyErr_SetString(PyExc_RuntimeError,
                            dftracer::utils::dstd::String(message).c_str());
            return nullptr;
        }
        auto native = std::move(*created);
        if (!native) {
            Py_DECREF((PyObject*)indexer);
            PyErr_SetString(PyExc_RuntimeError, "Unsupported archive format");
            return nullptr;
        }
        indexer->handle =
            dftracer::utils::dstd::make_unique<dftracer::utils::dstd::SharedPtr<
                dftracer::utils::trace::index::gzip::CheckpointIndexer>>(
                std::move(native))
                .release();
    }

    return (PyObject*)indexer;
}

static dftracer::utils::dstd::Optional<dftracer::utils::dstd::Path>
resolve_index_path(IndexerObject* self) {
    PyObject* status = Indexer_status(self, nullptr);
    if (!status) return dftracer::utils::dstd::nullopt;
    PyObject* obj = PyDict_GetItemString(status, "index_dir");
    const char* path = obj ? as_utf8(obj) : nullptr;
    if (!path || path[0] == '\0') {
        Py_DECREF(status);
        PyErr_SetString(PyExc_RuntimeError, "No index path available");
        return dftracer::utils::dstd::nullopt;
    }
    dftracer::utils::dstd::Path result{dftracer::utils::dstd::StringView(path)};
    Py_DECREF(status);
    return result;
}

static PyObject* Indexer_rowset(IndexerObject* self, PyObject* args) {
    const char* name = nullptr;
    if (!PyArg_ParseTuple(args, "s", &name)) return nullptr;
    dftracer::utils::dataframe::DataFrame frame;
    if (!with_indexer(self, [&](dftracer::utils::trace::index::Indexer ix) {
            frame = dftracer::utils::python::core::py_unwrap(ix.rowset(name));
        }))
        return nullptr;
    return dftracer::utils::python::frame::wrap_dataframe(std::move(frame));
}

namespace {

// The PID of a "pid:tid" key of a pid:tid count map.
std::uint64_t pid_of(dftracer::utils::dstd::StringView key) {
    const std::size_t colon = key.find(':');
    const dftracer::utils::dstd::StringView digits =
        colon == dftracer::utils::dstd::StringView::npos ? key
                                                         : key.substr(0, colon);
    std::uint64_t pid = 0;
    dftracer::utils::dstd::from_chars(digits, pid);
    return pid;
}

using PidSet = dstd::HashSet<std::uint64_t>;
using PidsByPath = dstd::HashMap<dftracer::utils::dstd::String, PidSet>;

// The distinct PIDs the index recorded for one file.
PidSet file_pids(const dftracer::utils::trace::index::Snapshot& snapshot,
                 const dftracer::utils::trace::index::FileRef& file) {
    PidSet pids;
    auto counts = dftracer::utils::python::core::py_unwrap(
        dftracer::utils::trace::index::pid_tid_counts(snapshot, file));
    if (!counts) return pids;
    for (const auto& [key, _] : *counts) pids.insert(pid_of(key));
    return pids;
}

// The PID set of each of `paths` that the index holds, keyed by the path the
// index names it by. The index root may hold files of other inputs too.
PidsByPath all_file_pids(
    dftracer::utils::dstd::PathView index_path,
    dftracer::utils::dstd::Span<const dftracer::utils::dstd::Path> paths) {
    const auto snapshot = dftracer::utils::python::core::py_unwrap(
        dftracer::utils::trace::index::plan::open_snapshot(index_path));
    dftracer::utils::dstd::HashSet<dftracer::utils::dstd::String> wanted;
    for (const auto& p : paths) wanted.insert(fileio::get_logical_path(p));
    PidsByPath out;
    for (const auto& file :
         dftracer::utils::python::core::py_unwrap(snapshot.files())) {
        const auto path = file.path();
        dftracer::utils::dstd::String key(path.data(), path.size());
        if (!wanted.contains(key)) continue;
        auto pids = file_pids(snapshot, file);
        out.emplace(std::move(key), std::move(pids));
    }
    return out;
}

// The PID sets of this indexer's own files.
bool indexer_file_pids(IndexerObject* self, PidsByPath& out) {
    auto idx_opt = resolve_index_path(self);
    if (!idx_opt) return false;
    const dftracer::utils::dstd::Path index_path = std::move(*idx_opt);
    return with_indexer(self, [&](dftracer::utils::trace::index::Indexer ix) {
        out = all_file_pids(index_path, ix.paths());
    });
}

PyObject* pids_set(const PidSet& pids) {
    PyObject* set = PySet_New(nullptr);
    if (!set) return nullptr;
    for (std::uint64_t pid : pids) {
        PyObject* value = PyLong_FromUnsignedLongLong(pid);
        if (!value) {
            Py_DECREF(set);
            return nullptr;
        }
        PySet_Add(set, value);
        Py_DECREF(value);
    }
    return set;
}

PyObject* pids_by_path_dict(const PidsByPath& pids_by_path) {
    PyObject* dict = PyDict_New();
    if (!dict) return nullptr;
    for (const auto& [path, pids] : pids_by_path) {
        PyObject* key = PyUnicode_FromStringAndSize(
            path.data(), static_cast<Py_ssize_t>(path.size()));
        PyObject* value = pids_set(pids);
        if (!key || !value) {
            Py_XDECREF(key);
            Py_XDECREF(value);
            Py_DECREF(dict);
            return nullptr;
        }
        PyDict_SetItem(dict, key, value);
        Py_DECREF(key);
        Py_DECREF(value);
    }
    return dict;
}

}  // namespace

static PyObject* Indexer_query_file_pids(IndexerObject* self, PyObject* args) {
    const char* path = nullptr;
    if (!PyArg_ParseTuple(args, "s", &path)) return nullptr;

    auto idx_opt = resolve_index_path(self);
    if (!idx_opt) return nullptr;
    const dftracer::utils::dstd::Path index_path = std::move(*idx_opt);

    PidSet pids;
    if (!run_blocking_r(
            [&] {
                const auto snapshot = dftracer::utils::python::core::py_unwrap(
                    dftracer::utils::trace::index::plan::open_snapshot(
                        index_path));
                const auto file = snapshot.file(fileio::get_logical_path(path));
                if (!file) return PidSet{};
                return file_pids(snapshot, *file);
            },
            pids)) {
        return nullptr;
    }
    return pids_set(pids);
}

static PyObject* Indexer_query_all_file_pids(IndexerObject* self,
                                             PyObject* Py_UNUSED(ignored)) {
    PidsByPath all_pids;
    if (!indexer_file_pids(self, all_pids)) return nullptr;
    return pids_by_path_dict(all_pids);
}

static PyObject* Indexer_query_file_info(IndexerObject* self,
                                         PyObject* Py_UNUSED(ignored)) {
    PidsByPath all_pids;
    if (!indexer_file_pids(self, all_pids)) return nullptr;
    return pids_by_path_dict(all_pids);
}

static PyMethodDef Indexer_methods[] = {
    {"get_checkpoint_indexer",
     DFTRACER_UTILS_PYCFUNCTION(Indexer_get_checkpoint_indexer), METH_VARARGS,
     "get_checkpoint_indexer(file_path)\n"
     "--\n\n"
     "Get a checkpoint indexer for a specific file.\n\n"
     "Args:\n"
     "    file_path: Path to the trace file (.pfw/.pfw.gz)\n\n"
     "Returns:\n"
     "    Indexer instance for checkpoint-level operations.\n"},
    {"status", DFTRACER_UTILS_PYCFUNCTION(Indexer_status), METH_NOARGS,
     "status()\n"
     "--\n\n"
     "Check what files exist vs need indexing. Builds nothing.\n\n"
     "Returns:\n"
     "    dict with 'total_files', 'ready', 'needs_work', 'index_dir'\n"},
    {"build", DFTRACER_UTILS_PYCFUNCTION(Indexer_build),
     METH_VARARGS | METH_KEYWORDS,
     "build(force=False)\n"
     "--\n\n"
     "Build the missing index tiers based on require_* flags; with\n"
     "force=True, rebuild them even when they are fresh.\n\n"
     "Returns:\n"
     "    dict with index status after building.\n"},
    {"build_async", DFTRACER_UTILS_PYCFUNCTION(Indexer_build_async),
     METH_VARARGS | METH_KEYWORDS,
     "build_async(force=False) -> TaskHandle[dict]\n"
     "--\n\n"
     "Start build(force) on the Runtime and return at once. The handle's\n"
     "get() returns the status dict build() returns, or raises its error.\n"},
    {"ensure", DFTRACER_UTILS_PYCFUNCTION(Indexer_ensure), METH_NOARGS,
     "ensure()\n"
     "--\n\n"
     "Build what is missing or stale; a no-op when the index is fresh.\n\n"
     "Returns:\n"
     "    dict with index status after building.\n"},
    {"manifest", DFTRACER_UTILS_PYCFUNCTION(Indexer_manifest), METH_NOARGS,
     "manifest()\n"
     "--\n\n"
     "The manifest of every indexed file, as a JSON string.\n"},
    {"explain", DFTRACER_UTILS_PYCFUNCTION(Indexer_explain), METH_VARARGS,
     "explain(query)\n"
     "--\n\n"
     "Per file, the chunks the query reads and what each pruning extension\n"
     "rules out alone, as a JSON string.\n"},
    {"explain_text", DFTRACER_UTILS_PYCFUNCTION(Indexer_explain_text),
     METH_VARARGS,
     "explain_text(query)\n"
     "--\n\n"
     "Per file, the chunks the query reads and a line for each summary that\n"
     "rules chunks out, as text.\n"},
    {"rebuild_extension", DFTRACER_UTILS_PYCFUNCTION(Indexer_rebuild_extension),
     METH_VARARGS,
     "rebuild_extension(name)\n"
     "--\n\n"
     "Rewrite one tier extension of every file; returns the status dict.\n"},
    {"drop_extension", DFTRACER_UTILS_PYCFUNCTION(Indexer_drop_extension),
     METH_VARARGS,
     "drop_extension(name)\n"
     "--\n\n"
     "Remove one tier extension from every file; returns the status dict.\n"},
    {"rowset", DFTRACER_UTILS_PYCFUNCTION(Indexer_rowset), METH_VARARGS,
     "rowset(name)\n"
     "--\n\n"
     "The rows the index build stored for row set `name` of the source\n"
     "(for example 'files'), as a DataFrame.\n"},
    {"query_file_pids", DFTRACER_UTILS_PYCFUNCTION(Indexer_query_file_pids),
     METH_VARARGS,
     "query_file_pids(path)\n"
     "--\n\n"
     "Query PIDs observed in a specific file.\n\n"
     "Args:\n"
     "    path: Path of the trace file, as given to the indexer.\n\n"
     "Returns:\n"
     "    set of PIDs, empty when the index holds no entry for the file.\n"},
    {"query_all_file_pids",
     DFTRACER_UTILS_PYCFUNCTION(Indexer_query_all_file_pids), METH_NOARGS,
     "query_all_file_pids()\n"
     "--\n\n"
     "Query PIDs for every input file of this indexer; other files of the\n"
     "index root, such as a table written next to the traces, are left out.\n\n"
     "Returns:\n"
     "    dict mapping trace path to set of PIDs.\n"},
    {"query_file_info", DFTRACER_UTILS_PYCFUNCTION(Indexer_query_file_info),
     METH_NOARGS,
     "query_file_info()\n"
     "--\n\n"
     "Query every input file of this indexer with its PIDs in one call;\n"
     "other files of the index root are left out.\n\n"
     "Returns:\n"
     "    dict mapping trace path to set of PIDs.\n"},
    {NULL, NULL, 0, NULL}};

static PyGetSetDef Indexer_getsetters[] = {{NULL, NULL, NULL, NULL, NULL}};

PyTypeObject IndexerType = {
    .ob_base = PyVarObject_HEAD_INIT(nullptr, 0).tp_name =
        "dftracer.utils.dftracer_utils_ext.Indexer",
    .tp_basicsize = sizeof(IndexerObject),
    .tp_dealloc = (destructor)Indexer_dealloc,
    .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE,
    .tp_doc =
        "Indexer(files, index_dir='',\n"
        "        require_checkpoint=True, require_bloom=True,\n"
        "        time_interval_ms=1000.0, group_keys=None,\n"
        "        compute_percentiles=True, parallelism=0, runtime=None)\n"
        "--\n\n"
        "Indexer with tiered index building.\n\n"
        "files is one path or a list of paths; each is a file, a directory\n"
        "(scanned recursively for gzip files, *.gz) or a glob (*, ?, [...],\n"
        "**).\n\n"
        "Supports:\n"
        "- Tier 1: Checkpoints (require_checkpoint)\n"
        "- Tier 2: Bloom filters (require_bloom)\n"
        "- Tier 3: Aggregation, which every build makes; the "
        "time_interval_ms,\n"
        "  group_keys, compute_percentiles and group_by_file arguments set "
        "its\n"
        "  config, whose defaults are the standard config\n",
    .tp_methods = Indexer_methods,
    .tp_getset = Indexer_getsetters,
    .tp_init = (initproc)Indexer_init,
    .tp_new = Indexer_new,
};

namespace {

template <class Fn>
PyObject* schema_str(Fn fn) {
    return guard([&] {
        const auto s = dftracer::utils::python::core::py_unwrap(fn());
        return PyUnicode_FromStringAndSize(s.data(),
                                           static_cast<Py_ssize_t>(s.size()));
    });
}

PyObject* schema_register_fn(PyObject*, PyObject* args) {
    const char* text = nullptr;
    const char* source = "<text>";
    if (!PyArg_ParseTuple(args, "s|s", &text, &source)) return nullptr;
    return schema_str(
        [&]() -> dftracer::utils::dstd::Result<dftracer::utils::dstd::String> {
            const auto registered =
                dftracer::utils::trace::index::register_schema(text, source);
            if (!registered) return registered.error();
            return (*registered)->id;
        });
}

template <class Fn>
PyObject* schema_of_path(PyObject* args, Fn fn) {
    const char* path = nullptr;
    if (!PyArg_ParseTuple(args, "s", &path)) return nullptr;
    return schema_str(
        [&]() -> dftracer::utils::dstd::Result<dftracer::utils::dstd::String> {
            return fn(path);
        });
}

PyObject* schema_load_fn(PyObject*, PyObject* args) {
    return schema_of_path(
        args,
        [](const char* path)
            -> dftracer::utils::dstd::Result<dftracer::utils::dstd::String> {
            const auto loaded =
                dftracer::utils::trace::index::load_schemas(path);
            if (!loaded) return loaded.error();
            return dftracer::utils::trace::index::schemas_json();
        });
}

PyObject* schema_list_fn(PyObject*, PyObject*) {
    return schema_str(
        []() -> dftracer::utils::dstd::Result<dftracer::utils::dstd::String> {
            return dftracer::utils::trace::index::schemas_json();
        });
}

PyObject* schema_detect_fn(PyObject*, PyObject* args) {
    return schema_of_path(
        args,
        [](const char* path)
            -> dftracer::utils::dstd::Result<dftracer::utils::dstd::String> {
            const auto detected =
                dftracer::utils::trace::index::detect_file_schema(path);
            if (!detected) return detected.error();
            return (*detected)->id;
        });
}

PyObject* schema_explain_fn(PyObject*, PyObject* args) {
    return schema_of_path(
        args,
        [](const char* path)
            -> dftracer::utils::dstd::Result<dftracer::utils::dstd::String> {
            const auto explained =
                dftracer::utils::trace::index::explain_file_schema(path);
            if (!explained) return explained.error();
            return dftracer::utils::trace::index::to_json(*explained);
        });
}

PyMethodDef SCHEMA_METHODS[] = {
    {"_schema_register", schema_register_fn, METH_VARARGS,
     "_schema_register(text, source='<text>')\n--\n\nRegister a YAML or "
     "JSON schema spec; returns its id.\n"},
    {"_schema_load", schema_load_fn, METH_VARARGS,
     "_schema_load(path)\n--\n\nRegister every spec at a file or "
     "directory; returns the registered schemas as JSON.\n"},
    {"_schema_list", schema_list_fn, METH_NOARGS,
     "_schema_list()\n--\n\nThe registered schemas as JSON.\n"},
    {"_schema_detect", schema_detect_fn, METH_VARARGS,
     "_schema_detect(path)\n--\n\nThe schema detected for a trace.\n"},
    {"_schema_explain", schema_explain_fn, METH_VARARGS,
     "_schema_explain(path)\n--\n\nEvery schema's detection share for a "
     "trace and the chosen one, as JSON.\n"},
    {nullptr, nullptr, 0, nullptr}};

}  // namespace

int dftracer::utils::python::index::init_indexer(PyObject* m) {
    if (register_type(m, &IndexerType, "Indexer") < 0) return -1;
    if (PyModule_AddFunctions(m, SCHEMA_METHODS) < 0) return -1;

    return 0;
}
