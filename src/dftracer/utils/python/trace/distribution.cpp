// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/scratch.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/fs.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/python/core/call.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/list_helpers.h>
#include <dftracer/utils/python/core/method.h>
#include <dftracer/utils/python/core/runtime_mixin.h>
#include <dftracer/utils/python/core/seq_helpers.h>
#include <dftracer/utils/python/core/str_helpers.h>
#include <dftracer/utils/python/core/type_helpers.h>
#include <dftracer/utils/python/frame/agg_config.h>
#include <dftracer/utils/python/runtime/runtime.h>
#include <dftracer/utils/python/trace/distribution.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/file_partition.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_fold.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_intern.h>
#include <dftracer/utils/trace/index/store/root_layout.h>
#include <dftracer/utils/trace/table/table_source.h>
#include <dftracer/utils/trace/views/sharded_view.h>

#include <algorithm>
#include <cstdint>
#include <new>

using dftracer::utils::python::core::parse_kw;
using dftracer::utils::python::core::parse_seq;

using dftracer::utils::Runtime;
using dftracer::utils::python::core::parse_string_seq;
using dftracer::utils::runtime::fs::FoundFile;
using dftracer::utils::trace::index::build::BatchBuilder;
using dftracer::utils::trace::index::build::IndexBuildBatchConfig;
using dftracer::utils::trace::index::build::IndexBuildBatchResult;
using dftracer::utils::trace::index::build::plan_lpt_partition;

// ---------------------------------------------------------------------------
// scan_files: parallel directory scan with size info
// ---------------------------------------------------------------------------

static PyObject *tables_among_traces_fn(PyObject * /*self*/, PyObject *arg) {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> paths;
    if (!parse_string_seq(arg, "paths must be a sequence of str", paths))
        return NULL;
    dftracer::utils::dstd::Vector<std::uint8_t> skip;
    if (!run_blocking([&] {
            dftracer::utils::dstd::Vector<dftracer::utils::dstd::PathView>
                views(paths.begin(), paths.end());
            auto found = dftracer::utils::trace::table::tables_among_traces(
                dftracer::utils::dstd::Span<
                    const dftracer::utils::dstd::PathView>(views.data(),
                                                           views.size()));
            if (!found)
                throw dftracer::utils::python::core::PyErrorException(
                    found.error());
            skip = std::move(*found);
        })) {
        return NULL;
    }
    return list_from(skip,
                     [](std::uint8_t flag) { return PyBool_FromLong(flag); });
}

static PyObject *scan_files_fn(PyObject * /*self*/, PyObject *args,
                               PyObject *kwds) {
    const char *directory;
    PyObject *patterns_obj = NULL;
    int recursive = 0;
    PyObject *runtime_arg = NULL;
    if (!parse_kw<"s|OpO">(
            args, kwds, {"directory", "patterns", "recursive", "runtime"},
            &directory, &patterns_obj, &recursive, &runtime_arg)) {
        return NULL;
    }

    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> patterns;
    if (patterns_obj && patterns_obj != Py_None) {
        if (!dftracer::utils::python::core::parse_string_seq(
                patterns_obj, "patterns must be a sequence", patterns))
            return NULL;
    }

    Runtime *rt = nullptr;
    if (runtime_arg && runtime_arg != Py_None) {
        if (!PyObject_TypeCheck(runtime_arg, &RuntimeType)) {
            PyObject *native = PyObject_GetAttrString(runtime_arg, "_native");
            if (!native || !PyObject_TypeCheck(native, &RuntimeType)) {
                Py_XDECREF(native);
                PyErr_SetString(PyExc_TypeError,
                                "runtime must be a Runtime instance or None");
                return NULL;
            }
            rt = ((RuntimeObject *)native)->runtime.get();
            Py_DECREF(native);
        } else {
            rt = ((RuntimeObject *)runtime_arg)->runtime.get();
        }
    } else {
        rt = dftracer::utils::python::runtime::get_default_runtime();
    }

    dftracer::utils::runtime::fs::FindOptions options;
    for (auto &pattern : patterns) {
        if (!pattern.empty() && pattern.front() == '.')
            pattern.insert(0, 1, '*');
    }
    options.patterns = std::move(patterns);
    options.skip_dirs = dftracer::utils::runtime::fs::names_of(
        dftracer::utils::common::constants::indexer::SCAN_SKIP_DIRS);
    options.recursive = recursive != 0;
    options.skip_unreadable = options.recursive;
    dftracer::utils::dstd::Vector<FoundFile> entries;
    if (!run_blocking([&] {
            auto found =
                rt->submit(
                      dftracer::utils::coro::with_scope(
                          [in = std::move(options),
                           directory](dftracer::utils::coro::Scope &scope) {
                              return dftracer::utils::runtime::fs::find_all(
                                  scope,
                                  dftracer::utils::dstd::PathView(directory),
                                  in);
                          }),
                      "scan-files")
                    .get();
            if (!found)
                throw dftracer::utils::python::core::PyErrorException(
                    found.error());
            entries = std::move(*found);
        })) {
        return NULL;
    }

    return list_from(entries, [](const auto &entry) {
        return Py_BuildValue("(sn)", entry.path.c_str(),
                             static_cast<Py_ssize_t>(entry.size));
    });
}

// ---------------------------------------------------------------------------
// plan_lpt_partition: LPT bin-packing of (path, size) pairs
// ---------------------------------------------------------------------------

static PyObject *plan_lpt_partition_fn(PyObject * /*self*/, PyObject *args) {
    PyObject *entries_obj;
    Py_ssize_t worker_count;
    if (!PyArg_ParseTuple(args, "On", &entries_obj, &worker_count)) return NULL;
    if (worker_count <= 0) worker_count = 1;

    dftracer::utils::dstd::Vector<FoundFile> entries;
    if (!parse_seq<FoundFile>(
            entries_obj, "entries must be a sequence of (path, size) tuples",
            entries,
            [](PyObject *item, dftracer::utils::dstd::Vector<FoundFile> &o) {
                const char *path = nullptr;
                Py_ssize_t size = 0;
                if (!PyArg_ParseTuple(item, "sn", &path, &size)) return false;
                FoundFile fe;
                fe.path = dftracer::utils::dstd::Path(
                    dftracer::utils::dstd::StringView(path));
                fe.size = static_cast<std::size_t>(size);
                o.push_back(std::move(fe));
                return true;
            }))
        return NULL;

    auto buckets = plan_lpt_partition(std::move(entries),
                                      static_cast<std::size_t>(worker_count));

    PyObject *out = PyList_New(static_cast<Py_ssize_t>(buckets.size()));
    if (!out) return NULL;
    for (std::size_t i = 0; i < buckets.size(); ++i) {
        PyObject *lst = PyList_New(static_cast<Py_ssize_t>(buckets[i].size()));
        if (!lst) {
            Py_DECREF(out);
            return NULL;
        }
        for (std::size_t j = 0; j < buckets[i].size(); ++j) {
            PyObject *t = Py_BuildValue("(sn)", buckets[i][j].path.c_str(),
                                        (Py_ssize_t)buckets[i][j].size);
            if (!t) {
                Py_DECREF(lst);
                Py_DECREF(out);
                return NULL;
            }
            PyList_SET_ITEM(lst, j, t);
        }
        PyList_SET_ITEM(out, i, lst);
    }
    return out;
}

static PyObject *build_index_batch_fn(PyObject * /*self*/, PyObject *args,
                                      PyObject *kwds) {
    PyObject *files_obj;
    const char *index_dir;
    Py_ssize_t checkpoint_size = static_cast<Py_ssize_t>(
        dftracer::utils::common::constants::indexer::DEFAULT_CHECKPOINT_SIZE);
    int force_rebuild = 0;
    int build_bloom = 1;
    PyObject *bloom_dims_obj = NULL;
    Py_ssize_t parallelism = 0;
    PyObject *runtime_arg = NULL;
    PyObject *aggregation_config_obj = NULL;
    PyObject *progress_obj = NULL;

    if (!parse_kw<"Os|nppOnOOO">(
            args, kwds,
            {"files", "index_dir", "checkpoint_size", "force", "build_bloom",
             "bloom_dimensions", "parallelism", "runtime", "aggregation_config",
             "progress"},
            &files_obj, &index_dir, &checkpoint_size, &force_rebuild,
            &build_bloom, &bloom_dims_obj, &parallelism, &runtime_arg,
            &aggregation_config_obj, &progress_obj)) {
        return NULL;
    }

    // Unpack files.
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path> files;
    {
        if (!dftracer::utils::python::core::parse_path_seq(
                files_obj, "files must be a sequence", files))
            return NULL;
    }
    if (files.empty()) Py_RETURN_NONE;

    // Optional bloom dimensions override.
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> bloom_dims;
    if (bloom_dims_obj && bloom_dims_obj != Py_None) {
        if (!parse_string_seq(bloom_dims_obj,
                              "bloom_dimensions must be a sequence",
                              bloom_dims))
            return NULL;
    }

    // Resolve Runtime (matching CheckpointIndexer pattern).
    Runtime *rt = nullptr;
    if (runtime_arg && runtime_arg != Py_None) {
        if (PyObject_TypeCheck(runtime_arg, &RuntimeType)) {
            rt = ((RuntimeObject *)runtime_arg)->runtime.get();
        } else {
            PyObject *native = PyObject_GetAttrString(runtime_arg, "_native");
            if (!native || !PyObject_TypeCheck(native, &RuntimeType)) {
                Py_XDECREF(native);
                PyErr_SetString(PyExc_TypeError,
                                "runtime must be a Runtime instance or None");
                return NULL;
            }
            rt = ((RuntimeObject *)native)->runtime.get();
            Py_DECREF(native);
        }
    } else {
        rt = dftracer::utils::python::runtime::get_default_runtime();
    }

    // The aggregation tier is built by every batch, the dataclass only
    // customizes it.
    dftracer::utils::dstd::SharedPtr<
        dftracer::utils::trace::index::schemas::dft::agg::AggregationConfig>
        agg_config_ptr;
    if (aggregation_config_obj && aggregation_config_obj != Py_None)
        agg_config_ptr = dftracer::utils::dstd::make_shared<
            dftracer::utils::trace::index::schemas::dft::agg::
                AggregationConfig>(
            dftracer::utils::python::frame::agg_config_from_py(
                aggregation_config_obj));
    else
        agg_config_ptr = dftracer::utils::dstd::make_shared<
            dftracer::utils::trace::index::schemas::dft::agg::
                AggregationConfig>(dftracer::utils::trace::index::schemas::dft::
                                       agg::standard_aggregation_config());

    // A fresh build of the whole root stages on node-local scratch when the
    // destination is a slow filesystem, then publishes the store across.
    const dftracer::utils::dstd::Path final_root =
        dftracer::utils::trace::index::normalize_index_root(index_dir);
    dftracer::utils::dstd::Optional<dftracer::utils::common::ScratchSession>
        scratch;
    dftracer::utils::dstd::Path build_dir{
        dftracer::utils::dstd::StringView(index_dir)};
    if (!dftracer::utils::python::core::py_unwrap(
            dftracer::utils::dstd::fs::exists(
                dftracer::utils::trace::index::store_dir(final_root))) &&
        dftracer::utils::common::should_stage(final_root)) {
        auto staged = dftracer::utils::common::staged_build_scratch(files);
        if (staged) {
            build_dir = dftracer::utils::dstd::Path(staged->dir());
            scratch.emplace(std::move(*staged));
        }
    }

    auto batch_config =
        dftracer::utils::dstd::make_shared<IndexBuildBatchConfig>();
    batch_config->file_paths = std::move(files);
    batch_config->index_dir = build_dir;
    batch_config->build_bloom = build_bloom != 0;
    batch_config->checkpoint_size = static_cast<std::size_t>(checkpoint_size);
    batch_config->force_rebuild = force_rebuild != 0;
    batch_config->bloom_dimensions = std::move(bloom_dims);
    batch_config->parallelism =
        parallelism > 0 ? static_cast<std::size_t>(parallelism)
                        : (rt ? std::max<std::size_t>(rt->threads(), 1) : 1);

    // The build runs with the GIL released; re-acquire it per call. The
    // GIL-holding deleter drops the ref safely after the build.
    if (progress_obj && progress_obj != Py_None) {
        Py_INCREF(progress_obj);
        auto cb = dftracer::utils::dstd::adopt_shared_ptr(
            progress_obj, [](PyObject *p) {
                PyGILState_STATE g = PyGILState_Ensure();
                Py_DECREF(p);
                PyGILState_Release(g);
            });
        batch_config->progress = [cb](std::size_t done, std::size_t total) {
            PyGILState_STATE g = PyGILState_Ensure();
            PyObject *r = PyObject_CallFunction(cb.get(), "nn",
                                                static_cast<Py_ssize_t>(done),
                                                static_cast<Py_ssize_t>(total));
            if (r) {
                Py_DECREF(r);
            } else {
                // A failing progress callback must not abort the build.
                PyErr_Clear();
            }
            PyGILState_Release(g);
        };
    }

    // Opening or closing a store waits for the pool, and a pool worker can wait
    // for the GIL to report progress.
    if (!run_blocking([&] {
            const auto agg_index = dftracer::utils::python::core::py_unwrap(
                dftracer::utils::trace::index::Index::open(
                    dftracer::utils::trace::index::normalize_index_root(
                        build_dir)));
            auto agg_intern = dftracer::utils::trace::index::schemas::dft::agg::
                intern_for_index(build_dir,
                                 dftracer::utils::python::core::py_unwrap(
                                     agg_index.generation()));
            batch_config->agg_fold_factory =
                [agg_config_ptr,
                 agg_intern](dftracer::utils::dstd::StringIntern &build_intern)
                -> dftracer::utils::dstd::UniquePtr<
                    dftracer::utils::trace::index::schemas::dft::agg::
                        AggregationFold> {
                return dftracer::utils::dstd::make_unique<
                    dftracer::utils::trace::index::schemas::dft::agg::
                        AggregationFold>(build_intern, agg_intern,
                                         *agg_config_ptr);
            };
        }))
        return NULL;

    IndexBuildBatchResult result;
    if (!run_blocking([&] {
            dftracer::utils::python::core::py_unwrap(
                rt->submit(dftracer::utils::coro::with_scope(
                               [cfg = batch_config,
                                out = &result](dftracer::utils::coro::Scope &)
                                   -> dftracer::utils::coro::CoroTask<void> {
                                   *out = co_await BatchBuilder::process(cfg);
                               }),
                           "build-index-batch")
                    .get());
        })) {
        return NULL;
    }

    // If any file failed, surface the first error.
    if (result.failed > 0) {
        for (const auto &r : result.results) {
            if (!r.success) {
                PyErr_SetString(dftracer::utils::python::core::g_dft_error,
                                r.error_message.c_str());
                return NULL;
            }
        }
    }

    // Publish once every handle to the staged store is closed, so a later open
    // reads the destination.
    if (scratch && !run_blocking([&] {
            const auto staged_root =
                dftracer::utils::trace::index::normalize_index_root(build_dir);
            dftracer::utils::trace::index::release_root(staged_root);
            dftracer::utils::trace::index::release_root(final_root);
            dftracer::utils::python::core::py_unwrap(
                dftracer::utils::common::publish_path(
                    dftracer::utils::trace::index::store_dir(staged_root),
                    dftracer::utils::trace::index::store_dir(final_root)));
        }))
        return NULL;

    Py_RETURN_NONE;
}

static PyObject *write_shard_set_fn(PyObject * /*self*/, PyObject *args) {
    const char *root;
    PyObject *shard_dirs_obj;
    if (!PyArg_ParseTuple(args, "sO", &root, &shard_dirs_obj)) return NULL;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path> shard_dirs;
    if (!dftracer::utils::python::core::parse_path_seq(
            shard_dirs_obj, "shard_dirs must be a sequence", shard_dirs))
        return NULL;
    if (!run_blocking([&] {
            dftracer::utils::python::core::py_unwrap(
                dftracer::utils::trace::views::write_shard_set(
                    dftracer::utils::trace::index::normalize_index_root(root),
                    shard_dirs));
        }))
        return NULL;
    Py_RETURN_NONE;
}

static PyObject *consolidate_shard_set_fn(PyObject * /*self*/, PyObject *args) {
    const char *root;
    if (!PyArg_ParseTuple(args, "s", &root)) return NULL;
    std::size_t files = 0;
    if (!run_blocking_r(
            [&] {
                return dftracer::utils::python::core::py_unwrap(
                    dftracer::utils::trace::views::consolidate_shard_set(
                        dftracer::utils::trace::index::normalize_index_root(
                            root)));
            },
            files))
        return NULL;
    return PyLong_FromSize_t(files);
}

static PyObject *enable_aggregation_deterministic_ids_fn(PyObject * /*self*/,
                                                         PyObject * /*args*/) {
    dftracer::utils::trace::index::schemas::dft::agg::
        enable_deterministic_intern_ids();
    Py_RETURN_NONE;
}

// ---------------------------------------------------------------------------
// Module registration
// ---------------------------------------------------------------------------

static PyMethodDef DistributionMethods[] = {
    {"build_index_batch", DFTRACER_UTILS_PYCFUNCTION(build_index_batch_fn),
     METH_VARARGS | METH_KEYWORDS,
     "build_index_batch(files, index_dir, ...) -> None\n"
     "Run the indexer pipeline on `files` into the index at `index_dir`, "
     "which this worker writes directly and numbers its own files in. "
     "Its aggregation folds are always created; `aggregation_config` "
     "customizes them and defaults to the standard config."},
    {"plan_lpt_partition", DFTRACER_UTILS_PYCFUNCTION(plan_lpt_partition_fn),
     METH_VARARGS,
     "plan_lpt_partition(entries, num_workers) -> list[list[(path, size)]]\n"
     "Greedy Longest-Processing-Time-first bin-packing of (path, size) "
     "tuples across num_workers buckets. Minimises the maximum per-worker "
     "total size."},
    {"tables_among_traces", DFTRACER_UTILS_PYCFUNCTION(tables_among_traces_fn),
     METH_O,
     "tables_among_traces(paths) -> list[bool]\n"
     "True for each dftu.table file of `paths` when `paths` also holds a "
     "file that is not a table, else all False."},
    {"scan_files", DFTRACER_UTILS_PYCFUNCTION(scan_files_fn),
     METH_VARARGS | METH_KEYWORDS,
     "scan_files(directory, patterns=None, recursive=False, runtime=None) "
     "-> list[(path, size)]\n"
     "Parallel directory scan returning (path, size) tuples for regular "
     "files matching the patterns."},
    {"enable_aggregation_deterministic_ids",
     DFTRACER_UTILS_PYCFUNCTION(enable_aggregation_deterministic_ids_fn),
     METH_NOARGS,
     "enable_aggregation_deterministic_ids() -> None\n"
     "Flip the global aggregation dftracer::utils::dstd::StringIntern into "
     "deterministic-id "
     "mode "
     "so the same string maps to the same 32-bit id in every worker "
     "process. Call once at worker startup BEFORE any aggregation work."},
    {"write_shard_set", DFTRACER_UTILS_PYCFUNCTION(write_shard_set_fn),
     METH_VARARGS,
     "write_shard_set(index_dir, shard_dirs) -> None\n"
     "Catalog `shard_dirs` as the shards of the index root, in the root's "
     "shards.json. A shard under the root is stored relative to it."},
    {"consolidate_shard_set",
     DFTRACER_UTILS_PYCFUNCTION(consolidate_shard_set_fn), METH_VARARGS,
     "consolidate_shard_set(index_dir) -> int\n"
     "Merge the shards the root's shards.json names into the root's own "
     "store by moving their data files, then remove the manifest and the "
     "shard directories. Returns the number of trace files the shards "
     "indexed. A failed move keeps the manifest and the shards for a retry."},
    {NULL, NULL, 0, NULL}};

int dftracer::utils::python::trace::init_distribution(PyObject *m) {
    if (PyModule_AddFunctions(m, DistributionMethods) < 0) return -1;
    return 0;
}
