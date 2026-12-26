// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/constants.h>
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/common/scratch.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/coro/named.h>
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
#include <dftracer/utils/python/runtime/task_handle.h>
#include <dftracer/utils/python/trace/distribution.h>
#include <dftracer/utils/runtime/fs/fs.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/aggregation_run.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/build/file_partition.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/plan/prune.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/agg_store.h>
#include <dftracer/utils/trace/index/schemas/dft/agg/aggregation_config.h>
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
using namespace dftracer::utils::trace::index::schemas::dft;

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

// The config an `aggregation_config` argument names: an AggregationConfig, the
// bytes of _serving_aggregation_config() or None for the standard one. Empty
// with a Python error set for other bytes.
static dftracer::utils::dstd::Optional<agg::AggregationConfig> agg_config_arg(
    PyObject *obj) {
    if (!obj || obj == Py_None) return agg::standard_aggregation_config();
    if (!PyBytes_Check(obj))
        return dftracer::utils::python::frame::agg_config_from_py(obj);
    const auto stored = agg::tier::decode_config(
        {PyBytes_AS_STRING(obj),
         static_cast<std::size_t>(PyBytes_GET_SIZE(obj))});
    if (stored) return agg::tier::aggregation_config_of(*stored);
    PyErr_SetString(PyExc_ValueError,
                    "aggregation_config holds bytes that "
                    "_serving_aggregation_config did not make");
    return dftracer::utils::dstd::nullopt;
}

static PyObject *serving_aggregation_config_fn(PyObject * /*self*/,
                                               PyObject *args) {
    const char *index_dir;
    PyObject *config_obj;
    if (!PyArg_ParseTuple(args, "sO", &index_dir, &config_obj)) return NULL;
    const auto want = agg_config_arg(config_obj);
    if (!want) return NULL;
    dftracer::utils::dstd::String record;
    if (!run_blocking([&] {
            const auto snapshot = dftracer::utils::python::core::py_unwrap(
                dftracer::utils::trace::index::plan::open_snapshot(
                    dftracer::utils::trace::index::normalize_index_root(
                        index_dir)));
            const auto serving = dftracer::utils::python::core::py_unwrap(
                agg::tier::serving_config(snapshot, *want));
            record = dftracer::utils::python::core::py_unwrap(
                agg::tier::encode_config(agg::tier::make_config(serving)));
        }))
        return NULL;
    return PyBytes_FromStringAndSize(record.data(),
                                     static_cast<Py_ssize_t>(record.size()));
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
    int in_shard_run = 0;

    if (!parse_kw<"Os|nppOnOOOp">(
            args, kwds,
            {"files", "index_dir", "checkpoint_size", "force", "build_bloom",
             "bloom_dimensions", "parallelism", "runtime", "aggregation_config",
             "progress", "in_shard_run"},
            &files_obj, &index_dir, &checkpoint_size, &force_rebuild,
            &build_bloom, &bloom_dims_obj, &parallelism, &runtime_arg,
            &aggregation_config_obj, &progress_obj, &in_shard_run)) {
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
    const auto agg_config = agg_config_arg(aggregation_config_obj);
    if (!agg_config) return NULL;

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

    // The build runs with the GIL released; re-acquire it per call. The
    // GIL-holding deleter drops the ref safely after the build.
    dftracer::utils::dstd::SharedPtr<PyObject> progress_cb;
    if (progress_obj && progress_obj != Py_None) {
        Py_INCREF(progress_obj);
        progress_cb = dftracer::utils::dstd::adopt_shared_ptr(
            progress_obj, [](PyObject *p) {
                dftracer::utils::python::runtime::with_gil(
                    [p] { Py_DECREF(p); });
            });
    }

    // Builds the batch into the index root `dir`; false with a Python error
    // set when it fails. The pipeline takes its config, so each build gets
    // one of its own.
    const auto build_into = [&](const dftracer::utils::dstd::Path &dir,
                                bool force) -> bool {
        auto batch_config =
            dftracer::utils::dstd::make_shared<IndexBuildBatchConfig>();
        batch_config->file_paths = files;
        batch_config->build_bloom = build_bloom != 0;
        batch_config->checkpoint_size =
            static_cast<std::size_t>(checkpoint_size);
        batch_config->force_rebuild = force;
        batch_config->bloom_dimensions = bloom_dims;
        batch_config->parallelism =
            parallelism > 0
                ? static_cast<std::size_t>(parallelism)
                : (rt ? std::max<std::size_t>(rt->threads(), 1) : 1);
        if (progress_cb) {
            batch_config->progress = [cb = progress_cb](std::size_t done,
                                                        std::size_t total) {
                dftracer::utils::coro::BlockingRegion block;
                dftracer::utils::python::runtime::with_gil([&] {
                    PyObject *r = PyObject_CallFunction(
                        cb.get(), "nn", static_cast<Py_ssize_t>(done),
                        static_cast<Py_ssize_t>(total));
                    if (r) {
                        Py_DECREF(r);
                    } else {
                        // A failing progress callback must not abort the build.
                        PyErr_Clear();
                    }
                });
            };
        }
        IndexBuildBatchResult result;
        batch_config->index_dir = dir;
        if (!run_blocking([&] {
                auto agg_run = dftracer::utils::python::core::py_unwrap(
                    dftracer::utils::trace::index::build::start_aggregation(
                        dir, *agg_config));
                batch_config->agg_fold_factory = std::move(agg_run.factory);
                dftracer::utils::python::core::py_unwrap(
                    rt->submit(
                          dftracer::utils::coro::with_scope(
                              [cfg = batch_config,
                               out = &result](dftracer::utils::coro::Scope &)
                                  -> dftracer::utils::coro::CoroTask<void> {
                                  *out = co_await BatchBuilder::process(cfg);
                              }),
                          "build-index-batch")
                        .get());
                dftracer::utils::python::core::py_unwrap(
                    dftracer::utils::trace::index::build::finish_aggregation(
                        agg_run, result));
            })) {
            return false;
        }

        // If any file failed, surface the first error.
        if (result.failed > 0) {
            for (const auto &r : result.results) {
                if (r.index_error) {
                    dftracer::utils::python::core::set_py_error(*r.index_error);
                    return false;
                }
                if (!r.success) {
                    PyErr_SetString(dftracer::utils::python::core::g_dft_error,
                                    r.error_message.c_str());
                    return false;
                }
            }
        }
        return true;
    };

    if (!build_into(build_dir, force_rebuild != 0)) return NULL;

    // Install once every handle to the staged store is closed, so a later
    // open reads the destination. The install never replaces a store that
    // another process put there first; this batch is then built into it.
    if (scratch) {
        bool installed = false;
        if (!run_blocking_r(
                [&] {
                    const auto staged_root =
                        dftracer::utils::trace::index::normalize_index_root(
                            build_dir);
                    dftracer::utils::trace::index::release_root(staged_root);
                    dftracer::utils::trace::index::release_root(final_root);
                    return dftracer::utils::python::core::py_unwrap(
                        dftracer::utils::trace::index::install_store_dir(
                            dftracer::utils::trace::index::store_dir(
                                staged_root),
                            dftracer::utils::trace::index::store_dir(
                                final_root),
                            in_shard_run != 0));
                },
                installed))
            return NULL;
        if (!installed) {
            if (!build_into(
                    dftracer::utils::dstd::Path{
                        dftracer::utils::dstd::StringView(index_dir)},
                    false))
                return NULL;
        }
    }

    Py_RETURN_NONE;
}

static PyObject *index_root_fn(PyObject * /*self*/, PyObject *args) {
    const char *path;
    if (!PyArg_ParseTuple(args, "s", &path)) return NULL;
    const auto root = dftracer::utils::trace::index::normalize_index_root(path);
    return PyUnicode_FromStringAndSize(
        root.str().data(), static_cast<Py_ssize_t>(root.str().size()));
}

static PyObject *close_index_root_fn(PyObject * /*self*/, PyObject *args) {
    const char *root;
    if (!PyArg_ParseTuple(args, "s", &root)) return NULL;
    Runtime *rt = dftracer::utils::python::runtime::get_default_runtime();
    if (rt == nullptr) return NULL;
    if (!run_blocking([&] {
            dftracer::utils::python::core::py_unwrap(
                rt->block_on(dftracer::utils::coro::named(
                    "index close",
                    dftracer::utils::trace::index::close_root(
                        dftracer::utils::trace::index::normalize_index_root(
                            root)))));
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
    PyObject *shard_dirs_obj = Py_None;
    if (!PyArg_ParseTuple(args, "s|O", &root, &shard_dirs_obj)) return NULL;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Path> shard_dirs;
    const bool has_dirs = shard_dirs_obj != Py_None;
    if (has_dirs &&
        !dftracer::utils::python::core::parse_path_seq(
            shard_dirs_obj, "shard_dirs must be a sequence", shard_dirs))
        return NULL;
    std::size_t files = 0;
    if (!run_blocking_r(
            [&]() -> std::size_t {
                const auto normalized_root =
                    dftracer::utils::trace::index::normalize_index_root(root);
                return dftracer::utils::python::core::py_unwrap(
                    has_dirs
                        ? dftracer::utils::trace::views::consolidate_shard_set(
                              normalized_root, shard_dirs)
                        : dftracer::utils::trace::views::consolidate_shard_set(
                              normalized_root));
            },
            files))
        return NULL;
    return PyLong_FromSize_t(files);
}

static PyObject *discard_shard_set_fn(PyObject * /*self*/, PyObject *args) {
    const char *root;
    if (!PyArg_ParseTuple(args, "s", &root)) return NULL;
    if (!run_blocking([&] {
            dftracer::utils::python::core::py_unwrap(
                dftracer::utils::trace::views::discard_shard_set(
                    dftracer::utils::trace::index::normalize_index_root(root)));
        }))
        return NULL;
    Py_RETURN_NONE;
}

static PyObject *discard_shard_run_fn(PyObject * /*self*/, PyObject *args) {
    const char *root;
    const char *run_dir;
    int writers_ended = 0;
    if (!PyArg_ParseTuple(args, "ss|p", &root, &run_dir, &writers_ended))
        return NULL;
    if (!run_blocking([&] {
            dftracer::utils::python::core::py_unwrap(
                dftracer::utils::trace::views::discard_shard_run(
                    dftracer::utils::trace::index::normalize_index_root(root),
                    run_dir, writers_ended != 0));
        }))
        return NULL;
    Py_RETURN_NONE;
}

static PyObject *start_shard_run_fn(PyObject * /*self*/, PyObject *args) {
    const char *root;
    if (!PyArg_ParseTuple(args, "s", &root)) return NULL;
    dftracer::utils::trace::views::ShardRun run;
    if (!run_blocking([&] {
            run = dftracer::utils::python::core::py_unwrap(
                dftracer::utils::trace::views::start_shard_run(
                    dftracer::utils::trace::index::normalize_index_root(root)));
        }))
        return NULL;
    PyObject *out = Py_BuildValue("(s#i)", run.dir.str().data(),
                                  static_cast<Py_ssize_t>(run.dir.str().size()),
                                  run.lock.native_handle());
    if (out) run.lock.release();
    return out;
}

static PyObject *hold_shard_run_fn(PyObject * /*self*/, PyObject *args) {
    const char *run_dir;
    if (!PyArg_ParseTuple(args, "s", &run_dir)) return NULL;
    dftracer::utils::dstd::File lock;
    if (!run_blocking([&] {
            lock = dftracer::utils::python::core::py_unwrap(
                dftracer::utils::trace::views::hold_shard_run(run_dir));
        }))
        return NULL;
    PyObject *out = PyLong_FromLong(lock.native_handle());
    if (out) lock.release();
    return out;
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
     "customizes them and defaults to the standard config. It is an "
     "AggregationConfig or what `_serving_aggregation_config` returned."},
    {"_serving_aggregation_config",
     DFTRACER_UTILS_PYCFUNCTION(serving_aggregation_config_fn), METH_VARARGS,
     "_serving_aggregation_config(index_dir, aggregation_config) -> bytes\n"
     "The config that a build of the index root with `aggregation_config` "
     "uses, for `build_index_batch`: the one the root was built with when "
     "that one serves the request too, such as one with percentiles."},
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
    {"index_root", DFTRACER_UTILS_PYCFUNCTION(index_root_fn), METH_VARARGS,
     "index_root(index_dir) -> str\n"
     "The `.dftindex` directory that an `index_dir` argument names."},
    {"close_index_root", DFTRACER_UTILS_PYCFUNCTION(close_index_root_fn),
     METH_VARARGS,
     "close_index_root(index_dir) -> None\n"
     "Close the store writer that this process holds for the index root, so "
     "another process can merge it with `consolidate_shard_set`. A later "
     "build of the root opens a new one."},
    {"write_shard_set", DFTRACER_UTILS_PYCFUNCTION(write_shard_set_fn),
     METH_VARARGS,
     "write_shard_set(index_dir, shard_dirs) -> None\n"
     "Catalog `shard_dirs` as the shards of the index root, in the root's "
     "shards.json. A shard under the root is stored relative to it."},
    {"consolidate_shard_set",
     DFTRACER_UTILS_PYCFUNCTION(consolidate_shard_set_fn), METH_VARARGS,
     "consolidate_shard_set(index_dir, shard_dirs=None) -> int\n"
     "Merge the shards the root's shards.json names into the root's own "
     "store by moving their data files, then remove the manifest and the "
     "store of each shard. A shard replaces what the root held for the same "
     "trace file. Each process that built a shard must have closed it. "
     "Returns the number of trace files the shards indexed. A failed merge "
     "keeps the manifest and the shards for a retry. With `shard_dirs`, "
     "finish the merge of a manifest that is there, then catalog and merge "
     "these shards, all under one lock. An empty list only finishes a merge."},
    {"discard_shard_set", DFTRACER_UTILS_PYCFUNCTION(discard_shard_set_fn),
     METH_VARARGS,
     "discard_shard_set(index_dir) -> None\n"
     "Remove the root's shards.json and the shards it names without a "
     "merge. No set is no error."},
    {"discard_shard_run", DFTRACER_UTILS_PYCFUNCTION(discard_shard_run_fn),
     METH_VARARGS,
     "discard_shard_run(index_dir, run_dir, writers_ended=False) -> None\n"
     "Remove `run_dir`, the folder below the root's shards folder that holds "
     "the shards of one build, with all that is in it. It stays when "
     "shards.json names a shard in it, when a process holds its lock and, "
     "unless `writers_ended`, when its file system may hide a lock from "
     "another node."},
    {"_start_shard_run", DFTRACER_UTILS_PYCFUNCTION(start_shard_run_fn),
     METH_VARARGS,
     "_start_shard_run(index_dir) -> tuple[str, int]\n"
     "Remove the folders of dead builds below the root's shards folder and "
     "make one for a new build. Returns the folder and the descriptor of its "
     "lock. While a process holds the lock, no other build removes the "
     "folder. The caller closes the descriptor with `os.close`."},
    {"_hold_shard_run", DFTRACER_UTILS_PYCFUNCTION(hold_shard_run_fn),
     METH_VARARGS,
     "_hold_shard_run(run_dir) -> int\n"
     "Take the lock of a folder that `_start_shard_run` made, for a task that "
     "builds a shard in it. Returns the descriptor, which the caller closes "
     "with `os.close`. Raises when the folder is gone."},
    {NULL, NULL, 0, NULL}};

int dftracer::utils::python::trace::init_distribution(PyObject *m) {
    if (PyModule_AddFunctions(m, DistributionMethods) < 0) return -1;
    return 0;
}
