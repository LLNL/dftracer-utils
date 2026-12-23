// SPDX-License-Identifier: MIT
#include <dftracer/utils/common/error.h>
#include <dftracer/utils/coro/scope.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/fileio/file_helpers.h>
#include <dftracer/utils/python/core/call.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/method.h>
#include <dftracer/utils/python/core/runtime_mixin.h>
#include <dftracer/utils/python/core/str_helpers.h>
#include <dftracer/utils/python/core/type_helpers.h>
#include <dftracer/utils/python/index/indexer.h>
#include <dftracer/utils/python/runtime/runtime.h>
#include <dftracer/utils/python/runtime/task_handle.h>
#include <dftracer/utils/runtime/runtime.h>
#include <dftracer/utils/trace/index/build/batch_builder.h>
#include <dftracer/utils/trace/index/gzip/checkpoint_indexer_factory.h>
#include <dftracer/utils/trace/index/index.h>
#include <dftracer/utils/trace/index/tables.h>
#include <dftracer/utils/trace/internal/utils.h>
#include <structmember.h>

#include <cstring>
#include <utility>

using dftracer::utils::python::core::guard;
using dftracer::utils::python::core::parse_kw;
using dftracer::utils::python::core::release_gil;

static void CheckpointIndexer_release_handle(CheckpointIndexerObject *self) {
    // Releasing the handle drops this wrapper's native indexer state only.
    dftracer::utils::dstd::UniquePtr<dftracer::utils::dstd::SharedPtr<
        dftracer::utils::trace::index::gzip::CheckpointIndexer>>
        owned(std::exchange(self->handle, nullptr));
    if (owned) release_gil([&] { owned.reset(); });
}

static void CheckpointIndexer_dealloc(CheckpointIndexerObject *self) {
    CheckpointIndexer_release_handle(self);
    Py_XDECREF(self->gz_path);
    Py_XDECREF(self->index_path);
    Py_XDECREF(self->runtime_obj);
    Py_TYPE(self)->tp_free((PyObject *)self);
}

static PyObject *CheckpointIndexer_new(PyTypeObject *type, PyObject *,
                                       PyObject *) {
    CheckpointIndexerObject *self;
    self = (CheckpointIndexerObject *)type->tp_alloc(type, 0);
    if (self != NULL) {
        self->handle = NULL;
        self->gz_path = NULL;
        self->index_path = NULL;
        self->checkpoint_size = 0;
        self->build_bloom = 0;
        self->runtime_obj = NULL;
    }
    return (PyObject *)self;
}

static int CheckpointIndexer_init(CheckpointIndexerObject *self, PyObject *args,
                                  PyObject *kwds) {
    const char *gz_path;
    const char *index_path = NULL;
    std::uint64_t checkpoint_size =
        dftracer::utils::common::constants::indexer::DEFAULT_CHECKPOINT_SIZE;
    int force_rebuild = 0;
    int build_bloom = 0;
    PyObject *runtime_arg = NULL;

    if (!parse_kw<"s|snppO">(args, kwds,
                             {"gz_path", "index_dir", "checkpoint_size",
                              "force", "build_bloom", "runtime"},
                             &gz_path, &index_path, &checkpoint_size,
                             &force_rebuild, &build_bloom, &runtime_arg)) {
        return -1;
    }

    if (bind_runtime_arg(self, runtime_arg) != 0) return -1;

    self->gz_path = PyUnicode_FromString(gz_path);
    if (!self->gz_path) {
        return -1;
    }

    if (index_path) {
        self->index_path = PyUnicode_FromString(index_path);
    } else {
        const dftracer::utils::dstd::Path resolved_index_path =
            dftracer::utils::trace::internal::determine_index_path(gz_path);
        self->index_path = PyUnicode_FromString(resolved_index_path.c_str());
    }

    if (!self->index_path) {
        Py_DECREF(self->gz_path);
        return -1;
    }

    self->checkpoint_size = checkpoint_size;
    self->build_bloom = build_bloom;

    const char *index_path_str = as_utf8(self->index_path);
    if (!index_path_str) {
        return -1;
    }

    auto created = dftracer::utils::trace::index::gzip::
        CheckpointIndexerFactory::try_create(
            gz_path, index_path_str, checkpoint_size, force_rebuild != 0);
    if (!created) {
        dftracer::utils::python::core::set_py_error(created.error());
        return -1;
    }
    auto indexer = std::move(*created);
    if (!indexer) {
        PyErr_SetString(PyExc_RuntimeError, "Unsupported archive format");
        return -1;
    }
    self->handle =
        dftracer::utils::dstd::make_unique<dftracer::utils::dstd::SharedPtr<
            dftracer::utils::trace::index::gzip::CheckpointIndexer>>(
            std::move(indexer))
            .release();

    return 0;
}

static dftracer::utils::Runtime *get_indexer_runtime(
    CheckpointIndexerObject *self) {
    if (self->runtime_obj) {
        return ((RuntimeObject *)self->runtime_obj)->runtime.get();
    }
    return dftracer::utils::python::runtime::get_default_runtime();
}

// The config of a bloom build over this indexer's file, or null with a Python
// error set.
static dftracer::utils::dstd::SharedPtr<
    dftracer::utils::trace::index::build::IndexBuildBatchConfig>
bloom_build_config(CheckpointIndexerObject *self) {
    using namespace dftracer::utils;
    using namespace dftracer::utils::trace::index::build;

    const char *gz = as_utf8(self->gz_path);
    const char *idx = as_utf8(self->index_path);
    if (!gz || !idx) return nullptr;

    auto batch_config = dstd::make_shared<IndexBuildBatchConfig>();
    batch_config->file_paths.emplace_back(dstd::StringView(gz));
    batch_config->checkpoint_size =
        static_cast<std::size_t>(self->checkpoint_size);
    batch_config->parallelism = 1;

    const dstd::PathView idx_dir =
        dstd::PathView(dstd::StringView(idx)).parent();
    if (!idx_dir.empty()) batch_config->index_dir = dstd::Path(idx_dir);
    return batch_config;
}

static dftracer::utils::coro::CoroTask<dftracer::utils::dstd::Result<void>>
build_checkpoints(dftracer::utils::dstd::SharedPtr<
                  dftracer::utils::trace::index::gzip::CheckpointIndexer>
                      indexer) {
    auto building = indexer->try_build_async();
    co_return co_await std::move(building);
}

static dftracer::utils::coro::CoroTask<dftracer::utils::dstd::Result<void>>
build_with_bloom(dftracer::utils::dstd::SharedPtr<
                 dftracer::utils::trace::index::build::IndexBuildBatchConfig>
                     config) {
    using namespace dftracer::utils;
    auto processing = trace::index::build::BatchBuilder::process(config);
    auto batch_result = co_await std::move(processing);
    if (batch_result.failed > 0 && !batch_result.results.empty()) {
        const auto &result = batch_result.results[0];
        if (!result.success)
            co_return dstd::Unexpected<dstd::Error>(
                dstd::Error{dstd::Condition::Internal, result.error_message});
    }
    co_return dstd::Result<void>{};
}

static PyObject *CheckpointIndexer_build(CheckpointIndexerObject *self,
                                         PyObject *Py_UNUSED(ignored)) {
    if (!self->handle) {
        PyErr_SetString(PyExc_RuntimeError, "Indexer not initialized");
        return NULL;
    }

    // Use BatchBuilder when bloom is requested; otherwise build checkpoints
    // only.
    if (self->build_bloom) {
        using namespace dftracer::utils;
        using namespace dftracer::utils::trace::index::build;

        auto batch_config = bloom_build_config(self);
        if (!batch_config) return NULL;

        Runtime *rt = get_indexer_runtime(self);
        IndexBuildBatchResult batch_result;

        if (!run_blocking([&] {
                dftracer::utils::python::core::py_unwrap(
                    rt->submit(coro::with_scope(
                                   [cfg = batch_config, out = &batch_result](
                                       coro::Scope &) -> coro::CoroTask<void> {
                                       *out =
                                           co_await BatchBuilder::process(cfg);
                                   }),
                               "indexer-build")
                        .get());
            })) {
            return NULL;
        }

        if (batch_result.failed > 0 && !batch_result.results.empty()) {
            const auto &result = batch_result.results[0];
            if (!result.success) {
                PyErr_SetString(PyExc_RuntimeError,
                                result.error_message.c_str());
                return NULL;
            }
        }
    } else {
        // Simple checkpoint-only build
        dftracer::utils::dstd::String error;
        auto held = *self->handle;
        Py_BEGIN_ALLOW_THREADS auto built = held->try_build();
        if (!built) error = built.error().c_str();
        held.reset();
        Py_END_ALLOW_THREADS if (!error.empty()) {
            PyErr_SetString(PyExc_RuntimeError, error.c_str());
            return NULL;
        }
    }

    Py_RETURN_NONE;
}

static PyObject *CheckpointIndexer_build_async(CheckpointIndexerObject *self,
                                               PyObject *Py_UNUSED(ignored)) {
    using namespace dftracer::utils;
    if (!self->handle) {
        PyErr_SetString(PyExc_RuntimeError, "Indexer not initialized");
        return NULL;
    }
    auto convert = [](dstd::Result<void> &result) -> PyObject * {
        if (!result) {
            dftracer::utils::python::core::set_py_error(result.error());
            return NULL;
        }
        Py_RETURN_NONE;
    };
    if (self->build_bloom) {
        auto config = bloom_build_config(self);
        if (!config) return NULL;
        return python::runtime::submit_task_handle(
            shared_runtime(self), build_with_bloom(std::move(config)),
            "indexer-build", convert);
    }
    return python::runtime::submit_task_handle(shared_runtime(self),
                                               build_checkpoints(*self->handle),
                                               "indexer-build", convert);
}

template <class Fn>
static PyObject *with_handle(CheckpointIndexerObject *self, Fn fn) {
    if (!self->handle) {
        PyErr_SetString(PyExc_RuntimeError, "Indexer not initialized");
        return NULL;
    }

    // A close() on another thread must not free the indexer during the call.
    auto held = *self->handle;
    PyObject *result = guard([&]() -> PyObject * { return fn(*held); });
    release_gil([&] { held.reset(); });
    return result;
}

using dftracer::utils::trace::index::gzip::CheckpointIndexer;

template <bool (CheckpointIndexer::*Flag)() const>
static PyObject *CheckpointIndexer_flag(CheckpointIndexerObject *self,
                                        PyObject *Py_UNUSED(ignored)) {
    return with_handle(self, [](auto &indexer) {
        return PyBool_FromLong(
            release_gil([&] { return (indexer.*Flag)(); }) ? 1 : 0);
    });
}

template <std::uint64_t (CheckpointIndexer::*Count)() const>
static PyObject *CheckpointIndexer_count(CheckpointIndexerObject *self,
                                         PyObject *Py_UNUSED(ignored)) {
    return with_handle(self, [](auto &indexer) {
        return PyLong_FromUnsignedLongLong(release_gil([&] {
            dftracer::utils::python::core::py_unwrap(indexer.load());
            return (indexer.*Count)();
        }));
    });
}

static PyObject *CheckpointIndexer_has_bloom(CheckpointIndexerObject *self,
                                             void *) {
    const char *idx = as_utf8(self->index_path);
    const char *gz = as_utf8(self->gz_path);
    if (!idx || !gz) {
        PyErr_Clear();
        Py_RETURN_FALSE;
    }
    bool has = false;
    if (!run_blocking_r(
            [&] {
                auto opened = dftracer::utils::trace::index::Index::open(idx);
                if (!opened) return false;
                auto snapshot = opened->snapshot();
                if (!snapshot) return false;
                const dftracer::utils::dstd::String logical =
                    dftracer::utils::fileio::get_logical_path(gz);
                const auto file = snapshot->file(logical);
                return file && dftracer::utils::trace::index::extension_current(
                                   *snapshot, *file,
                                   dftracer::utils::trace::index::store::
                                       IndexExtension::Stats);
            },
            has))
        PyErr_Clear();
    return PyBool_FromLong(has);
}

static PyObject *CheckpointIndexer_gz_path(CheckpointIndexerObject *self,
                                           void *) {
    Py_INCREF(self->gz_path);
    return self->gz_path;
}

static PyObject *CheckpointIndexer_index_path(CheckpointIndexerObject *self,
                                              void *) {
    Py_INCREF(self->index_path);
    return self->index_path;
}

static PyObject *CheckpointIndexer_checkpoint_size(
    CheckpointIndexerObject *self, void *) {
    return PyLong_FromUnsignedLongLong(self->checkpoint_size);
}

static PyObject *CheckpointIndexer_enter(CheckpointIndexerObject *self,
                                         PyObject *Py_UNUSED(ignored)) {
    Py_INCREF(self);
    return (PyObject *)self;
}

static PyObject *CheckpointIndexer_close(CheckpointIndexerObject *self,
                                         PyObject *Py_UNUSED(ignored)) {
    CheckpointIndexer_release_handle(self);
    Py_RETURN_NONE;
}

static PyObject *CheckpointIndexer_exit(CheckpointIndexerObject *self,
                                        PyObject *) {
    CheckpointIndexer_release_handle(self);
    Py_RETURN_NONE;
}

static PyMethodDef CheckpointIndexer_methods[] = {
    {"build", DFTRACER_UTILS_PYCFUNCTION(CheckpointIndexer_build), METH_NOARGS,
     "build()\n"
     "--\n"
     "\n"
     "Build or rebuild the index.\n"},
    {"build_async", DFTRACER_UTILS_PYCFUNCTION(CheckpointIndexer_build_async),
     METH_NOARGS,
     "build_async() -> TaskHandle[None]\n"
     "--\n"
     "\n"
     "Start the same build on the Runtime and return at once. The handle's\n"
     "get() raises the error build() would.\n"},
    {"need_rebuild",
     DFTRACER_UTILS_PYCFUNCTION(
         CheckpointIndexer_flag<&CheckpointIndexer::need_rebuild>),
     METH_NOARGS, "Check if a rebuild is needed."},
    {"exists",
     DFTRACER_UTILS_PYCFUNCTION(
         CheckpointIndexer_flag<&CheckpointIndexer::exists>),
     METH_NOARGS, "Check if the .dftindex store exists."},
    {"get_max_bytes",
     DFTRACER_UTILS_PYCFUNCTION(
         CheckpointIndexer_count<&CheckpointIndexer::max_bytes>),
     METH_NOARGS, "Get the maximum uncompressed bytes in the indexed file."},
    {"get_num_lines",
     DFTRACER_UTILS_PYCFUNCTION(
         CheckpointIndexer_count<&CheckpointIndexer::line_count>),
     METH_NOARGS, "Get the total number of lines in the indexed file."},
    {"close", DFTRACER_UTILS_PYCFUNCTION(CheckpointIndexer_close), METH_NOARGS,
     "Release this Python wrapper's native indexer handle."},
    {"__enter__", DFTRACER_UTILS_PYCFUNCTION(CheckpointIndexer_enter),
     METH_NOARGS, "Enter the runtime context for the with statement."},
    {"__exit__", DFTRACER_UTILS_PYCFUNCTION(CheckpointIndexer_exit),
     METH_VARARGS, "Release this Python wrapper on context exit."},
    {NULL, NULL, 0, NULL} /* Sentinel */
};

static PyGetSetDef CheckpointIndexer_getsetters[] = {
    {"gz_path", (getter)CheckpointIndexer_gz_path, NULL,
     "Path to the gzip file", NULL},
    {"index_dir", (getter)CheckpointIndexer_index_path, NULL,
     "Path to the .dftindex store", NULL},
    {"checkpoint_size", (getter)CheckpointIndexer_checkpoint_size, NULL,
     "Checkpoint size in bytes", NULL},
    {"has_bloom", (getter)CheckpointIndexer_has_bloom, NULL,
     "Whether bloom data exists in index", NULL},
    {NULL, NULL, NULL, NULL, NULL} /* Sentinel */
};

PyTypeObject CheckpointIndexerType = {
    .ob_base = PyVarObject_HEAD_INIT(NULL, 0).tp_name =
        "dftracer.utils.dftracer_utils_ext.CheckpointIndexer",
    .tp_basicsize = sizeof(CheckpointIndexerObject),
    .tp_dealloc = (destructor)CheckpointIndexer_dealloc,
    .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE,
    .tp_doc =
        "CheckpointIndexer(gz_path, index_dir=None, checkpoint_size=33554432, "
        "force=False, build_bloom=False, runtime=None)\n"
        "--\n"
        "\n"
        "Checkpoint indexer for single-file checkpoint-level operations on a "
        "gzip trace.\n"
        "\n"
        "Args:\n"
        "    gz_path (str): Path to the gzip trace file.\n"
        "    index_dir (str or None): Path to the .dftindex store. If None,\n"
        "        uses the root-local \".dftindex\" next to gz_path.\n"
        "    checkpoint_size (int): Checkpoint size in bytes for index\n"
        "        building (default 1 MB).\n"
        "    force (bool): If True, rebuild the index even if it\n"
        "        exists.\n"
        "    build_bloom (bool): If True, build bloom filter data in the\n"
        "        index.\n"
        "    runtime (Runtime or None): Runtime instance for thread pool\n"
        "        control. If None, uses the default global Runtime.\n",
    .tp_methods = CheckpointIndexer_methods,
    .tp_getset = CheckpointIndexer_getsetters,
    .tp_init = (initproc)CheckpointIndexer_init,
    .tp_new = CheckpointIndexer_new,
};

int dftracer::utils::python::index::init_checkpoint_indexer(PyObject *m) {
    if (register_type(m, &CheckpointIndexerType, "CheckpointIndexer") < 0)
        return -1;

    return 0;
}
