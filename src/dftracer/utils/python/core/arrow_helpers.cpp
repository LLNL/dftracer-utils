// SPDX-License-Identifier: MIT

#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/python/core/arrow_batch_capsule.h>
#include <dftracer/utils/python/core/arrow_helpers.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/list_helpers.h>

namespace dftracer::utils::python::core {

PyObject *wrap_arrow_result(Batch result) {
    if (!result.is_valid()) {
        PyErr_SetString(PyExc_RuntimeError, "Cannot wrap invalid Batch");
        return NULL;
    }

    auto *cap = (ArrowBatchCapsuleObject *)ArrowBatchCapsuleType.tp_alloc(
        &ArrowBatchCapsuleType, 0);
    if (!cap) return NULL;

    cap->result = new Batch(std::move(result));
    return (PyObject *)cap;
}

bool no_requested_schema(PyObject *requested_schema) {
    if (requested_schema != nullptr && requested_schema != Py_None) {
        PyErr_SetString(PyExc_NotImplementedError,
                        "requested_schema casting is not supported; pass "
                        "None to use the native schema.");
        return false;
    }
    return true;
}

namespace {

template <class T>
PyObject *capsule_of(dstd::UniquePtr<T> object) {
    PyObject *cap = PyCapsule_New(object.get(), ARROW_CAPSULE_NAME<T>,
                                  release_arrow_capsule<T>);
    if (cap == nullptr) {
        if (object->release != nullptr) object->release(object.get());
        return nullptr;
    }
    object.release();
    return cap;
}

}  // namespace

PyObject *stream_capsule(dstd::UniquePtr<ArrowArrayStream> stream) {
    return capsule_of(std::move(stream));
}

dstd::UniquePtr<ArrowArrayStream> take_arrow_stream(PyObject *obj) {
    PyObject *cap = PyObject_CallMethod(obj, "__arrow_c_stream__", nullptr);
    if (cap == nullptr) return nullptr;
    auto *stream = static_cast<ArrowArrayStream *>(
        PyCapsule_GetPointer(cap, ARROW_CAPSULE_NAME<ArrowArrayStream>));
    if (stream == nullptr) {
        Py_DECREF(cap);
        return nullptr;
    }
    auto moved = dstd::make_unique<ArrowArrayStream>(*stream);
    stream->release = nullptr;
    Py_DECREF(cap);
    return moved;
}

PyObject *array_capsules(dstd::Result<Batch> batch) {
    if (!batch) {
        set_py_error(batch.error());
        return nullptr;
    }
    auto schema = dstd::make_unique<ArrowSchema>();
    auto array = dstd::make_unique<ArrowArray>();
    batch->release_into(schema.get(), array.get());
    PyObject *scap = capsule_of(std::move(schema));
    if (scap == nullptr) {
        if (array->release != nullptr) array->release(array.get());
        return nullptr;
    }
    return pair_steal(scap, [&] { return capsule_of(std::move(array)); });
}

}  // namespace dftracer::utils::python::core
