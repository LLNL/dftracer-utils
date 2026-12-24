// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_CORE_LIST_HELPERS_H
#define DFTRACER_UTILS_PYTHON_CORE_LIST_HELPERS_H

#include <Python.h>
#include <dftracer/utils/dstd/path.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/python/core/str_helpers.h>

#include <cstddef>
#include <type_traits>

// Append the strings of a Python list to `out`. NULL or None is a no-op
// success (callers that require the argument reject None before calling). A
// non-list argument or a non-str item sets TypeError (mentioning `argname`)
// and returns false; `out` may be partially filled in that case.
inline bool parse_str_list(
    PyObject *obj, const char *argname,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> &out) {
    if (!obj || obj == Py_None) return true;
    if (!PyList_Check(obj)) {
        PyErr_Format(PyExc_TypeError, "%s must be a list of str", argname);
        return false;
    }
    Py_ssize_t n = PyList_Size(obj);
    out.reserve(out.size() + static_cast<std::size_t>(n));
    for (Py_ssize_t i = 0; i < n; ++i) {
        PyObject *item = PyList_GetItem(obj, i);
        if (!PyUnicode_Check(item)) {
            PyErr_Format(PyExc_TypeError, "%s items must be str", argname);
            return false;
        }
        Py_ssize_t len = 0;
        const char *s = utf8_name(item, &len);
        if (!s) return false;
        out.emplace_back(s, static_cast<std::size_t>(len));
    }
    return true;
}

// New Python list of make(item) for each of `items`, which must have size()
// and operator[]. `make` returns a new reference, or null with the error set;
// the list steals each one. NULL with the error set on failure, so nothing
// leaks.
template <class Items, class Make>
inline PyObject *list_from(Items &&items, Make make) {
    PyObject *list = PyList_New(static_cast<Py_ssize_t>(items.size()));
    if (!list) return nullptr;
    for (std::size_t i = 0; i < items.size(); ++i) {
        PyObject *item = make(items[i]);
        if (!item) {
            Py_DECREF(list);
            return nullptr;
        }
        PyList_SET_ITEM(list, static_cast<Py_ssize_t>(i), item);  // steals
    }
    return list;
}

// New Python list of the strings of `items`, whose elements convert to a
// StringView or are a dstd::Path. NULL with the error set on failure.
template <class Items>
inline PyObject *str_list_from(const Items &items) {
    return list_from(items, [](const auto &text) {
        const dftracer::utils::dstd::StringView view = [&] {
            if constexpr (std::is_same_v<std::decay_t<decltype(text)>,
                                         dftracer::utils::dstd::Path>)
                return text.str();
            else
                return dftracer::utils::dstd::StringView(text);
        }();
        return PyUnicode_FromStringAndSize(
            view.data(), static_cast<Py_ssize_t>(view.size()));
    });
}

// New tuple of `first` and of what `second` makes. It takes both references.
// NULL with the error set when either is NULL, and `second` does not run when
// `first` is NULL.
template <class Second>
inline PyObject *pair_steal(PyObject *first, Second second) {
    if (!first) return nullptr;
    PyObject *made = second();
    if (!made) {
        Py_DECREF(first);
        return nullptr;
    }
    return Py_BuildValue("NN", first, made);
}

#endif  // DFTRACER_UTILS_PYTHON_CORE_LIST_HELPERS_H
