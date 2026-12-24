// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_PYTHON_FRAME_AGG_HELPERS_H
#define DFTRACER_UTILS_PYTHON_FRAME_AGG_HELPERS_H

#include <Python.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/to_chars.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/python/core/list_helpers.h>
#include <dftracer/utils/python/core/seq_helpers.h>

#include <cmath>
#include <cstdint>
#include <stdexcept>
#include <string>

namespace dftracer::utils::python::frame {

// A leading double of `text` as std::stod reads it: optional space and '+',
// then a number. Throws std::invalid_argument when there is none.
inline double parse_double(dftracer::utils::dstd::StringView text) {
    const char* first = text.data();
    const char* last = first + text.size();
    while (first < last &&
           (*first == ' ' || (*first >= '\t' && *first <= '\r')))
        ++first;
    if (first < last && *first == '+') ++first;
    double value = 0.0;
    if (dftracer::utils::dstd::from_chars(
            {first, static_cast<std::size_t>(last - first)}, value)
            .ec != std::errc{})
        throw std::invalid_argument("stod: no conversion");
    return value;
}

// Parse an "op[:column[:out[:by[:param[:interp[:form]]]]]]" aggregate spec:
// `out` defaults to "op" or "op_column", `by` is a two-column op's second
// input, `param` a quantile or k, `interp` and `form` a quantile's codes.
// Throws std::invalid_argument on a bad op or a bad param.
inline dftracer::utils::dataframe::GroupAgg group_agg_from_spec(
    dftracer::utils::dstd::StringView spec) {
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::StringView> parts;
    std::size_t start = 0;
    while (true) {
        const std::size_t colon = spec.find(':', start);
        parts.push_back(
            spec.substr(start, colon == dftracer::utils::dstd::StringView::npos
                                   ? dftracer::utils::dstd::StringView::npos
                                   : colon - start));
        if (colon == dftracer::utils::dstd::StringView::npos) break;
        start = colon + 1;
    }
    dataframe::GroupAgg a;
    const auto op = dataframe::agg_from_string(parts[0]);
    if (!op) throw std::invalid_argument(op.error().c_str());
    a.op = *op;
    if (parts.size() == 1) {
        a.out = parts[0];
        return a;
    }
    a.column = parts[1];
    if (parts.size() > 2)
        a.out = parts[2];
    else
        a.out = dftracer::utils::dstd::fmt<"{}_{}">(parts[0], a.column);
    if (parts.size() > 3) a.by = parts[3];
    if (parts.size() > 4 && !parts[4].empty()) a.param = parse_double(parts[4]);
    if (parts.size() > 5 && !parts[5].empty()) {
        const double code = parse_double(parts[5]);
        if (!(code >= 0.0 && code <= 4.0) || code != std::floor(code))
            throw std::invalid_argument("bad quantile interpolation code");
        a.interp = static_cast<dataframe::Interpolation>(
            static_cast<std::int32_t>(code));
    }
    if (parts.size() > 6 && !parts[6].empty()) {
        if (parts[6] != "0" && parts[6] != "1")
            throw std::invalid_argument("bad quantile form code");
        a.form = parts[6] == "1" ? dataframe::QuantileForm::Numpy
                                 : dataframe::QuantileForm::PandasGroup;
    }
    return a;
}

// An aggregate as the spec tuple (op, column, out, by, param, interp, form):
// the fields of a spec string, with no ':' to keep out of a name.
inline PyObject* agg_spec_tuple(const dftracer::utils::dataframe::GroupAgg& a) {
    const dftracer::utils::dstd::String op =
        dftracer::utils::dataframe::to_string(a.op);
    const dftracer::utils::dstd::StringView names[4] = {op, a.column, a.out,
                                                        a.by};
    PyObject* t = PyTuple_New(7);
    if (!t) return nullptr;
    for (Py_ssize_t i = 0; i < 4; ++i) {
        PyObject* s = PyUnicode_FromStringAndSize(
            names[i].data(), static_cast<Py_ssize_t>(names[i].size()));
        if (!s) {
            Py_DECREF(t);
            return nullptr;
        }
        PyTuple_SET_ITEM(t, i, s);
    }
    PyObject* rest[3] = {PyFloat_FromDouble(a.param),
                         PyLong_FromLong(static_cast<long>(a.interp)),
                         PyLong_FromLong(static_cast<long>(a.form))};
    for (Py_ssize_t i = 0; i < 3; ++i) {
        if (!rest[i]) {
            for (PyObject* r : rest) Py_XDECREF(r);
            Py_DECREF(t);
            return nullptr;
        }
    }
    for (Py_ssize_t i = 0; i < 3; ++i) PyTuple_SET_ITEM(t, 4 + i, rest[i]);
    return t;
}

// The spec tuples of a broadcast, for the Python GroupBy to hand back to the
// group_by.
inline PyObject* reduce_spec_tuples(
    dftracer::utils::dstd::Span<const dftracer::utils::dataframe::GroupAgg>
        aggs) {
    return list_from(aggs, agg_spec_tuple);
}

// Parse a spec tuple (op, column, out, by, param, interp, form), as
// @ref agg_spec_tuple gives, into a GroupAgg.
inline bool group_agg_from_tuple(PyObject* item,
                                 dftracer::utils::dataframe::GroupAgg& out) {
    PyObject* fields[4] = {};
    double param = 0.0;
    int interp = 0, form = 0;
    if (!PyArg_ParseTuple(item, "UUUUdii:aggregate spec", &fields[0],
                          &fields[1], &fields[2], &fields[3], &param, &interp,
                          &form))
        return false;
    const char* text[4] = {};
    Py_ssize_t len[4] = {};
    for (int i = 0; i < 4; ++i)
        if (!(text[i] = utf8_name(fields[i], &len[i]))) return false;
    const char* op = text[0];
    const Py_ssize_t nop = len[0];
    const auto parsed = dataframe::agg_from_string(
        dftracer::utils::dstd::StringView(op, static_cast<std::size_t>(nop)));
    if (!parsed) {
        PyErr_SetString(PyExc_ValueError, parsed.error().c_str());
        return false;
    }
    if (interp < 0 || interp > 4 || (form != 0 && form != 1)) {
        PyErr_SetString(PyExc_ValueError, "bad quantile code in an agg spec");
        return false;
    }
    out.op = *parsed;
    out.column.assign(text[1], static_cast<std::size_t>(len[1]));
    out.out.assign(text[2], static_cast<std::size_t>(len[2]));
    out.by.assign(text[3], static_cast<std::size_t>(len[3]));
    out.param = param;
    out.interp = static_cast<dataframe::Interpolation>(interp);
    out.form = form == 1 ? dataframe::QuantileForm::Numpy
                         : dataframe::QuantileForm::PandasGroup;
    return true;
}

// Parse a UDAF spec (name, out, [column, ...]) into a GroupAgg: `column` is the
// first argument and `args` the others.
inline bool udaf_agg_from_tuple(PyObject* item,
                                dftracer::utils::dataframe::GroupAgg& out) {
    if (PyTuple_GET_SIZE(item) != 3 ||
        !PyList_Check(PyTuple_GET_ITEM(item, 2))) {
        PyErr_SetString(PyExc_TypeError,
                        "a udaf spec is (name, out, [column, ...])");
        return false;
    }
    PyObject* columns = PyTuple_GET_ITEM(item, 2);
    const char* fn = as_utf8(PyTuple_GET_ITEM(item, 0));
    const char* name = fn ? as_utf8(PyTuple_GET_ITEM(item, 1)) : nullptr;
    if (!name) return false;
    out.op = dftracer::utils::dataframe::Agg::Udaf;
    out.fn = fn;
    out.out = name;
    for (Py_ssize_t i = 0; i < PyList_GET_SIZE(columns); ++i) {
        const char* c = as_utf8(PyList_GET_ITEM(columns, i));
        if (!c) return false;
        if (i == 0)
            out.column = c;
        else
            out.args.emplace_back(c);
    }
    return true;
}

// One aggregate of a native group_by: a spec string, a spec tuple or a UDAF
// tuple (name, out, [column, ...]).
inline bool group_agg_from_item(PyObject* item,
                                dftracer::utils::dataframe::GroupAgg& out) {
    if (PyTuple_Check(item))
        return PyTuple_GET_SIZE(item) == 7 ? group_agg_from_tuple(item, out)
                                           : udaf_agg_from_tuple(item, out);
    const char* s = as_utf8(item);
    if (!s) return false;
    return core::guard([&] {
        out = group_agg_from_spec(s);
        return true;
    });
}

// Parse a sequence of agg specs into GroupAgg records, each as
// @ref group_agg_from_item reads it.
inline bool aggs_from_seq(
    PyObject* obj,
    dftracer::utils::dstd::Vector<dftracer::utils::dataframe::GroupAgg>& out) {
    return core::parse_seq<dftracer::utils::dataframe::GroupAgg>(
        obj, "aggs must be a sequence of str or spec tuples", out,
        [](PyObject* item,
           dftracer::utils::dstd::Vector<dftracer::utils::dataframe::GroupAgg>&
               o) {
            dftracer::utils::dataframe::GroupAgg a;
            if (!group_agg_from_item(item, a)) return false;
            o.push_back(std::move(a));
            return true;
        });
}

// Parse a group_by key argument that is either one column name or a sequence
// of names (native multi-key entry point). Appends to `out`.
inline bool strings_from_str_or_seq(
    PyObject* obj,
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String>& out) {
    return core::parse_str_or_seq(obj, "key must be a str or a sequence of str",
                                  out);
}

}  // namespace dftracer::utils::python::frame

#endif  // DFTRACER_UTILS_PYTHON_FRAME_AGG_HELPERS_H
