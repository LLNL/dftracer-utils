// SPDX-License-Identifier: MIT
// The Python view of the dataframe op registry: op_list / op_info for
// discovery, and one generic op_run that decodes an op's packed signature to
// marshal the Python arguments into dftu_op_arg and hand columns to/from the
// engine. All work is the C ABI's (dftu_op_*); this file only marshals.

#include <dftracer/utils/common/config.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/op_failure.h>
#include <dftracer/utils/dataframe/internal/scalar.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/scalar_helpers.h>
#include <dftracer/utils/python/core/str_helpers.h>
#include <dftracer/utils/python/frame/ops.h>
#include <dftracer/utils/python/frame/series.h>
#include <dftracer/utils/python/frame/series_detail.h>

namespace dftracer::utils::python::frame {
namespace {

PyObject* op_list(PyObject*, PyObject*) {
    std::uint32_t n = dftu_op_count();
    PyObject* out = PyList_New(n);
    if (!out) return nullptr;
    for (std::uint32_t i = 0; i < n; ++i) {
        const dftu_op_desc* op = dftu_op_at(i);
        PyObject* name = PyUnicode_FromString(op ? op->name : "");
        if (!name) {
            Py_DECREF(out);
            return nullptr;
        }
        PyList_SET_ITEM(out, i, name);  // steals name
    }
    return out;
}

PyObject* op_info(PyObject*, PyObject* args) {
    const char* name = nullptr;
    if (!PyArg_ParseTuple(args, "s", &name)) return nullptr;
    const dftu_op_desc* op = dftu_op_find(name);
    if (!op) {
        PyErr_Format(PyExc_KeyError, "no op named '%s'", name);
        return nullptr;
    }
    const char* kind = "series";
    switch (dftu_op_kind_of(op->sig)) {
        case DFTU_OP_KIND_SERIES:
            kind = "series";
            break;
        case DFTU_OP_KIND_AGGREGATE:
            kind = "aggregate";
            break;
        case DFTU_OP_KIND_FRAME:
            kind = "frame";
            break;
        case DFTU_OP_KIND_LAZY:
            kind = "lazy";
            break;
    }
    return Py_BuildValue("{s:s,s:s,s:I,s:s}", "name", op->name, "kind", kind,
                         "arity", dftu_op_arity(op->sig), "signature",
                         dftu_op_signature(op->sig));
}

using series_detail::scalar_to_py;  // numbers, str, and the refusal TypeError

// The option number `a` as the operand `v` of the option token `tok`, the
// `slot`-th scalar of the call ('a' for 0, 'b' for 1). The value is converted
// as a plan step converts it and read as the token reads it, so the eager op
// and the plan accept the same values and refuse the others with one error.
bool py_option(const char* op, int slot, dftu_op_tok tok, PyObject* a,
               dftu_op_val& v) {
    dftu_scalar s{};
    if (tok == DFTU_TOK_F64 && !PyLong_Check(a)) {
        const double d = PyFloat_AsDouble(a);
        if (d == -1.0 && PyErr_Occurred()) return false;
        s.kind = DFTU_SCALAR_TAG_F64;
        s.value.d = d;
    } else {
        PyObject* number = PyNumber_Index(a);
        if (!number) return false;
        const bool ok = py_to_scalar(number, &s);
        Py_DECREF(number);
        if (!ok) return false;
    }
    if (dataframe::read_option(tok, s, v)) return true;
    const dstd::String why =
        dataframe::option_refusal(dstd::StringView(op), slot, tok, s);
    PyErr_Format(core::g_dft_value_error, "%s", why.c_str());
    return false;
}

PyObject* op_run(PyObject*, PyObject* args) {
    Py_ssize_t nargs = PyTuple_GET_SIZE(args);
    if (nargs < 1) {
        PyErr_SetString(PyExc_TypeError,
                        "op_run(name, *args): name is required");
        return nullptr;
    }
    const char* name = as_utf8(PyTuple_GET_ITEM(args, 0));
    if (!name) return nullptr;
    const dftu_op_desc* op = dftu_op_find(name);
    if (!op) {
        PyErr_Format(PyExc_KeyError, "no op named '%s'", name);
        return nullptr;
    }

    if (dftu_op_kind_of(op->sig) == DFTU_OP_KIND_FRAME) {
        PyErr_Format(
            PyExc_NotImplementedError,
            "op '%s' is a frame op; call the matching DataFrame method", name);
        return nullptr;
    }
    if (dftu_op_kind_of(op->sig) == DFTU_OP_KIND_LAZY) {
        PyErr_Format(PyExc_NotImplementedError,
                     "op '%s' is a lazy op; call the matching LazyFrame method",
                     name);
        return nullptr;
    }

    // Walk the signature's operand tokens in order, pulling each from the next
    // positional argument: a column into `in`, every other operand into the
    // matching args[i] slot.
    const dftu_series* in[2] = {nullptr, nullptr};
    std::uint32_t n_series = 0;
    dftu_op_arg arg{};
    Py_ssize_t next = 1;
    int scalar_slot = 0;
    for (int i = 0; i < DFTU_OP_MAX_ARGS; ++i) {
        dftu_op_tok t = DFTU_OP_SIG_ARG(op->sig, i);
        if (t == DFTU_TOK_NONE) break;
        if (next >= nargs) {
            PyErr_Format(PyExc_TypeError, "op '%s' expects more arguments",
                         name);
            return nullptr;
        }
        PyObject* a = PyTuple_GET_ITEM(args, next++);
        dftu_op_val& slot = arg.args[i];
        switch (t) {
            case DFTU_TOK_SERIES: {
                const dataframe::Series* s = unwrap_vec_column(a);
                if (!s) {
                    PyErr_Format(PyExc_TypeError,
                                 "op '%s' argument %zd must be a Series", name,
                                 next - 1);
                    return nullptr;
                }
                // Series ride in[] for series-return ops and args[i] for
                // aggregate/frame ops (e.g. dot's second column).
                slot.series = s->handle();
                if (n_series < 2) in[n_series++] = s->handle();
                break;
            }
            case DFTU_TOK_SCALAR:
                if (!py_to_op_scalar(name, a, &slot.scalar)) return nullptr;
                ++scalar_slot;
                break;
            case DFTU_TOK_F64:
            case DFTU_TOK_CMP:
            case DFTU_TOK_PRIM:
            case DFTU_TOK_LOGICAL:
            case DFTU_TOK_DTYPE:
            case DFTU_TOK_REDUCE:
            case DFTU_TOK_I32:
            case DFTU_TOK_RANK:
            case DFTU_TOK_ROLLING:
            case DFTU_TOK_I64:
            case DFTU_TOK_U64:
                if (!py_option(name, scalar_slot++, t, a, slot)) return nullptr;
                break;
            case DFTU_TOK_STR: {
                Py_ssize_t len = 0;
                const char* p = PyUnicode_AsUTF8AndSize(a, &len);
                if (!p) return nullptr;
                slot.str.ptr = p;
                slot.str.len = static_cast<std::int32_t>(len);
                break;
            }
            case DFTU_TOK_CHAR: {
                Py_ssize_t len = 0;
                const char* p = PyUnicode_AsUTF8AndSize(a, &len);
                if (!p) return nullptr;
                if (len != 1) {
                    PyErr_Format(PyExc_ValueError,
                                 "op '%s' expects a single character", name);
                    return nullptr;
                }
                slot.ch = p[0];
                break;
            }
            case DFTU_TOK_FRAME:
            case DFTU_TOK_LAZY:
            case DFTU_TOK_STRLIST:
            case DFTU_TOK_I32LIST:
            case DFTU_TOK_I64LIST:
            case DFTU_TOK_EXPR:
            case DFTU_TOK_AGGLIST:
            case DFTU_TOK_WINLIST:
            case DFTU_TOK_DUQL:
                PyErr_Format(PyExc_NotImplementedError,
                             "op '%s' takes a frame/plan/list/expr/query "
                             "operand not yet runnable via ops.run",
                             name);
                return nullptr;
            case DFTU_TOK_NONE:
            case DFTU_TOK_BOOL:
                break;
        }
    }
    if (next != nargs) {
        PyErr_Format(PyExc_TypeError, "op '%s' got too many arguments", name);
        return nullptr;
    }

    if (dftu_op_kind_of(op->sig) == DFTU_OP_KIND_SERIES) {
        dftu_series* out = dftu_op_run(op, in, n_series, &arg);
        if (!out) {
            const char* why =
                dataframe::op_failure_reason(dstd::StringView(name));
            PyErr_Format(core::g_dft_value_error, "op '%s' failed%s%s", name,
                         why ? ": " : "", why ? why : "");
            return nullptr;
        }
        return wrap_vec_column(dataframe::Series{out});
    }
    int ok = 0;
    dftu_scalar r = dftu_op_run_aggregate(op, in[0], &arg, &ok);
    if (!ok) {
        PyErr_Format(core::g_dft_value_error, "op '%s' failed", name);
        return nullptr;
    }
    return scalar_to_py(r);
}

PyMethodDef ops_methods[] = {
    {"op_list", op_list, METH_NOARGS,
     "op_list(): the names of every registered op."},
    {"op_info", op_info, METH_VARARGS,
     "op_info(name): {name, kind, arity, signature} for a registered op."},
    {"op_run", op_run, METH_VARARGS,
     "op_run(name, *args): run a registered op; columns are Series, other "
     "operands follow the op's signature. Returns a Series or a scalar."},
    {nullptr, nullptr, 0, nullptr}};

}  // namespace

int init_ops(PyObject* m) { return PyModule_AddFunctions(m, ops_methods); }

}  // namespace dftracer::utils::python::frame
