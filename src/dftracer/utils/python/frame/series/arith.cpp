// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/kernels/kernels.h>
#include <dftracer/utils/dataframe/kernels/prims.h>
#include <dftracer/utils/dataframe/kernels/string_ops.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/method.h>
#include <dftracer/utils/python/core/scalar_helpers.h>
#include <dftracer/utils/python/frame/series_detail.h>

#include <cstdint>
#include <cstring>
#include <utility>

namespace dftracer::utils::python::frame::series_detail {

namespace {

bool is_text(TypeId t) {
    return t == TypeId::String || t == TypeId::LargeString;
}

// Arithmetic between two dtypes that promotion cannot reconcile (e.g. a
// non-numeric column) is a dtype mismatch, not the generic "null column"
// failure other kernels use - name both dtypes so the caller knows what to
// cast.
PyObject* make_arith_series(Series&& col, TypeId a_type, TypeId b_type) {
    if (!col.valid()) {
        PyErr_Format(PyExc_TypeError, "unsupported operand dtypes: %s and %s",
                     dataframe::type_name(a_type),
                     dataframe::type_name(b_type));
        return nullptr;
    }
    return make_series(std::move(col));
}

// A String column plus a str, either side, as pandas concatenates them. The
// str is repeated into a column, a copy that str_cat needs; it takes the
// column's row labels so the two line up.
PyObject* text_add_str(PyObject* self, PyObject* text, bool text_first) {
    Held held(self);
    Series* a = held.get();
    if (!a) return nullptr;
    Py_ssize_t size = 0;
    const char* p = PyUnicode_AsUTF8AndSize(text, &size);
    if (!p) return nullptr;
    const dstd::StringView piece(p, static_cast<std::size_t>(size));
    Series out =
        kernel(*a, [&] { return dataframe::str_affix(*a, piece, text_first); });
    return make_arith_series(named_like(std::move(out), *a), a->type(),
                             TypeId::String);
}

// The operands of a Series-Series op aligned on their row labels as pandas
// does (see dataframe::align_labels): `a` and `b` are repointed at the aligned
// pair, kept in `store`. Two positional operands stay as they are. False with
// a ValueError set when the labels cannot align.
bool align_operands(Series*& a, Series*& b, dataframe::AlignedSeries& store) {
    if (!a->has_index() && !b->has_index()) return true;
    auto aligned = dataframe::align_labels(*a, *b);
    if (!aligned) {
        PyErr_SetString(core::g_dft_value_error, aligned.error().c_str());
        return false;
    }
    store = std::move(*aligned);
    a = &store.left;
    b = &store.right;
    return true;
}

enum class ScalarOp { Add, Sub, Mul, Div };

// How an int outside Int64 reaches a column: refused, read as a uint64, or
// read as a double. `UnsignedOnly` refuses those and a negative int too.
enum class WideInt { Refuse, AsUint64, AsDouble, UnsignedOnly };

bool is_unsigned_int(TypeId t) {
    return t == TypeId::Uint8 || t == TypeId::Uint16 || t == TypeId::Uint32 ||
           t == TypeId::Uint64;
}

bool is_signed_int(TypeId t) {
    return t == TypeId::Int8 || t == TypeId::Int16 || t == TypeId::Int32 ||
           t == TypeId::Int64;
}

// The WideInt of a column of `type`, as numpy 2 reads an int there: a UInt64
// column takes it as a uint64, any unsigned column refuses a negative int, a
// float column takes it as a double. A Float16 column computes in Float32
// here, where numpy keeps float16 and overflows to inf.
WideInt wide_int_for(TypeId type) {
    if (type == TypeId::Uint64) return WideInt::AsUint64;
    if (is_unsigned_int(type)) return WideInt::UnsignedOnly;
    if (type == TypeId::Float16 || type == TypeId::Float32 ||
        type == TypeId::Float64)
        return WideInt::AsDouble;
    return WideInt::Refuse;
}

// The range of a narrow integer column, or false for any other column.
bool narrow_int_range(TypeId t, std::int64_t& lo, std::int64_t& hi) {
    switch (t) {
        case TypeId::Int8:
            lo = INT8_MIN, hi = INT8_MAX;
            return true;
        case TypeId::Int16:
            lo = INT16_MIN, hi = INT16_MAX;
            return true;
        case TypeId::Int32:
            lo = INT32_MIN, hi = INT32_MAX;
            return true;
        case TypeId::Uint8:
            lo = 0, hi = UINT8_MAX;
            return true;
        case TypeId::Uint16:
            lo = 0, hi = UINT16_MAX;
            return true;
        case TypeId::Uint32:
            lo = 0, hi = UINT32_MAX;
            return true;
        default:
            return false;
    }
}

// `fn(v, type)` with a Python number as an f64 (a float), an i64 (an int) or,
// per `column`, a u64 or an f64 for an int outside Int64; null with the error
// set otherwise. An int must fit a narrow integer column, as numpy 2 asks; the
// kernel then applies numpy's weak-scalar rule.
template <class Fn>
PyObject* with_number(PyObject* value, TypeId column, Fn fn) {
    const WideInt wide = wide_int_for(column);
    if (PyFloat_Check(value)) {
        const double v = PyFloat_AsDouble(value);
        if (v == -1.0 && PyErr_Occurred()) return nullptr;
        return fn(v, TypeId::Float64);
    }
    int overflow = 0;
    const long long v = PyLong_AsLongLongAndOverflow(value, &overflow);
    if (v == -1 && PyErr_Occurred()) return nullptr;
    const bool unsigned_column =
        wide == WideInt::AsUint64 || wide == WideInt::UnsignedOnly;
    if (unsigned_column && (overflow < 0 || (overflow == 0 && v < 0))) {
        PyErr_SetString(
            PyExc_OverflowError,
            "a negative int is out of range for an unsigned column");
        return nullptr;
    }
    std::int64_t lo = 0, hi = 0;
    if (overflow == 0 && narrow_int_range(column, lo, hi) &&
        (v < lo || v > hi)) {
        PyErr_Format(PyExc_OverflowError,
                     "Python integer %lld out of bounds for %s", v,
                     dataframe::type_name(column));
        return nullptr;
    }
    if (overflow == 0) return fn(static_cast<std::int64_t>(v), TypeId::Int64);
    if (wide == WideInt::AsDouble) {
        const double d = PyLong_AsDouble(value);
        if (d == -1.0 && PyErr_Occurred()) return nullptr;
        return fn(d, TypeId::Float64);
    }
    if (wide == WideInt::AsUint64 && overflow > 0) {
        const unsigned long long u = PyLong_AsUnsignedLongLong(value);
        if (u == static_cast<unsigned long long>(-1) && PyErr_Occurred())
            return nullptr;
        return fn(static_cast<std::uint64_t>(u), TypeId::Uint64);
    }
    PyErr_SetString(PyExc_OverflowError, "int too big to convert");
    return nullptr;
}

template <class T>
PyObject* scalar_apply(Series* a, ScalarOp op, T v, TypeId out_type) {
    auto run = [&](auto kernel_fn) {
        return make_arith_series(named_like(kernel(*a, kernel_fn), *a),
                                 a->type(), out_type);
    };
    if (op == ScalarOp::Mul)
        return run([&] { return dataframe::mul_scalar(*a, v); });
    if (op == ScalarOp::Div)
        return run([&] { return dataframe::div_scalar(*a, v); });
    if (op == ScalarOp::Sub)
        return run([&] { return dataframe::sub_scalar(*a, v); });
    return run([&] { return dataframe::add_scalar(*a, v); });
}

PyObject* scalar_op(PyObject* self, PyObject* value, ScalarOp op) {
    Held held_a(self);
    Series* a = held_a.get();
    if (!a) return nullptr;
    return with_number(value, a->type(), [&](auto v, TypeId out_type) {
        return scalar_apply(a, op, v, out_type);
    });
}

// k - s as (-s) + k, whose negation is exact on a float column, so 5.0 - 5.0
// stays +0.0. A float k on an integer column negates a Float64 copy, as numpy
// casts first, so the negation never wraps at the type's minimum.
PyObject* reflected_sub(PyObject* self, PyObject* k) {
    Held held(self);
    Series* s = held.get();
    if (!s) return nullptr;
    const TypeId t = s->type();
    Series as_float;
    if (PyFloat_Check(k) && (is_unsigned_int(t) || is_signed_int(t))) {
        as_float = named_like(
            kernel(*s, [&] { return s->cast(TypeId::Float64); }), *s);
        if (!as_float.valid())
            return make_arith_series(std::move(as_float), t, TypeId::Float64);
        s = &as_float;
    }
    PyObject* negated =
        scalar_apply(s, ScalarOp::Mul, std::int64_t{-1}, TypeId::Int64);
    if (!negated) return nullptr;
    PyObject* out = scalar_op(negated, k, ScalarOp::Add);
    Py_DECREF(negated);
    return out;
}

Series add_or_concat(const Series& a, const Series& b) {
    if (is_text(a.type()) && is_text(b.type())) return a.str_cat(b);
    return dataframe::add(a, b);
}

template <class Fn>
PyObject* binary_op(PyObject* self, PyObject* other, Fn fn) {
    Held held_a(self);
    Series* a = held_a.get();
    Held held_b(other);
    Series* b = held_b.get();
    if (!a || !b) return nullptr;
    dataframe::AlignedSeries aligned;
    if (!align_operands(a, b, aligned)) return nullptr;
    return make_arith_series(
        named_like(kernel(*a, [&] { return fn(*a, *b); }), *a, *b), a->type(),
        b->type());
}

}  // namespace

#define DFTRACER_UTILS_SERIES_BINARY(name, fn)                 \
    PyObject* Series_##name(PyObject* self, PyObject* other) { \
        return binary_op(self, other, fn);                     \
    }
DFTRACER_UTILS_SERIES_BINARY(add, add_or_concat)
DFTRACER_UTILS_SERIES_BINARY(sub, dataframe::sub)
DFTRACER_UTILS_SERIES_BINARY(mul, dataframe::mul)
DFTRACER_UTILS_SERIES_BINARY(div, dataframe::div)
#undef DFTRACER_UTILS_SERIES_BINARY

// floordiv / mod / pow: `other` is a Series, or a number with the optional
// `reverse` flag (`number <op> self`).
enum class ExtraOp { FloorDiv, Mod, Pow };

namespace {

bool is_integral_or_bool(TypeId t) {
    return t == TypeId::Bool || is_unsigned_int(t) || is_signed_int(t);
}

// True when a signed integer column holds a negative value: one pass for its
// minimum, no mask column.
bool has_negative(const Series& s) {
    if (!is_signed_int(s.type())) return false;
    const dstd::Result<dataframe::Scalar> least = s.min();
    return least && least->data.kind == DFTU_SCALAR_TAG_I64 &&
           least->data.value.i < 0;
}

bool is_negative_int(PyObject* o) {
    int overflow = 0;
    const long long v = PyLong_AsLongLongAndOverflow(o, &overflow);
    return overflow < 0 || (overflow == 0 && v < 0);
}

PyObject* negative_power_error() {
    PyErr_SetString(core::g_dft_value_error,
                    "Integers to negative integer powers are not allowed.");
    return nullptr;
}

}  // namespace

static PyObject* extra_apply(PyObject* self, PyObject* other, ExtraOp op,
                             bool reverse) {
    Held held_a(self);
    Series* a = held_a.get();
    if (!a) return nullptr;
    Held held_b(other, Held::Optional);
    if (Series* b = held_b.get()) {
        dataframe::AlignedSeries aligned;
        if (!align_operands(a, b, aligned)) return nullptr;
        // numpy's Uint64 with a signed column is Float64, which takes any
        // exponent.
        const bool float_result =
            (a->type() == TypeId::Uint64 && is_signed_int(b->type())) ||
            (b->type() == TypeId::Uint64 && is_signed_int(a->type()));
        if (op == ExtraOp::Pow && is_integral_or_bool(a->type()) &&
            is_integral_or_bool(b->type()) && !float_result && has_negative(*b))
            return negative_power_error();
        Series out = kernel(*a, [&] {
            return op == ExtraOp::FloorDiv ? dataframe::floordiv_or_zero(*a, *b)
                   : op == ExtraOp::Mod    ? dataframe::mod_or_zero(*a, *b)
                                           : dataframe::pow(*a, *b);
        });
        return make_arith_series(named_like(std::move(out), *a, *b), a->type(),
                                 b->type());
    }
    const bool rev = reverse;
    // An integer base with an int exponent: numpy refuses a negative one,
    // after the int passed the column's range.
    const bool int_pow = op == ExtraOp::Pow && is_integral_or_bool(a->type()) &&
                         PyLong_Check(other);
    return with_number(other, a->type(), [&](auto v, TypeId out_type) {
        if (int_pow && (rev ? has_negative(*a) : is_negative_int(other)))
            return negative_power_error();
        Series out = kernel(*a, [&] {
            return op == ExtraOp::FloorDiv
                       ? dataframe::floordiv_or_zero_scalar(*a, v, rev)
                   : op == ExtraOp::Mod
                       ? dataframe::mod_or_zero_scalar(*a, v, rev)
                       : dataframe::pow_scalar(*a, v, rev);
        });
        return make_arith_series(named_like(std::move(out), *a), a->type(),
                                 out_type);
    });
}

namespace {
PyObject* as_number(PyObject* o);
}  // namespace

// The named methods take what the operators take: a numpy scalar of any
// width, read as a Python number.
static PyObject* extra_op(PyObject* self, PyObject* args, ExtraOp op) {
    PyObject* other = nullptr;
    int reverse = 0;
    if (!PyArg_ParseTuple(args, "O|p", &other, &reverse)) return nullptr;
    if (as_native_or_null<Series>(other))
        return extra_apply(self, other, op, reverse != 0);
    PyObject* number = as_number(other);
    if (!number) {
        if (PyErr_Occurred()) return nullptr;
        return extra_apply(self, other, op, reverse != 0);
    }
    PyObject* base = self;
    Py_INCREF(base);
    if (PyBool_Check(number)) {
        // A Bool column with a bool computes in Int8, as the operators do.
        Held held(self);
        Series* s = held.get();
        if (s && s->type() == TypeId::Bool) {
            Py_DECREF(base);
            base = make_series(named_like(
                kernel(*s, [&] { return s->cast(TypeId::Int8); }), *s));
        }
        PyObject* bit = base ? PyLong_FromLong(number == Py_True) : nullptr;
        Py_DECREF(number);
        number = bit;
    }
    PyObject* out =
        number ? extra_apply(base, number, op, reverse != 0) : nullptr;
    Py_XDECREF(number);
    Py_XDECREF(base);
    return out;
}

DFTRACER_UTILS_PY_OP_METHOD(Series_add_scalar, scalar_op, ScalarOp::Add)
DFTRACER_UTILS_PY_OP_METHOD(Series_sub_scalar, scalar_op, ScalarOp::Sub)
DFTRACER_UTILS_PY_OP_METHOD(Series_mul_scalar, scalar_op, ScalarOp::Mul)
DFTRACER_UTILS_PY_OP_METHOD(Series_div_scalar, scalar_op, ScalarOp::Div)
DFTRACER_UTILS_PY_OP_METHOD(Series_floordiv, extra_op, ExtraOp::FloorDiv)
DFTRACER_UTILS_PY_OP_METHOD(Series_mod, extra_op, ExtraOp::Mod)
DFTRACER_UTILS_PY_OP_METHOD(Series_pow, extra_op, ExtraOp::Pow)

PyObject* Series_cast(PyObject* self, PyObject* target) {
    Held held_a(self);
    Series* a = held_a.get();
    if (!a) return nullptr;
    long tid = PyLong_AsLong(target);
    if (tid == -1 && PyErr_Occurred()) return nullptr;
    const TypeId to = static_cast<TypeId>(tid);
    Series out =
        named_like(kernel(*a, [&] { return dataframe::cast(*a, to); }), *a);
    if (!out.valid()) {
        // The engine refused the pair: say which, not "null column".
        PyErr_Format(PyExc_TypeError, "astype: cannot cast %s to %s",
                     dataframe::type_name(a->type()), dataframe::type_name(to));
        return nullptr;
    }
    return make_series(std::move(out));
}

PyObject* Series_prim(PyObject* self, PyObject* code) {
    return with_held(self, [&](Series& a) -> PyObject* {
        long op = PyLong_AsLong(code);
        if (op == -1 && PyErr_Occurred()) return nullptr;
        return make_series(
            named_like(kernel(a,
                              [&] {
                                  return dataframe::prim(
                                      a, static_cast<dataframe::Prim>(op));
                              }),
                       a));
    });
}

namespace {

// Compare column `a` with scalar `s` made from `value`. The engine meets a
// number in a float column's own type, as numpy meets a Python number. A numpy
// float64 is a strong scalar, so a number column widens to Float64 first.
Series compare_scalar(Series* a, dftu_cmp_op op, PyObject* value,
                      const dftu_scalar& s) {
    const TypeId t = a->type();
    const bool strong = PyFloat_Check(value) && !PyFloat_CheckExact(value) &&
                        (t == TypeId::Float16 || t == TypeId::Float32 ||
                         is_signed_int(t) || is_unsigned_int(t));
    return kernel(*a, [&] {
        if (!strong) return Series{dftu_series_compare(a->handle(), op, s)};
        const Series wide = a->cast(TypeId::Float64);
        if (!wide.valid()) return Series{};
        return Series{dftu_series_compare(wide.handle(), op, s)};
    });
}

}  // namespace

// Compare a column against a scalar (op is a DFTU_CMP_* code) -> Bool
// column.
PyObject* Series_compare(PyObject* self, PyObject* args) {
    Held held_a(self);
    Series* a = held_a.get();
    if (!a) return nullptr;
    int op = 0;
    PyObject* value = nullptr;
    if (!PyArg_ParseTuple(args, "iO", &op, &value)) return nullptr;
    dftu_scalar s{};
    if (!py_to_scalar(value, &s)) return nullptr;
    return make_series(named_like(
        compare_scalar(a, static_cast<dftu_cmp_op>(op), value, s), *a));
}

// Boolean AND/OR of two Bool columns (op is a DFTU_LOGICAL_* code).
PyObject* Series_logical(PyObject* self, PyObject* args) {
    Held held_a(self);
    Series* a = held_a.get();
    if (!a) return nullptr;
    int op = 0;
    PyObject* other = nullptr;
    if (!PyArg_ParseTuple(args, "iO", &op, &other)) return nullptr;
    Held held_b(other);
    Series* b = held_b.get();
    if (!b) return nullptr;
    dataframe::AlignedSeries aligned;
    if (!align_operands(a, b, aligned)) return nullptr;
    return make_series(
        named_like(kernel(*a,
                          [&] {
                              return Series{dftu_series_logical(
                                  a->handle(), b->handle(),
                                  static_cast<dftu_logical_op>(op))};
                          }),
                   *a, *b));
}

namespace {

// The numbers a Series operator takes as the other operand: an int or a float,
// not a bool.
bool is_number(PyObject* o) {
    return (PyLong_Check(o) || PyFloat_Check(o)) && !PyBool_Check(o);
}

bool is_numpy_bool(PyObject* o) {
    const char* name = Py_TYPE(o)->tp_name;
    return std::strcmp(name, "numpy.bool") == 0 ||
           std::strcmp(name, "numpy.bool_") == 0;
}

// `o` as a Python bool, int or float (a new reference): itself, a numpy bool
// as a bool, or the value of a numbers.Integral or numbers.Real such as a
// numpy scalar, as the DataFrame takes one. Null with no error set when `o`
// is none of these.
PyObject* as_number(PyObject* o) {
    if (is_number(o)) {
        Py_INCREF(o);
        return o;
    }
    if (PyBool_Check(o) || is_numpy_bool(o)) {
        PyObject* b = PyObject_IsTrue(o) ? Py_True : Py_False;
        Py_INCREF(b);
        return b;
    }
    if (PyUnicode_Check(o) || PyBytes_Check(o) || o == Py_None) return nullptr;
    PyObject* numbers = PyImport_ImportModule("numbers");
    if (!numbers) return nullptr;
    PyObject* out = nullptr;
    for (const char* name : {"Integral", "Real"}) {
        PyObject* abc = PyObject_GetAttrString(numbers, name);
        const int is = abc ? PyObject_IsInstance(o, abc) : -1;
        Py_XDECREF(abc);
        if (is < 0) break;
        if (is == 1) {
            out = name[0] == 'I' ? PyNumber_Index(o) : PyNumber_Float(o);
            break;
        }
    }
    Py_DECREF(numbers);
    return out;
}

enum class Bin { Add, Sub, Mul, TrueDiv, FloorDiv, Mod, Pow };

bool is_integral(TypeId t) {
    switch (t) {
        case TypeId::Bool:
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return true;
        default:
            return false;
    }
}

// An integral column widened to Float64, as true division does first; any
// other column unchanged. Returns a new reference.
PyObject* widened(PyObject* o) {
    Held held(o);
    Series* a = held.get();
    if (!a) return nullptr;
    if (!is_integral(a->type())) {
        Py_INCREF(o);
        return o;
    }
    return make_series(named_like(
        kernel(*a, [&] { return dataframe::cast(*a, TypeId::Float64); }), *a));
}

// An Int64 or Int32 column that meets a Float64 operand: the engine converts
// it block by block in the output, so no widened copy is made first.
bool converts_in_engine(PyObject* o) {
    const Series* a = as_native_or_null<Series>(o);
    return a && (a->type() == TypeId::Int64 || a->type() == TypeId::Int32);
}

PyObject* true_divide(PyObject* self, PyObject* other) {
    if (Series* b = as_native_or_null<Series>(other)) {
        // numpy divides two integer columns in Float64; any float side sets
        // the type, which the kernel works out.
        Held held(self);
        Series* a = held.get();
        if (!a) return nullptr;
        if (!is_integral(a->type()) || !is_integral(b->type()))
            return Series_div(self, other);
        PyObject* me = widened(self);
        PyObject* you = me ? widened(other) : nullptr;
        PyObject* out = you ? Series_div(me, you) : nullptr;
        Py_XDECREF(me);
        Py_XDECREF(you);
        return out;
    }
    if (!is_number(other)) Py_RETURN_NOTIMPLEMENTED;
    PyObject* me = nullptr;
    if (converts_in_engine(self)) {
        Py_INCREF(self);
        me = self;
    } else {
        me = widened(self);
    }
    if (!me) return nullptr;
    PyObject* divisor = PyFloat_Check(other)
                            ? (Py_INCREF(other), other)
                            : PyFloat_FromDouble(PyLong_AsDouble(other));
    PyObject* out = divisor ? scalar_op(me, divisor, ScalarOp::Div) : nullptr;
    Py_DECREF(me);
    Py_XDECREF(divisor);
    return out;
}

PyObject* scalar_binary(PyObject* self, PyObject* other, Bin op,
                        bool reflected);

PyObject* bool_subtract_error() {
    PyErr_SetString(PyExc_TypeError,
                    "numpy boolean subtract, the `-` operator, is not "
                    "supported, use the bitwise_xor, the `^` operator, or the "
                    "logical_xor function instead.");
    return nullptr;
}

bool both_bool(PyObject* a, PyObject* b) {
    Series* x = as_native_or_null<Series>(a);
    Series* y = as_native_or_null<Series>(b);
    return x && y && x->type() == TypeId::Bool && y->type() == TypeId::Bool;
}

// A bool scalar counts as the int 0 or 1, except on a Bool column, where numpy
// keeps Bool for + and * (an or and an and), refuses -, and gives Int8 for
// // % and **.
PyObject* bool_scalar_binary(PyObject* self, bool k, Bin op, bool reflected) {
    PyObject* number = PyLong_FromLong(k ? 1 : 0);
    if (!number) return nullptr;
    Held held(self);
    Series* s = held.get();
    PyObject* out = nullptr;
    if (!s) {
        out = nullptr;
    } else if (s->type() != TypeId::Bool || op == Bin::TrueDiv) {
        out = scalar_binary(self, number, op, reflected);
    } else if (op == Bin::Sub) {
        bool_subtract_error();
    } else {
        const TypeId as =
            op == Bin::Add || op == Bin::Mul ? TypeId::Int64 : TypeId::Int8;
        PyObject* wide = make_series(
            named_like(kernel(*s, [&] { return s->cast(as); }), *s));
        PyObject* r =
            wide ? scalar_binary(wide, number, op, reflected) : nullptr;
        Py_XDECREF(wide);
        if (r && as == TypeId::Int64) {
            Held held_r(r);
            Series* rs = held_r.get();
            PyObject* b =
                rs ? make_series(named_like(
                         kernel(*rs, [&] { return rs->cast(TypeId::Bool); }),
                         *rs))
                   : nullptr;
            Py_DECREF(r);
            r = b;
        }
        out = r;
    }
    Py_DECREF(number);
    return out;
}

PyObject* binary(PyObject* left, PyObject* right, Bin op) {
    const bool reflected = !as_native_or_null<Series>(left);
    PyObject* self = reflected ? right : left;
    PyObject* other = reflected ? left : right;
    if (!as_native_or_null<Series>(self)) Py_RETURN_NOTIMPLEMENTED;
    if (as_native_or_null<Series>(other)) {
        switch (op) {
            case Bin::Add:
                return Series_add(self, other);
            case Bin::Sub:
                if (both_bool(self, other)) return bool_subtract_error();
                return Series_sub(self, other);
            case Bin::Mul:
                return Series_mul(self, other);
            case Bin::TrueDiv:
                return true_divide(self, other);
            case Bin::FloorDiv:
                return extra_apply(self, other, ExtraOp::FloorDiv, false);
            case Bin::Mod:
                return extra_apply(self, other, ExtraOp::Mod, false);
            case Bin::Pow:
                return extra_apply(self, other, ExtraOp::Pow, false);
        }
    }
    if (op == Bin::Add && PyUnicode_Check(other)) {
        Held held(self);
        Series* s = held.get();
        if (s && is_text(s->type()))
            return text_add_str(self, other, reflected);
        if (!s) return nullptr;
    }
    PyObject* number = as_number(other);
    if (!number) {
        if (PyErr_Occurred()) return nullptr;
        Py_RETURN_NOTIMPLEMENTED;
    }
    if (PyBool_Check(number)) {
        PyObject* out =
            bool_scalar_binary(self, number == Py_True, op, reflected);
        Py_DECREF(number);
        return out;
    }
    PyObject* out = scalar_binary(self, number, op, reflected);
    Py_DECREF(number);
    return out;
}

PyObject* scalar_binary(PyObject* self, PyObject* other, Bin op,
                        bool reflected) {
    switch (op) {
        case Bin::Add:
            return scalar_op(self, other, ScalarOp::Add);
        case Bin::Mul:
            return scalar_op(self, other, ScalarOp::Mul);
        case Bin::Sub: {
            if (!reflected) return scalar_op(self, other, ScalarOp::Sub);
            return reflected_sub(self, other);
        }
        case Bin::TrueDiv:
            if (reflected) Py_RETURN_NOTIMPLEMENTED;
            return true_divide(self, other);
        case Bin::FloorDiv:
            return extra_apply(self, other, ExtraOp::FloorDiv, reflected);
        case Bin::Mod:
            return extra_apply(self, other, ExtraOp::Mod, reflected);
        case Bin::Pow:
            return extra_apply(self, other, ExtraOp::Pow, reflected);
    }
    Py_RETURN_NOTIMPLEMENTED;
}

}  // namespace

DFTRACER_UTILS_PY_OP_METHOD(Series_nb_add, binary, Bin::Add)
DFTRACER_UTILS_PY_OP_METHOD(Series_nb_sub, binary, Bin::Sub)
DFTRACER_UTILS_PY_OP_METHOD(Series_nb_mul, binary, Bin::Mul)
DFTRACER_UTILS_PY_OP_METHOD(Series_nb_true_divide, binary, Bin::TrueDiv)
DFTRACER_UTILS_PY_OP_METHOD(Series_nb_floor_divide, binary, Bin::FloorDiv)
DFTRACER_UTILS_PY_OP_METHOD(Series_nb_remainder, binary, Bin::Mod)
PyObject* Series_nb_power(PyObject* a, PyObject* b, PyObject* modulus) {
    if (modulus != Py_None) Py_RETURN_NOTIMPLEMENTED;
    return binary(a, b, Bin::Pow);
}

// `self <op> other` as a Bool mask: against a Series row by row, against a
// number or a string with the scalar kernel.
PyObject* Series_richcompare(PyObject* self, PyObject* other, int op) {
    dftu_cmp_op code = DFTU_CMP_EQ;
    switch (op) {
        case Py_LT:
            code = DFTU_CMP_LT;
            break;
        case Py_LE:
            code = DFTU_CMP_LE;
            break;
        case Py_EQ:
            code = DFTU_CMP_EQ;
            break;
        case Py_NE:
            code = DFTU_CMP_NE;
            break;
        case Py_GT:
            code = DFTU_CMP_GT;
            break;
        case Py_GE:
            code = DFTU_CMP_GE;
            break;
        default:
            Py_RETURN_NOTIMPLEMENTED;
    }
    Held held_a(self);
    Series* a = held_a.get();
    if (!a) return nullptr;
    Held held_b(other, Held::Optional);
    if (Series* b = held_b.get()) {
        const bool labelled = a->has_index() || b->has_index();
        if (labelled && !dataframe::same_labels(*a, *b)) {
            PyErr_SetString(core::g_dft_value_error,
                            "Can only compare identically-labeled Series "
                            "objects");
            return nullptr;
        }
        Series out = kernel(*a, [&] {
            return Series{
                dftu_series_compare_series(a->handle(), b->handle(), code)};
        });
        if (!out.valid()) {
            PyErr_SetString(PyExc_RuntimeError,
                            "op 'dftu.series.compare_series' failed");
            return nullptr;
        }
        if (a->has_index()) out.handle()->labels = a->handle()->labels;
        return make_series(std::move(out));
    }
    if (other == Py_None) {
        // As pandas: no value equals None, so == is all False and != all True.
        if (op != Py_EQ && op != Py_NE) Py_RETURN_NOTIMPLEMENTED;
        Series out = kernel(*a, [&] {
            Series nulls{dftu_series_null_mask(a->handle())};
            Series valid{dftu_series_logical_not(nulls.handle())};
            return Series{dftu_series_logical(
                nulls.handle(), valid.handle(),
                op == Py_EQ ? DFTU_LOGICAL_AND : DFTU_LOGICAL_OR)};
        });
        return make_series(named_like(std::move(out), *a));
    }
    dftu_scalar s{};
    if (!py_to_scalar(other, &s)) {
        // Not a number, a string or a bool: let the other operand answer.
        if (!PyErr_ExceptionMatches(PyExc_TypeError)) return nullptr;
        PyErr_Clear();
        Py_RETURN_NOTIMPLEMENTED;
    }
    return make_series(named_like(compare_scalar(a, code, other, s), *a));
}

}  // namespace dftracer::utils::python::frame::series_detail
