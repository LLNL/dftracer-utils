// SPDX-License-Identifier: MIT
// A native LazyFrame exposed to Python: a deferred query over an in-memory
// dataframe::DataFrame. Builder methods record ops and return a new LazyFrame;
// nothing runs until collect(), which materializes a native DataFrame. A
// filter/with_column expr's col(i) refers to the i-th column of the frame at
// that point, so the Python wrapper resolves names to indices against schema().

#include <dftracer/utils/arrow/stream.h>
#include <dftracer/utils/common/config.h>
#include <dftracer/utils/common/memory_budget.h>
#include <dftracer/utils/coro/executor.h>
#include <dftracer/utils/dataframe/dataframe.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/internal/lazy_plan.h>
#include <dftracer/utils/dataframe/lazyframe.h>
#include <dftracer/utils/dstd/memory.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <dftracer/utils/memory/budget.h>  // NO_SPILL_BUDGET
#include <dftracer/utils/python/core/arrow_helpers.h>
#include <dftracer/utils/python/core/call.h>
#include <dftracer/utils/python/core/errors.h>
#include <dftracer/utils/python/core/gil.h>
#include <dftracer/utils/python/core/list_helpers.h>
#include <dftracer/utils/python/core/method.h>
#include <dftracer/utils/python/core/runtime_mixin.h>  // run_blocking
#include <dftracer/utils/python/core/scalar_helpers.h>
#include <dftracer/utils/python/core/seq_helpers.h>
#include <dftracer/utils/python/core/type_helpers.h>
#include <dftracer/utils/python/frame/agg_helpers.h>
#include <dftracer/utils/python/frame/columnar_eval.h>
#include <dftracer/utils/python/frame/dataframe.h>
#include <dftracer/utils/python/frame/frame_args.h>
#include <dftracer/utils/python/frame/frame_op_helpers.h>
#include <dftracer/utils/python/frame/join_helpers.h>
#include <dftracer/utils/python/frame/lazyframe.h>
#include <dftracer/utils/python/frame/series.h>
#include <dftracer/utils/python/runtime/task_handle.h>
#include <dftracer/utils/python/trace/streaming_iterator.h>
#include <dftracer/utils/runtime/runtime.h>

#include <cstdint>
#include <cstring>
#include <new>
#include <stdexcept>
#include <utility>

using dftracer::utils::python::core::as_native;
using dftracer::utils::python::core::guard;
using dftracer::utils::python::core::parse_kw;

using namespace dftracer::utils;

namespace {

using dataframe::GroupAgg;
using dataframe::LazyFrame;
using dftracer::utils::python::core::parse_string_seq;
using dftracer::utils::python::frame::aggs_from_seq;
using dftracer::utils::python::frame::descending_from_obj;
using dftracer::utils::python::frame::group_agg_from_spec;
using dftracer::utils::python::frame::strings_from_str_or_seq;

struct LazyFrameObject {
    PyObject_HEAD PyObject* weaklist;
    LazyFrame lf;
};

PyTypeObject LazyFrameType;
// The type the factories allocate: LazyFrameType until _bind_types gives the
// Python subclass.
PyTypeObject* g_lazyframe_type = &LazyFrameType;

}  // namespace

template <>
struct dftracer::utils::python::core::NativeTraits<LazyFrameObject> {
    static PyTypeObject* type() { return &LazyFrameType; }
    static constexpr const char* EXPECTED = "expected a LazyFrame";
    static LazyFrameObject* get(PyObject* o) {
        return reinterpret_cast<LazyFrameObject*>(o);
    }
};

namespace {

PyObject* make_lazyframe(LazyFrame&& lf) {
    auto* self = reinterpret_cast<LazyFrameObject*>(
        g_lazyframe_type->tp_alloc(g_lazyframe_type, 0));
    if (!self) return nullptr;
    new (&self->lf) LazyFrame(std::move(lf));
    return reinterpret_cast<PyObject*>(self);
}

bool is_lazyframe(PyObject* o) {
    return as_native<LazyFrameObject>(o) != nullptr;
}

void LazyFrame_dealloc(LazyFrameObject* self) {
    if (self->weaklist)
        PyObject_ClearWeakRefs(reinterpret_cast<PyObject*>(self));
    self->lf.~LazyFrame();
    Py_TYPE(self)->tp_free(reinterpret_cast<PyObject*>(self));
}

// Wrap a builder call that returns a LazyFrame or a LazyFrame result, turning
// its error and any C++ exception into a typed Python error.
template <class Fn>
PyObject* run_lazy_op(Fn&& fn) {
    return guard([&]() -> PyObject* {
        auto out = fn();
        if constexpr (std::is_same_v<decltype(out), LazyFrame>) {
            const auto built = out.status();
            if (!built) {
                dftracer::utils::python::core::set_py_error(built.error());
                return nullptr;
            }
            return make_lazyframe(std::move(out));
        } else {
            if (!out) {
                dftracer::utils::python::core::set_py_error(out.error());
                return nullptr;
            }
            const auto built = out->status();
            if (!built) {
                dftracer::utils::python::core::set_py_error(built.error());
                return nullptr;
            }
            return make_lazyframe(std::move(*out));
        }
    });
}

// A method over `Args`, which `a.parse(args, kwds, parse...)` reads;
// `build(lf, a)` makes the plan step.
template <class Args, class Build, class... Parse>
PyObject* lazy_args(PyObject* self, PyObject* args, PyObject* kwds, Build build,
                    Parse... parse) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    Args a;
    if (!a.parse(args, kwds, parse...)) return nullptr;
    return run_lazy_op([&] { return build(b->lf, a); });
}

// A method that takes nothing and builds the plan with `Op`.
template <auto Op>
PyObject* lazy_noarg(PyObject* self, PyObject*) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    return run_lazy_op([&] { return (b->lf.*Op)(); });
}

// A method that takes a row count.
template <auto Op>
PyObject* lazy_count(PyObject* self, PyObject* n) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    long long v = PyLong_AsLongLong(n);
    if (v == -1 && PyErr_Occurred()) return nullptr;
    return run_lazy_op([&] { return (b->lf.*Op)(v); });
}

// A method that takes a list of column names.
template <auto Op>
PyObject* lazy_names(PyObject* self, PyObject* names) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> ns;
    if (!parse_str_list(names, "names", ns)) return nullptr;
    return run_lazy_op([&] { return (b->lf.*Op)(std::move(ns)); });
}

// A method that takes one column name.
template <auto Op>
PyObject* lazy_str(PyObject* self, PyObject* arg) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    const char* s = as_utf8(arg);
    if (!s) return nullptr;
    return run_lazy_op([&] { return (b->lf.*Op)(s); });
}

// A method that takes a subset of the column names, or None for no subset.
template <auto Op>
PyObject* lazy_subset(PyObject* self, PyObject* args, PyObject* kwds) {
    using Subset = dftracer::utils::python::frame::SubsetArgs;
    return lazy_args<Subset>(
        self, args, kwds,
        [](LazyFrame& lf, Subset& a) { return (lf.*Op)(std::move(a.subset)); },
        strings_from_str_or_seq);
}

// A method that takes nothing and answers a question about the plan.
template <auto Is>
PyObject* lazy_flag(PyObject* self, PyObject*) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    return guard([&] { return PyBool_FromLong((b->lf.*Is)()); });
}

// The table row of a method that takes keyword arguments.
PyMethodDef kw_method(const char* name, PyCFunctionWithKeywords fn,
                      const char* doc) {
    return {name, DFTRACER_UTILS_PYCFUNCTION(fn), METH_VARARGS | METH_KEYWORDS,
            doc};
}

// filter(ast) -> LazyFrame. `ast` is the expr.py post-order Expr AST; the
// engine rebuilds a dataframe::Expr referencing columns by position.
PyObject* LazyFrame_filter(PyObject* self, PyObject* ast) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    dataframe::Expr pred;
    if (!dftracer::utils::python::frame::build_expr_from_ast(ast, &pred))
        return nullptr;
    return run_lazy_op([&] { return b->lf.filter(pred); });
}

PyObject* LazyFrame_with_column(PyObject* self, PyObject* args) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    const char* name = nullptr;
    PyObject* ast = nullptr;
    if (!PyArg_ParseTuple(args, "sO", &name, &ast)) return nullptr;
    dataframe::Expr e;
    if (!dftracer::utils::python::frame::build_expr_from_ast(ast, &e))
        return nullptr;
    return run_lazy_op([&] { return b->lf.with_column(name, e); });
}

PyObject* LazyFrame_rename_columns(PyObject* self, PyObject* args) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    PyObject* from = nullptr;
    PyObject* to = nullptr;
    if (!PyArg_ParseTuple(args, "OO", &from, &to)) return nullptr;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> f, t;
    if (!parse_str_list(from, "from", f) || !parse_str_list(to, "to", t))
        return nullptr;
    return run_lazy_op(
        [&] { return b->lf.rename_columns(std::move(f), std::move(t)); });
}

PyObject* LazyFrame_slice(PyObject* self, PyObject* args) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    long long offset = 0, len = 0;
    if (!PyArg_ParseTuple(args, "LL", &offset, &len)) return nullptr;
    return run_lazy_op([&] { return b->lf.slice(offset, len); });
}

PyObject* LazyFrame_take(PyObject* self, PyObject* seq) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    dftracer::utils::dstd::Vector<std::int64_t> idx;
    if (!dftracer::utils::python::core::parse_int_seq(
            seq, "take() expects a sequence of ints", idx))
        return nullptr;
    return run_lazy_op([&] { return b->lf.take(std::move(idx)); });
}

PyObject* LazyFrame_filter_mask(PyObject* self, PyObject* mask) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    const dataframe::Series* m =
        dftracer::utils::python::frame::unwrap_vec_column(mask);
    if (!m || (m->length() != 0 && m->type() != dataframe::TypeId::Bool)) {
        PyErr_SetString(PyExc_TypeError,
                        "filter_mask() expects a Series boolean mask");
        return nullptr;
    }
    return run_lazy_op([&] { return b->lf.filter_mask(m->share()); });
}

// _replace(other): this plan becomes `other`'s, in place. The Python state of
// the object (index names, runtime) is left alone. A collect or sink that runs
// on another thread works on a copy of the plan taken under the GIL.
PyObject* LazyFrame_replace(PyObject* self, PyObject* other) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    LazyFrameObject* o = as_native<LazyFrameObject>(other);
    if (!b || !o) return nullptr;
    if (b != o) b->lf = o->lf;
    Py_RETURN_NONE;
}

// share() -> LazyFrame: a new object over the same plan, with no state of its
// own.
PyObject* LazyFrame_share(PyObject* self, PyObject*) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    return run_lazy_op([&] { return b->lf; });
}

// index_names() -> list[str]: the row index columns of the plan's result.
PyObject* LazyFrame_index_names(PyObject* self, PyObject*) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    return guard(
        [&]() -> PyObject* { return str_list_from(b->lf.index_names()); });
}

// _index_unless_waiting() -> Sequence[str] | None: index_names() (the empty
// tuple, which allocates nothing, for no index), or None when the plan holds
// columns that its data names (its index is not known yet).
PyObject* LazyFrame_index_unless_waiting(PyObject* self, PyObject*) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    return guard([&]() -> PyObject* {
        if (b->lf.holds_packed_columns()) Py_RETURN_NONE;
        const auto names = b->lf.index_names();
        if (names.empty()) return PyTuple_New(0);
        return str_list_from(names);
    });
}

PyObject* LazyFrame_sort_by_multi(PyObject* self, PyObject* args,
                                  PyObject* kwds) {
    return lazy_args<dftracer::utils::python::frame::SortByMultiArgs>(
        self, args, kwds,
        [](LazyFrame& lf, dftracer::utils::python::frame::SortByMultiArgs& a) {
            return lf.sort_by_multi(std::move(a.names), std::move(a.descending),
                                    std::move(a.nulls_last));
        },
        strings_from_str_or_seq);
}

PyObject* LazyFrame_fill_null(PyObject* self, PyObject* value) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    dftu_scalar s{};
    if (!py_to_scalar(value, &s)) return nullptr;
    return run_lazy_op([&] { return b->lf.fill_null(s); });
}

PyObject* LazyFrame_fill_nan(PyObject* self, PyObject* args, PyObject* kwds) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    dftu_scalar s{};
    if (!dftracer::utils::python::frame::parse_fill_nan(args, kwds, s))
        return nullptr;
    return run_lazy_op([&] { return b->lf.fill_nan(s); });
}

PyObject* LazyFrame_reduce(PyObject* self, PyObject* arg) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    const char* agg = as_utf8(arg);
    if (!agg) return nullptr;
    return run_lazy_op([&]() -> dftracer::utils::dstd::Result<LazyFrame> {
        const auto op = dataframe::agg_from_string(agg);
        if (!op) return op.error();
        return b->lf.reduce(*op);
    });
}

PyObject* LazyFrame_group_transform(PyObject* self, PyObject* args,
                                    PyObject* kwds) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    dftracer::utils::python::frame::GroupwiseArgs a;
    if (!dftracer::utils::python::frame::parse_groupwise_args(
            args, kwds, strings_from_str_or_seq, a))
        return nullptr;
    return run_lazy_op([&] {
        return b->lf.group_by(a.keys).transform(
            static_cast<dataframe::GroupwiseOp>(a.kind), a.n,
            static_cast<dataframe::RankMethod>(a.method), a.ascending != 0);
    });
}

// reduce_specs(agg, keys) -> list[str]: the "op:column:out" specs that
// broadcast `agg` over every eligible non-key column of the plan's schema.
PyObject* LazyFrame_reduce_specs(PyObject* self, PyObject* args) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    dftracer::utils::python::frame::ReduceSpecsArgs a;
    if (!a.parse(args, strings_from_str_or_seq)) return nullptr;
    const auto op = dataframe::agg_from_string(a.agg);
    if (!op) {
        PyErr_SetString(PyExc_KeyError, op.error().c_str());
        return nullptr;
    }
    const auto reduced = b->lf.reduce_specs(*op, a.keys);
    if (!reduced) {
        dftracer::utils::python::core::set_py_error(reduced.error());
        return nullptr;
    }
    return dftracer::utils::python::frame::reduce_spec_tuples(*reduced);
}

PyObject* LazyFrame_unnest(PyObject* self, PyObject* args, PyObject* kwds) {
    return lazy_args<dftracer::utils::python::frame::UnnestArgs>(
        self, args, kwds,
        [](LazyFrame& lf, dftracer::utils::python::frame::UnnestArgs& a) {
            return lf.unnest(a.column, a.keep_empty != 0);
        });
}

PyObject* LazyFrame_compare_agg(PyObject* self, PyObject* args) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    PyObject* other = nullptr;
    Py_ssize_t n_key = 1;
    if (!PyArg_ParseTuple(args, "On", &other, &n_key)) return nullptr;
    LazyFrameObject* o = as_native<LazyFrameObject>(other);
    if (!o) return nullptr;
    return run_lazy_op([&] {
        return b->lf.compare_agg(o->lf, static_cast<std::int64_t>(n_key));
    });
}

// The Arrow-layer relational kernels as plan steps: window and gap_fill build
// the C operand bag their dftu.frame.* row takes and append it through
// frame_op, which copies every operand into the plan; asof and interval are
// LazyFrame methods.
PyObject* LazyFrame_window(PyObject* self, PyObject* args, PyObject* kwds) {
    return lazy_args<dftracer::utils::python::frame::WindowArgs>(
        self, args, kwds,
        [](LazyFrame& lf, dftracer::utils::python::frame::WindowArgs& w) {
            const auto pc =
                dftracer::utils::python::frame::c_strings(w.partition);
            const auto oc = dftracer::utils::python::frame::c_strings(w.order);
            dataframe::OpArgs a;
            a.strlist(1, pc).strlist(2, oc).winlist(3, w.specs.specs);

            // A window keeps every input column and appends one per spec.
            dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> names =
                lf.schema();
            if (!names.empty())
                for (const dftu_window_spec& s : w.specs.specs)
                    names.emplace_back(s.out);
            return lf.frame_op("dftu.frame.window", a, {}, std::move(names));
        });
}

// column_op(column, op, column2=None, a=0, b=0, text=None): the registered
// column op `op` over `column` as a plan step (dftu.frame.column_op, a
// breaker), the column replaced in place.
PyObject* LazyFrame_column_op(PyObject* self, PyObject* args, PyObject* kwds) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    const char* column = nullptr;
    const char* op = nullptr;
    const char* column2 = nullptr;
    PyObject* a_obj = nullptr;
    PyObject* b_obj = nullptr;
    const char* text = nullptr;
    if (!parse_kw<"ss|zOOz">(args, kwds,
                             {"column", "op", "column2", "a", "b", "text"},
                             &column, &op, &column2, &a_obj, &b_obj, &text))
        return nullptr;
    dftu_scalar sa{};
    dftu_scalar sb{};
    sa.kind = DFTU_SCALAR_TAG_I64;
    sb.kind = DFTU_SCALAR_TAG_I64;
    if (a_obj && a_obj != Py_None && !py_to_scalar(a_obj, &sa)) return nullptr;
    if (b_obj && b_obj != Py_None && !py_to_scalar(b_obj, &sb)) return nullptr;
    if (a_obj == Py_None && std::strcmp(op, "dftu.series.fill_nan") == 0)
        sa.kind = DFTU_SCALAR_TAG_NULL;
    const dftracer::utils::dstd::String c2 = column2 ? column2 : "";
    const dftracer::utils::dstd::String tx = text ? text : "";
    dataframe::OpArgs a;
    a.str(1, column).str(2, op).str(3, c2).scalar(4, sa).scalar(5, sb).str(6,
                                                                           tx);
    return run_lazy_op([&] {
        return b->lf.frame_op("dftu.frame.column_op", a, {}, b->lf.schema());
    });
}

PyObject* LazyFrame_gap_fill(PyObject* self, PyObject* args, PyObject* kwds) {
    return lazy_args<dftracer::utils::python::frame::GapFillArgs>(
        self, args, kwds,
        [](LazyFrame& lf, dftracer::utils::python::frame::GapFillArgs& g) {
            dftracer::utils::dstd::Vector<std::int64_t> range;
            if (g.has_range) range = {g.start, g.end};
            const auto pc =
                dftracer::utils::python::frame::c_strings(g.partition);
            const auto vc = dftracer::utils::python::frame::c_strings(g.values);
            dataframe::OpArgs a;
            a.strlist(1, pc)
                .str(2, g.time)
                .i64(3, static_cast<std::int64_t>(g.bucket))
                .strlist(4, vc)
                .i32(5, static_cast<std::int32_t>(g.mode))
                .i64list(6, range);

            return lf.frame_op("dftu.frame.gap_fill", a, {}, lf.schema());
        });
}

PyObject* LazyFrame_asof(PyObject* self, PyObject* args, PyObject* kwds) {
    return lazy_args<dftracer::utils::python::frame::AsofArgs>(
        self, args, kwds,
        [](LazyFrame& lf, dftracer::utils::python::frame::AsofArgs& a) {
            LazyFrameObject* o = as_native<LazyFrameObject>(a.other);

            return lf.asof(o->lf, a.on, std::move(a.by),
                           static_cast<dataframe::AsofDirection>(a.direction),
                           a.tolerance);
        },
        is_lazyframe);
}

PyObject* LazyFrame_interval(PyObject* self, PyObject* args, PyObject* kwds) {
    return lazy_args<dftracer::utils::python::frame::IntervalArgs>(
        self, args, kwds,
        [](LazyFrame& lf, dftracer::utils::python::frame::IntervalArgs& a) {
            LazyFrameObject* o = as_native<LazyFrameObject>(a.other);

            return lf.interval(o->lf, a.point, a.lo, a.hi, std::move(a.by),
                               a.outer != 0);
        },
        is_lazyframe);
}

// unpivot(id_vars, value_vars); melt is the same call.
PyObject* LazyFrame_unpivot(PyObject* self, PyObject* args) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    PyObject* id_obj = nullptr;
    PyObject* val_obj = nullptr;
    if (!PyArg_ParseTuple(args, "OO", &id_obj, &val_obj)) return nullptr;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> id_vars,
        value_vars;
    if (!parse_str_list(id_obj, "id_vars", id_vars) ||
        !parse_str_list(val_obj, "value_vars", value_vars))
        return nullptr;
    return run_lazy_op([&] {
        return b->lf.unpivot(std::move(id_vars), std::move(value_vars));
    });
}

PyObject* LazyFrame_topk(PyObject* self, PyObject* args, PyObject* kwds) {
    return lazy_args<dftracer::utils::python::frame::TopkArgs>(
        self, args, kwds,
        [](LazyFrame& lf, dftracer::utils::python::frame::TopkArgs& a) {
            return lf.topk(a.name, a.k, a.largest != 0);
        });
}

// group_by(key, aggs): key is a column name or a sequence of names (composite
// key); aggs is a sequence of "op[:column]" string specs.
PyObject* LazyFrame_group_by(PyObject* self, PyObject* args) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    PyObject* key_obj = nullptr;
    PyObject* aggs_obj = nullptr;
    if (!PyArg_ParseTuple(args, "OO", &key_obj, &aggs_obj)) return nullptr;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> keys;
    if (!strings_from_str_or_seq(key_obj, keys)) return nullptr;
    dftracer::utils::dstd::Vector<GroupAgg> aggs;
    if (!aggs_from_seq(aggs_obj, aggs)) return nullptr;
    return run_lazy_op(
        [&] { return b->lf.group_by(std::move(keys), std::move(aggs)); });
}

PyObject* LazyFrame_sort_by(PyObject* self, PyObject* args, PyObject* kwds) {
    return lazy_args<dftracer::utils::python::frame::SortByArgs>(
        self, args, kwds,
        [](LazyFrame& lf, dftracer::utils::python::frame::SortByArgs& a) {
            return lf.sort_by(a.name, a.descending != 0, a.nulls_last != 0);
        });
}

PyObject* LazyFrame_join(PyObject* self, PyObject* args, PyObject* kwds) {
    return lazy_args<dftracer::utils::python::frame::JoinArgs>(
        self, args, kwds,
        [](LazyFrame& lf, dftracer::utils::python::frame::JoinArgs& a) {
            LazyFrameObject* o = as_native<LazyFrameObject>(a.other);

            return lf.join(o->lf, std::move(a.left), std::move(a.right), a.how,
                           a.suffix, a.nulls_equal != 0);
        },
        is_lazyframe);
}

PyObject* LazyFrame_concat(PyObject* self, PyObject* args) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    const Py_ssize_t n = PyTuple_GET_SIZE(args);
    dftracer::utils::dstd::Vector<LazyFrameObject*> others;
    others.reserve(static_cast<std::size_t>(n));
    for (Py_ssize_t i = 0; i < n; ++i) {
        LazyFrameObject* o =
            as_native<LazyFrameObject>(PyTuple_GET_ITEM(args, i));
        if (!o) return nullptr;
        others.push_back(o);
    }
    return run_lazy_op([&] {
        dataframe::LazyFrame out = b->lf;
        for (LazyFrameObject* o : others) out = out.concat(o->lf);
        return out;
    });
}

// _drop_duplicates(subset=None) -> LazyFrame | None: drop_duplicates(), or
// None when the plan holds columns that its data names (the rows it keeps
// are then known only to the eager op on the frame it collects to).
PyObject* LazyFrame__drop_duplicates(PyObject* self, PyObject* args,
                                     PyObject* kwds) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    dftracer::utils::python::frame::SubsetArgs a;
    if (!a.parse(args, kwds, strings_from_str_or_seq)) return nullptr;
    if (b->lf.holds_packed_columns()) Py_RETURN_NONE;
    return run_lazy_op(
        [&] { return b->lf.drop_duplicates(std::move(a.subset)); });
}

PyObject* LazyFrame_sample(PyObject* self, PyObject* args, PyObject* kwds) {
    return lazy_args<dftracer::utils::python::frame::SampleArgs>(
        self, args, kwds,
        [](LazyFrame& lf, dftracer::utils::python::frame::SampleArgs& a) {
            return lf.sample(a.n, a.seed);
        });
}

PyObject* LazyFrame_head_by(PyObject* self, PyObject* args, PyObject* kwds) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    PyObject* keys_obj = nullptr;
    long long n = 0;
    if (!parse_kw<"OL">(args, kwds, {"keys", "n"}, &keys_obj, &n))
        return nullptr;
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> keys;
    if (!strings_from_str_or_seq(keys_obj, keys)) return nullptr;
    return run_lazy_op([&] { return b->lf.head_by(std::move(keys), n); });
}

// group_by_dynamic(time_col, every, period=None, aggs=[], origin=0,
// origin_min=False). period defaults to every (tumbling window).
PyObject* LazyFrame_group_by_dynamic(PyObject* self, PyObject* args,
                                     PyObject* kwds) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    const char* time_col = nullptr;
    long long every = 0;
    PyObject* period_obj = Py_None;
    PyObject* aggs_obj = nullptr;
    long long origin = 0;
    int origin_min = 0;
    if (!parse_kw<"sL|OOLp">(
            args, kwds,
            {"time_col", "every", "period", "aggs", "origin", "origin_min"},
            &time_col, &every, &period_obj, &aggs_obj, &origin, &origin_min))
        return nullptr;
    long long period = every;
    if (period_obj && period_obj != Py_None) {
        period = PyLong_AsLongLong(period_obj);
        if (period == -1 && PyErr_Occurred()) return nullptr;
    }
    dftracer::utils::dstd::Vector<GroupAgg> aggs;
    if (aggs_obj && aggs_obj != Py_None && !aggs_from_seq(aggs_obj, aggs))
        return nullptr;
    return run_lazy_op([&] {
        return b->lf.group_by_dynamic(time_col, every, period, std::move(aggs),
                                      origin, origin_min != 0);
    });
}

PyObject* LazyFrame_pivot(PyObject* self, PyObject* args, PyObject* kwds) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    const char* index = nullptr;
    const char* on = nullptr;
    const char* values = nullptr;
    const char* agg = "first";
    if (!parse_kw<"sss|s">(args, kwds, {"index", "on", "values", "agg"}, &index,
                           &on, &values, &agg))
        return nullptr;
    return run_lazy_op([&] { return b->lf.pivot(index, on, values, agg); });
}

// _reads_within(outer) -> this plan with the reads of its source kept to the
// budget of `outer`, the plan it goes into.
PyObject* LazyFrame__reads_within(PyObject* self, PyObject* outer) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    LazyFrameObject* o = as_native<LazyFrameObject>(outer);
    if (!b || !o) return nullptr;
    return run_lazy_op([&] {
        return dataframe::detail::reads_within(b->lf, o->lf.memory_budget());
    });
}

PyObject* LazyFrame_memory_budget(PyObject* self, PyObject* bytes) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    unsigned long long v = PyLong_AsUnsignedLongLong(bytes);
    if (v == static_cast<unsigned long long>(-1) && PyErr_Occurred())
        return nullptr;
    return run_lazy_op([&] { return b->lf.memory_budget(v); });
}

namespace {

/// The Python function that builds the plan of a deferred op. Its last
/// owner may be an engine thread, so it takes the GIL to let go, and after the
/// exit hook closed the gate it leaves the function to the process exit.
struct PyBuilder {
    explicit PyBuilder(PyObject* f) : fn(f) { Py_INCREF(f); }
    PyBuilder(const PyBuilder&) = delete;
    PyBuilder& operator=(const PyBuilder&) = delete;
    ~PyBuilder() {
        python::runtime::with_gil([this] { Py_DECREF(fn); });
    }
    PyObject* fn;
};

/// Calls `fn` on the engine thread with the argument `make_arg` builds and
/// returns what `take_result` reads from its result. The thread is counted by
/// the exit gate, so the exit hook waits for the call and the interpreter does
/// not finalize under it; once the gate is closed `fn` is not called and the
/// op ends as cancelled. `take_result` gives none, with a Python error set,
/// for a result of the wrong type. `what` names the function in the errors.
template <class T, class MakeArg, class TakeResult>
dftracer::utils::dstd::Result<T> call_python(PyBuilder& b, const char* what,
                                             MakeArg make_arg,
                                             TakeResult take_result) {
    if (!python::runtime::enter_python())
        return dftracer::utils::dstd::Error(
            dftracer::utils::dstd::Condition::Cancelled,
            dftracer::utils::dstd::fmt<"{} was not run: the interpreter is "
                                       "exiting">(what));
    // `fn` can wait for work of this pool on a thread this worker cannot see,
    // such as a Python thread pool that runs a plan.
    dftracer::utils::coro::BlockingRegion block;
    PyGILState_STATE gil = PyGILState_Ensure();
    PyObject* arg = make_arg();
    PyObject* got = arg != nullptr ? PyObject_CallOneArg(b.fn, arg) : nullptr;
    Py_XDECREF(arg);
    dftracer::utils::dstd::Optional<T> made;
    if (got != nullptr) {
        made = take_result(got);
        Py_DECREF(got);
    }
    dftracer::utils::dstd::Optional<dftracer::utils::dstd::Error> failed;
    if (!made) {
        if (PyErr_Occurred() == nullptr)
            PyErr_SetString(PyExc_TypeError, "the function gave a wrong type");
        failed = dftracer::utils::python::core::take_py_exception(
            dftracer::utils::dstd::fmt<"{} raised an error">(what));
    }
    PyGILState_Release(gil);
    python::runtime::leave_python();
    if (failed) return *failed;
    return std::move(*made);
}

/// Calls the builder with `plan` and returns the plan it gives back.
dftracer::utils::dstd::Result<LazyFrame> call_builder(PyBuilder& b,
                                                      LazyFrame plan) {
    return call_python<LazyFrame>(
        b, "the plan builder", [&] { return make_lazyframe(std::move(plan)); },
        [](PyObject* got) -> dftracer::utils::dstd::Optional<LazyFrame> {
            if (const LazyFrameObject* o = as_native<LazyFrameObject>(got))
                return o->lf;
            PyErr_SetString(PyExc_TypeError,
                            "a plan builder must return a LazyFrame");
            return dftracer::utils::dstd::nullopt;
        });
}

/// Calls the step with `frame` and returns the frame it gives back.
dftracer::utils::dstd::Result<dataframe::DataFrame> call_step(
    PyBuilder& b, dataframe::DataFrame frame) {
    return call_python<dataframe::DataFrame>(
        b, "the plan step",
        [&] { return python::frame::wrap_dataframe(std::move(frame)); },
        [](PyObject* got)
            -> dftracer::utils::dstd::Optional<dataframe::DataFrame> {
            dataframe::DataFrame out;
            if (python::frame::unwrap_dataframe(got, out)) return out;
            PyErr_Clear();
            PyErr_SetString(PyExc_TypeError,
                            "a plan step must return a DataFrame");
            return dftracer::utils::dstd::nullopt;
        });
}

/// The body of _defer and _defer_frame: reads (label, fn, names=None) and
/// returns the plan that `make(plan, label, held, names)` builds. A TypeError
/// with `not_callable` when `fn` cannot be called.
template <class Make>
PyObject* defer_with(PyObject* self, PyObject* args, const char* not_callable,
                     Make make) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    const char* label = nullptr;
    PyObject* fn = nullptr;
    PyObject* names_arg = Py_None;
    if (!PyArg_ParseTuple(args, "sO|O", &label, &fn, &names_arg))
        return nullptr;
    if (!PyCallable_Check(fn)) {
        PyErr_SetString(PyExc_TypeError, not_callable);
        return nullptr;
    }
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::String> names;
    if (names_arg != Py_None && !parse_str_list(names_arg, "names", names))
        return nullptr;
    return run_lazy_op([&] {
        return make(b->lf, label,
                    dftracer::utils::dstd::make_shared<PyBuilder>(fn),
                    std::move(names));
    });
}

}  // namespace

PyObject* LazyFrame_defer(PyObject* self, PyObject* args) {
    return defer_with(
        self, args, "_defer: build must be callable",
        [](const LazyFrame& lf, const char* label, auto held, auto names) {
            return dataframe::defer(
                lf, label,
                [held](LazyFrame plan) {
                    return call_builder(*held, std::move(plan));
                },
                std::move(names));
        });
}

PyObject* LazyFrame_defer_frame(PyObject* self, PyObject* args) {
    return defer_with(
        self, args, "_defer_frame: step must be callable",
        [](const LazyFrame& lf, const char* label, auto held, auto names) {
            return dataframe::defer_frame(
                lf, label,
                [held](dataframe::DataFrame frame) {
                    return call_step(*held, std::move(frame));
                },
                std::move(names));
        });
}

PyObject* LazyFrame_schema(PyObject* self, PyObject*) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    return guard([&] { return str_list_from(b->lf.schema()); });
}

namespace {

// The `(batch_size=0, runtime=None)` arguments of a method that runs the plan.
struct BatchRun {
    LazyFrameObject* b = nullptr;
    long long batch_size = 0;
    dftracer::utils::dstd::SharedPtr<dftracer::utils::Runtime> rt;

    bool parse(PyObject* self, PyObject* args, PyObject* kwds) {
        b = as_native<LazyFrameObject>(self);
        if (!b) return false;
        PyObject* runtime_arg = nullptr;
        if (!parse_kw<"|LO">(args, kwds, {"batch_size", "runtime"}, &batch_size,
                             &runtime_arg))
            return false;
        rt = runtime_from_arg(runtime_arg);
        return rt != nullptr;
    }
};

}  // namespace

PyObject* LazyFrame_explain(PyObject* self, PyObject* args, PyObject* kwds) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    int analyze = 0;
    long long batch_size = 0;
    PyObject* runtime_arg = nullptr;
    if (!parse_kw<"|pLO">(args, kwds, {"analyze", "batch_size", "runtime"},
                          &analyze, &batch_size, &runtime_arg))
        return nullptr;
    dftracer::utils::dstd::String text;
    if (analyze == 0) {
        return guard([&] {
            text = b->lf.explain();
            return PyUnicode_FromStringAndSize(
                text.data(), static_cast<Py_ssize_t>(text.size()));
        });
    }
    dftracer::utils::dstd::SharedPtr<dftracer::utils::Runtime> rt =
        runtime_from_arg(runtime_arg);
    if (!rt) return nullptr;
    const LazyFrame lf = b->lf;
    if (!run_blocking([&] {
            text = dftracer::utils::python::core::py_unwrap(
                rt->submit(lf.explain_analyze(batch_size)).get());
        }))
        return nullptr;
    return PyUnicode_FromStringAndSize(text.data(),
                                       static_cast<Py_ssize_t>(text.size()));
}

PyObject* LazyFrame_collect(PyObject* self, PyObject* args, PyObject* kwds) {
    BatchRun run;
    if (!run.parse(self, args, kwds)) return nullptr;
    LazyFrameObject* b = run.b;
    const long long batch_size = run.batch_size;
    auto rt = std::move(run.rt);
    dataframe::DataFrame out;
    const LazyFrame lf = b->lf;
    if (!run_blocking([&] {
            out = dftracer::utils::python::core::py_unwrap(
                rt->submit(lf.collect(batch_size)).get());
        }))
        return nullptr;
    return dftracer::utils::python::frame::wrap_dataframe(std::move(out));
}

PyObject* LazyFrame_sink_plugin(PyObject* self, PyObject* args,
                                PyObject* kwds) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    const char* name = nullptr;
    PyObject* options_arg = nullptr;
    long long batch_size = 0;
    PyObject* runtime_arg = nullptr;
    if (!parse_kw<"s|OLO">(args, kwds,
                           {"name", "options", "batch_size", "runtime"}, &name,
                           &options_arg, &batch_size, &runtime_arg))
        return nullptr;
    dftracer::utils::dstd::SharedPtr<dftracer::utils::Runtime> rt =
        runtime_from_arg(runtime_arg);
    if (!rt) return nullptr;
    // The mapping is read with the GIL held: no Python API runs below.
    dftracer::utils::dstd::Vector<dftracer::utils::dstd::Pair<
        dftracer::utils::dstd::String, dftracer::utils::dstd::String>>
        options;
    if (options_arg != nullptr && options_arg != Py_None) {
        if (!PyDict_Check(options_arg)) {
            PyErr_SetString(PyExc_TypeError,
                            "options must be a dict of str to str, or None");
            return nullptr;
        }
        PyObject* key = nullptr;
        PyObject* value = nullptr;
        Py_ssize_t pos = 0;
        while (PyDict_Next(options_arg, &pos, &key, &value)) {
            Py_ssize_t key_size = 0;
            Py_ssize_t value_size = 0;
            const char* key_text = PyUnicode_AsUTF8AndSize(key, &key_size);
            if (key_text == nullptr) {
                PyErr_SetString(PyExc_TypeError,
                                "sink option names must be str");
                return nullptr;
            }
            const char* value_text =
                PyUnicode_AsUTF8AndSize(value, &value_size);
            if (value_text == nullptr) {
                PyErr_SetString(PyExc_TypeError,
                                "sink option values must be str");
                return nullptr;
            }
            options.emplace_back(
                dftracer::utils::dstd::String(
                    key_text, static_cast<std::size_t>(key_size)),
                dftracer::utils::dstd::String(
                    value_text, static_cast<std::size_t>(value_size)));
        }
    }
    dataframe::SinkSummary summary;
    const LazyFrame lf = b->lf;
    if (!run_blocking([&] {
            summary = dftracer::utils::python::core::py_unwrap(
                rt->submit(lf.sink(name, std::move(options), batch_size))
                    .get());
        }))
        return nullptr;
    return Py_BuildValue("(LL)", static_cast<long long>(summary.rows),
                         static_cast<long long>(summary.batches));
}

dftracer::utils::coro::CoroTask<
    dftracer::utils::dstd::Result<dataframe::DataFrame>>
collect_owned(LazyFrame lf, std::int64_t batch_size) {
    auto collecting = lf.collect(batch_size);
    co_return co_await std::move(collecting);
}

PyObject* LazyFrame_collect_async(PyObject* self, PyObject* args,
                                  PyObject* kwds) {
    BatchRun run;
    if (!run.parse(self, args, kwds)) return nullptr;
    LazyFrameObject* b = run.b;
    const long long batch_size = run.batch_size;
    auto rt = std::move(run.rt);
    return dftracer::utils::python::runtime::submit_task_handle(
        std::move(rt), collect_owned(b->lf, batch_size), "lazyframe-collect",
        [](dftracer::utils::dstd::Result<dataframe::DataFrame>& result)
            -> PyObject* {
            return dftracer::utils::python::frame::wrap_dataframe(
                std::move(*result));
        });
}

// Drains the plan's chunk generator into `state`, which the Python iterator
// pulls from with the GIL released.
dftracer::utils::coro::CoroTask<void> drain_stream(
    dftracer::utils::dstd::SharedPtr<
        dftracer::utils::python::trace::StreamingState<dataframe::DataFrame>>
        state,
    LazyFrame lf, std::int64_t batch_size) {
    auto gen = lf.stream(batch_size);
    for (;;) {
        auto settled = co_await gen.settled_next();
        // A dropped iterator is a normal end, not a cancelled task.
        if (state->cancelled()) {
            if (settled.value) dstd::discard_unread(*settled.value);
            break;
        }
        if (settled.stopped) co_await dftracer::utils::coro::stop_here();
        if (settled.error) {
            state->fail(std::move(*settled.error));
            co_return;
        }
        if (!*settled.value) break;
        auto& next_frame = **settled.value;
        if (!next_frame) {
            state->fail(next_frame.error());
            co_return;
        }
        dataframe::DataFrame df = std::move(*next_frame);
        const std::size_t bytes =
            static_cast<std::size_t>(df.num_rows()) *
            static_cast<std::size_t>(df.num_columns() + 1) * 16;
        if (!state->push(std::move(df), bytes)) break;
    }
    state->complete();
}

PyObject* LazyFrame_stream(PyObject* self, PyObject* args, PyObject* kwds) {
    BatchRun run;
    if (!run.parse(self, args, kwds)) return nullptr;
    LazyFrameObject* b = run.b;
    const long long batch_size = run.batch_size;
    auto rt = std::move(run.rt);
    auto state = dftracer::utils::dstd::make_shared<
        python::trace::StreamingState<dataframe::DataFrame>>(
        dftracer::utils::common::compute_memory_budget(b->lf.memory_budget()));
    auto* it = reinterpret_cast<python::trace::ArrowStreamingIteratorObject*>(
        python::trace::ArrowStreamingIteratorType.tp_new(
            &python::trace::ArrowStreamingIteratorType, nullptr, nullptr));
    if (!it) return nullptr;
    it->cpp_state->state = state;
    it->cpp_state->pull_df = [state]() { return state->pull(); };
    it->cpp_state->get_error = [state]() { return state->error(); };
    // The iterator can live longer than the runtime.
    it->cpp_state->cancel =
        [state, weak = dftracer::utils::dstd::WeakPtr<dftracer::utils::Runtime>(
                    rt)]() {
            state->cancel();
            if (const auto live = weak.lock())
                live->executor()->wake_cancelled();
        };
    auto drain =
        drain_stream(state, b->lf, static_cast<std::int64_t>(batch_size));
    drain.handle().promise().cancel_source = state->cancel_flag();
    Py_BEGIN_ALLOW_THREADS rt->submit(std::move(drain), "lazyframe_stream");
    Py_END_ALLOW_THREADS return reinterpret_cast<PyObject*>(it);
}

PyObject* LazyFrame_output_schema(PyObject* self, PyObject*) {
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    dataframe::Schema schema;
    if (!guard([&] {
            schema = b->lf.output_schema();
            return true;
        }))
        return nullptr;
    PyObject* out = PyList_New(static_cast<Py_ssize_t>(schema.fields.size()));
    if (!out) return nullptr;
    for (std::size_t i = 0; i < schema.fields.size(); ++i) {
        const dataframe::Field& f = schema.fields[i];
        const dstd::StringView zone = f.type.timezone();
        PyObject* zone_name = PyUnicode_FromStringAndSize(
            zone.data(), static_cast<Py_ssize_t>(zone.size()));
        if (!zone_name) {
            Py_DECREF(out);
            return nullptr;
        }
        PyObject* name = PyUnicode_FromStringAndSize(
            f.name.data(), static_cast<Py_ssize_t>(f.name.size()));
        if (!name) {
            Py_DECREF(zone_name);
            Py_DECREF(out);
            return nullptr;
        }
        PyObject* item =
            Py_BuildValue("(NiiN)", name, static_cast<int>(f.type.id),
                          static_cast<int>(f.type.time_unit()), zone_name);
        if (!item) {
            Py_DECREF(out);
            return nullptr;
        }
        PyList_SET_ITEM(out, static_cast<Py_ssize_t>(i), item);
    }
    return out;
}

namespace {

/// Gives up the GIL while a blocking call runs, when this thread holds it. A
/// drain task that needs the GIL would wait for a get_next that waits for it.
class GilRelease {
   public:
    GilRelease() {
        if (python::core::holds_gil()) state_ = PyEval_SaveThread();
    }
    ~GilRelease() {
        if (state_ != nullptr) PyEval_RestoreThread(state_);
    }
    GilRelease(const GilRelease&) = delete;
    GilRelease& operator=(const GilRelease&) = delete;

   private:
    PyThreadState* state_ = nullptr;
};

/// The stream handed to Python: the library stream, with the GIL released
/// around every call that can block.
struct WrappedStream {
    ArrowArrayStream inner{};
};

int wrapped_get_schema(ArrowArrayStream* stream, ArrowSchema* out) {
    auto* self = static_cast<WrappedStream*>(stream->private_data);
    GilRelease release;
    return self->inner.get_schema(&self->inner, out);
}

int wrapped_get_next(ArrowArrayStream* stream, ArrowArray* out) {
    auto* self = static_cast<WrappedStream*>(stream->private_data);
    GilRelease release;
    return self->inner.get_next(&self->inner, out);
}

const char* wrapped_get_last_error(ArrowArrayStream* stream) {
    auto* self = static_cast<WrappedStream*>(stream->private_data);
    return self->inner.get_last_error(&self->inner);
}

void wrapped_release(ArrowArrayStream* stream) {
    dftracer::utils::dstd::UniquePtr<WrappedStream> self(
        static_cast<WrappedStream*>(stream->private_data));
    stream->private_data = nullptr;
    stream->release = nullptr;
    GilRelease release;
    if (self->inner.release != nullptr) self->inner.release(&self->inner);
}

}  // namespace

PyObject* LazyFrame_arrow_c_stream(PyObject* self, PyObject* args) {
    PyObject* requested_schema = Py_None;
    PyObject* runtime = Py_None;
    if (!PyArg_ParseTuple(args, "|OO", &requested_schema, &runtime))
        return nullptr;
    if (!dftracer::utils::python::core::no_requested_schema(requested_schema))
        return nullptr;
    LazyFrameObject* b = as_native<LazyFrameObject>(self);
    if (!b) return nullptr;
    dftracer::utils::dstd::SharedPtr<dftracer::utils::Runtime> rt =
        runtime_from_arg(runtime);
    if (!rt) return nullptr;
    auto wrapped = dftracer::utils::dstd::make_unique<WrappedStream>();
    auto status = arrow::to_arrow_stream(b->lf, *rt, &wrapped->inner);
    if (!status) {
        dftracer::utils::python::core::set_py_error(status.error());
        return nullptr;
    }
    auto outer = dftracer::utils::dstd::make_unique<ArrowArrayStream>();
    outer->get_schema = wrapped_get_schema;
    outer->get_next = wrapped_get_next;
    outer->get_last_error = wrapped_get_last_error;
    outer->release = wrapped_release;
    outer->private_data = wrapped.release();
    return dftracer::utils::python::core::stream_capsule(std::move(outer));
}

PyMethodDef LazyFrame_methods[] = {
    {"__arrow_c_stream__", LazyFrame_arrow_c_stream, METH_VARARGS,
     "__arrow_c_stream__(requested_schema=None, runtime=None): stream the "
     "query, one Arrow batch per get_next."},
    {"filter", LazyFrame_filter, METH_O,
     "filter(ast) -> LazyFrame keeping rows where the predicate holds."},
    {"with_column", LazyFrame_with_column, METH_VARARGS,
     "with_column(name, ast) -> LazyFrame with a column added or replaced."},
    {"select", lazy_names<&LazyFrame::select>, METH_O,
     "select(names) -> LazyFrame projected to the given columns."},
    {"rename", lazy_names<&LazyFrame::rename>, METH_O,
     "rename(names) -> LazyFrame with columns renamed positionally."},
    {"drop", lazy_names<&LazyFrame::drop>, METH_O,
     "drop(names) -> LazyFrame without the named columns, including those "
     "a scan adds per batch."},
    {"rename_columns", LazyFrame_rename_columns, METH_VARARGS,
     "rename_columns(from, to) -> LazyFrame with each `from` column renamed "
     "to the `to` name at the same index."},
    {"slice", LazyFrame_slice, METH_VARARGS,
     "slice(offset, len) -> LazyFrame of the row window."},
    {"head", lazy_count<&LazyFrame::head>, METH_O,
     "head(n) -> LazyFrame of the first n rows."},
    {"tail", lazy_count<&LazyFrame::tail>, METH_O,
     "tail(n) -> LazyFrame of the last n rows."},
    {"drop_nulls", lazy_noarg<&LazyFrame::drop_nulls>, METH_NOARGS,
     "drop_nulls() -> LazyFrame with rows holding any null removed."},
    {"fill_null", LazyFrame_fill_null, METH_O,
     "fill_null(value) -> LazyFrame with nulls filled in every column."},
    {"drop_nans", lazy_noarg<&LazyFrame::drop_nans>, METH_NOARGS,
     "drop_nans() -> LazyFrame with rows holding a NaN in a float column "
     "removed."},
    kw_method("fill_nan", LazyFrame_fill_nan,
              "fill_nan(value) -> LazyFrame with the NaN of every float column "
              "replaced (null for None)."),
    {"with_row_index", lazy_str<&LazyFrame::with_row_index>, METH_O,
     "with_row_index(name) -> LazyFrame with a prepended Int64 index column."},
    {"null_count", lazy_noarg<&LazyFrame::null_count>, METH_NOARGS,
     "null_count() -> LazyFrame of each column's null count (one row)."},
    {"reduce", LazyFrame_reduce, METH_O,
     "reduce(agg) -> LazyFrame: the aggregate named `agg` over every eligible "
     "column, a streaming one-group group-by."},
    kw_method(
        "_group_transform", LazyFrame_group_transform,
        "_group_transform(keys, kind, n=0, method='average', ascending=True) "
        "-> "
        "LazyFrame: the group-wise transform `kind` (cumsum, cummax, cummin, "
        "cumcount, shift, diff, pct_change, rank, ngroup, head, tail, nth) "
        "over "
        "the groups of `keys`, one value per input row in input order."),
    {"_reduce_specs", LazyFrame_reduce_specs, METH_VARARGS,
     "_reduce_specs(agg, keys=None) -> list[tuple]: the spec tuples "
     "that broadcast `agg` over every eligible non-key column, for group_by."},
    {"explode", lazy_str<&LazyFrame::explode>, METH_O,
     "explode(column) -> LazyFrame with the List column expanded per element."},
    kw_method(
        "unnest", LazyFrame_unnest,
        "unnest(column, keep_empty=False) -> LazyFrame expanding a List column "
        "one row per element; an empty/null list drops the row unless "
        "keep_empty, and a List<Struct> flattens into one column per field."),
    {"compare_agg", LazyFrame_compare_agg, METH_VARARGS,
     "compare_agg(variant, n_key) -> LazyFrame: DataFrame.compare_agg over "
     "the two collected plans."},
    kw_method(
        "window", LazyFrame_window,
        "window(partition_by, order_by, specs) -> LazyFrame: SQL window "
        "functions over the collected plan; specs are normalized 12-tuples."),
    kw_method(
        "_column_op", LazyFrame_column_op,
        "_column_op(column, op, column2=None, a=0, b=0, text=None) -> the "
        "registered column op over `column` as a plan step (a breaker)."),
    kw_method(
        "gap_fill", LazyFrame_gap_fill,
        "gap_fill(partition_by, time, bucket, values, mode, start=None, "
        "end=None) -> LazyFrame: a regular time grid over the collected plan."),
    kw_method(
        "asof", LazyFrame_asof,
        "asof(other, on, by, direction, tolerance) -> LazyFrame: temporal "
        "nearest-match join; under a memory budget both plans are sorted and "
        "merged without being collected."),
    kw_method(
        "interval", LazyFrame_interval,
        "interval(other, point, lo, hi, by, outer) -> LazyFrame: "
        "point-in-range "
        "join; under a memory budget both plans are sorted and merged without "
        "being collected."),
    {"unpivot", LazyFrame_unpivot, METH_VARARGS,
     "unpivot(id_vars, value_vars) -> LazyFrame reshaped wide to long."},
    {"melt", LazyFrame_unpivot, METH_VARARGS, "melt(...) -> alias of unpivot."},
    kw_method(
        "topk", LazyFrame_topk,
        "topk(name, k, largest=True) -> LazyFrame of the k extreme rows."),
    {"group_by", LazyFrame_group_by, METH_VARARGS,
     "group_by(key, aggs) -> LazyFrame grouped by key with string-spec aggs."},
    kw_method(
        "sort_by", LazyFrame_sort_by,
        "sort_by(name, descending=False, nulls_last=True) -> LazyFrame sorted "
        "by one column."),
    {"take", LazyFrame_take, METH_O,
     "take(indices) -> LazyFrame keeping the rows at indices (any order, "
     "repeats allowed)."},
    {"filter_mask", LazyFrame_filter_mask, METH_O,
     "filter_mask(mask) -> LazyFrame keeping rows where the precomputed Bool "
     "mask is true."},
    {"_replace", LazyFrame_replace, METH_O,
     "_replace(other) -> None\n\nBecome the plan of `other`, in place."},
    {"index_names", LazyFrame_index_names, METH_NOARGS,
     "index_names() -> list[str]\n\nThe row index columns of the plan's "
     "result; [] for none."},
    {"_index_unless_waiting", LazyFrame_index_unless_waiting, METH_NOARGS,
     "_index_unless_waiting() -> Sequence[str] | None\n\nindex_names() "
     "(the empty tuple for none), or None when some columns of the plan are "
     "named by the data it reads."},
    {"with_index", lazy_names<&LazyFrame::with_index>, METH_O,
     "with_index(names) -> LazyFrame\n\nThe plan with the row index `names` "
     "([] drops it)."},
    {"share", LazyFrame_share, METH_NOARGS,
     "share() -> LazyFrame\n\nA new LazyFrame over the same plan."},
    {"reverse", lazy_noarg<&LazyFrame::reverse>, METH_NOARGS,
     "reverse() -> LazyFrame with rows in reverse order."},
    kw_method(
        "sort_by_multi", LazyFrame_sort_by_multi,
        "sort_by_multi(names, descending=False) -> LazyFrame stably sorted "
        "lexicographically by several key columns."),
    kw_method(
        "join", LazyFrame_join,
        "join(other, on=None, how='inner', left_on=None, right_on=None, "
        "suffix='_right') -> LazyFrame hash-joined with another LazyFrame; "
        "how=inner|left|right|outer|full|semi|anti|cross."),
    {"concat", LazyFrame_concat, METH_VARARGS,
     "concat(*others) -> LazyFrame with every row of this plan followed by "
     "every row of each other plan in turn; schemas must match."},
    kw_method(
        "unique", lazy_subset<&LazyFrame::unique>,
        "unique(subset=None) -> LazyFrame with duplicate rows removed (keep "
        "first), keyed on every column or on the subset names."),
    kw_method(
        "drop_duplicates", lazy_subset<&LazyFrame::drop_duplicates>,
        "drop_duplicates(subset=None) -> unique(subset); with no subset, the "
        "rows are compared on every column that is not an index column."),
    kw_method("_drop_duplicates", LazyFrame__drop_duplicates,
              "_drop_duplicates(subset=None) -> LazyFrame | "
              "None\n\ndrop_duplicates(), "
              "or None when some columns of the plan are named by the data it "
              "reads."),
    {"_to_front", lazy_names<&LazyFrame::to_front>, METH_O,
     "_to_front(names) -> LazyFrame\n\nThe plan with the columns `names` "
     "first, in that order, and every other column after them in its order, "
     "the columns a scan returns beyond its schema among them."},
    kw_method("sample", LazyFrame_sample,
              "sample(n, seed=0) -> LazyFrame deterministic n-row sample."),
    kw_method(
        "head_by", LazyFrame_head_by,
        "head_by(keys, n) -> LazyFrame of the first n rows of each key, in "
        "input order."),
    {"is_duplicated", lazy_noarg<&LazyFrame::is_duplicated>, METH_NOARGS,
     "is_duplicated() -> LazyFrame Bool column, true where the row repeats."},
    {"is_unique", lazy_noarg<&LazyFrame::is_unique>, METH_NOARGS,
     "is_unique() -> LazyFrame Bool column, true where the row is unique."},
    kw_method(
        "group_by_dynamic", LazyFrame_group_by_dynamic,
        "group_by_dynamic(time_col, every, period=None, aggs=[], origin=0, "
        "origin_min=False) -> LazyFrame of time-window aggregates."),
    kw_method(
        "pivot", LazyFrame_pivot,
        "pivot(index, on, values, agg='first') -> LazyFrame reshaped long to "
        "wide."),
    {"to_dummies", lazy_str<&LazyFrame::to_dummies>, METH_O,
     "to_dummies(column) -> LazyFrame one-hot encoding of the column."},
    {"describe", lazy_noarg<&LazyFrame::describe>, METH_NOARGS,
     "describe() -> LazyFrame of per-column summary statistics."},
    {"memory_budget", LazyFrame_memory_budget, METH_O,
     "memory_budget(bytes) -> LazyFrame with the out-of-core spill budget "
     "set."},
    {"_reads_within", LazyFrame__reads_within, METH_O,
     "_reads_within(outer) -> LazyFrame whose source reads keep to the budget "
     "of `outer`."},
    {"auto_spill", lazy_noarg<&LazyFrame::auto_spill>, METH_NOARGS,
     "auto_spill() -> LazyFrame with the spill budget at ~1/3 of memory."},
    {"output_schema", LazyFrame_output_schema, METH_NOARGS,
     "output_schema() -> [(name, dtype id, time unit, timezone)] without "
     "running; the unit (0 s, 1 ms, 2 us, 3 ns) and the zone are those of "
     "a Timestamp, Time or Duration column. A type the "
     "plan cannot know statically is 0 (unknown)."},
    kw_method(
        "stream", LazyFrame_stream,
        "stream(batch_size=0, runtime=None) -> iterator of DataFrame chunks."),
    {"schema", LazyFrame_schema, METH_NOARGS,
     "schema() -> list[str] of output column names, or [] if data-dependent."},
    {"has_undeclared_columns", lazy_flag<&LazyFrame::has_undeclared_columns>,
     METH_NOARGS,
     "has_undeclared_columns() -> bool: whether the plan can return columns "
     "its schema does not list."},
    {"_defer", LazyFrame_defer, METH_VARARGS,
     "_defer(label, build, names=None) -> a plan that runs `build(plan)` on "
     "the frame its input collects to, when it runs, and goes on from the plan "
     "it returns; `names` are its output columns when they are known before."},
    {"_defer_frame", LazyFrame_defer_frame, METH_VARARGS,
     "_defer_frame(label, step, names=None) -> a plan that runs "
     "`step(frame)` on the frame its input collects to, when it runs, and goes "
     "on from the frame it returns; `names` are its output columns when they "
     "are known before, and `step` gives exactly those."},
    {"holds_packed_columns", lazy_flag<&LazyFrame::holds_packed_columns>,
     METH_NOARGS,
     "holds_packed_columns() -> bool: whether some columns of the plan are "
     "named by the data it reads."},
    {"holds_untyped_columns", lazy_flag<&LazyFrame::holds_untyped_columns>,
     METH_NOARGS,
     "holds_untyped_columns() -> bool: whether the plan lists a column whose "
     "type only the data it reads settles."},
    kw_method(
        "explain", LazyFrame_explain,
        "explain(analyze=False, batch_size=0, runtime=None) -> str of the "
        "optimized plan; analyze=True runs it and adds rows, time, votes and "
        "plugin counters."),
    kw_method("collect", LazyFrame_collect,
              "collect(batch_size=65536) -> DataFrame, running the pipeline."),
    kw_method("_sink_plugin", LazyFrame_sink_plugin,
              "_sink_plugin(name, options=None, batch_size=0, runtime=None) -> "
              "(rows, "
              "batches), writing the pipeline's rows to the sink the plugin "
              "registered as name."),
    kw_method(
        "collect_async", LazyFrame_collect_async,
        "collect_async(batch_size=0) -> TaskHandle[DataFrame], running the "
        "pipeline on the Runtime and returning at once."),
    {nullptr, nullptr, 0, nullptr}};

PyObject* collect_all_py(PyObject*, PyObject* args, PyObject* kwds) {
    PyObject* arg = nullptr;
    PyObject* runtime_arg = nullptr;
    if (!parse_kw<"O|O">(args, kwds, {"plans", "runtime"}, &arg, &runtime_arg))
        return nullptr;
    dftracer::utils::dstd::SharedPtr<dftracer::utils::Runtime> rt =
        runtime_from_arg(runtime_arg);
    if (!rt) return nullptr;
    dftracer::utils::dstd::Vector<LazyFrame> plans;
    if (!dftracer::utils::python::core::parse_seq<LazyFrame>(
            arg, "collect_all expects a sequence", plans,
            [](PyObject* item, dftracer::utils::dstd::Vector<LazyFrame>& o) {
                LazyFrameObject* b = as_native<LazyFrameObject>(item);
                if (!b) return false;
                o.push_back(b->lf);
                return true;
            }))
        return nullptr;
    dftracer::utils::dstd::Vector<dataframe::DataFrame> frames;
    if (!run_blocking([&] {
            frames = dftracer::utils::python::core::py_unwrap(
                rt->submit(dataframe::collect_all(std::move(plans))).get());
        }))
        return nullptr;
    PyObject* out = PyList_New(static_cast<Py_ssize_t>(frames.size()));
    if (!out) return nullptr;
    for (std::size_t i = 0; i < frames.size(); ++i) {
        PyObject* df = dftracer::utils::python::frame::wrap_dataframe(
            std::move(frames[i]));
        if (!df) {
            Py_DECREF(out);
            return nullptr;
        }
        PyList_SET_ITEM(out, static_cast<Py_ssize_t>(i), df);
    }
    return out;
}

PyMethodDef lazyframe_module_methods[] = {
    kw_method("collect_all", collect_all_py,
              "collect_all(plans) -> list of DataFrames, one per plan in "
              "order; plans "
              "over the same trace base share one scan."),
    {nullptr, nullptr, 0, nullptr}};

}  // namespace

namespace dftracer::utils::python::frame {

int init_lazyframe(PyObject* m) {
    LazyFrameType = {};
    LazyFrameType.ob_base = {PyObject_HEAD_INIT(nullptr) 0};
    LazyFrameType.tp_name = "dftracer.utils.dftracer_utils_ext.LazyFrame";
    LazyFrameType.tp_basicsize = sizeof(LazyFrameObject);
    LazyFrameType.tp_weaklistoffset = WEAKLIST_OFFSET;
    LazyFrameType.tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE;
    LazyFrameType.tp_doc = "A deferred query over a native vec batch.";
    LazyFrameType.tp_dealloc = reinterpret_cast<destructor>(LazyFrame_dealloc);
    LazyFrameType.tp_methods = LazyFrame_methods;
    LazyFrameType.tp_new = nullptr;  // created only by DataFrame.lazy()
    if (register_type(m, &LazyFrameType, "LazyFrame") < 0) return -1;
    return PyModule_AddFunctions(m, lazyframe_module_methods);
}

TypeBinding lazyframe_binding() {
    return {"LazyFrame", &LazyFrameType, &g_lazyframe_type};
}

PyObject* wrap_lazyframe(dataframe::LazyFrame&& lf) {
    return make_lazyframe(std::move(lf));
}

const dataframe::LazyFrame* lazyframe_of(PyObject* o) {
    LazyFrameObject* b = as_native<LazyFrameObject>(o);
    return b ? &b->lf : nullptr;
}

}  // namespace dftracer::utils::python::frame
