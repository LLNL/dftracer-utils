# SPDX-License-Identifier: MIT
"""The ``DataFrame`` Python wrapper.

``DataFrame`` wraps the native ``_DataFrame`` handle: native frame ops plus
Python-side Arrow/pandas/polars conversion and pickling. Every relational and
reshape primitive - ``join``/``asof``/``interval``, ``window``/``gap_fill``,
``unnest``/``explode``, ``melt``/``pivot``, ``concat``/``union``,
``sample``, ``top_k``, ``sort`` - is a native method that takes and returns
``DataFrame``s, running the SIMD kernels on the native columns; Arrow is crossed
only at the edge (``to_arrow``/``from_arrow``), never as the operating boundary.
See :class:`~dftracer.utils.Series` for the column counterpart.
"""

from __future__ import annotations

import ast
import datetime
import functools
import operator
import pickle
import sys
import weakref
from types import ModuleType
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Collection,
    Literal,
    Mapping,
    Optional,
    Sequence,
    SupportsIndex,
    Tuple,
    TypeVar,
    Union,
    cast,
    get_args,
    overload,
)

from . import dftracer_utils_ext as _ext
from ._agg import AggForm, AggKeyword, AggTuple, free_name, select_aggs
from ._aliases import install as _install_aliases
from ._convert import (
    _apply_index,
    _arrow_native,
    _pandas_default,
    _pandas_nullable,
    _polars_via_arrow,
    _require_pyarrow,
    _row_indices,
    arrow_pandas,
    index_columns,
)
from ._enums import DType, rule_to_units
from ._eval import Columnar
from ._expr import Agg, Col, Expr, Lit, Named, SelectItem, col, resolve_selectors, when
from ._label_join import LABEL_HOWS, Suffixes, check_how, index_merge, label_join
from ._levels import LevelArg, pick_levels
from ._pandas_frame import FramePandasMixin
from ._polars_frame import FramePolarsMixin, _require_polars
from ._series import Series
from ._series_index import default_name, positions, public_name, shown_name
from ._sink_verbs import WriteVerbs
from ._window_spec import norm_window_spec

if TYPE_CHECKING:
    import numpy as np
    import numpy.typing as npt
    import pandas as pd
    import polars as pl
    import pyarrow as pa
    from pandas.api.extensions import ExtensionArray
    from typing_extensions import Buffer, Self

    from ._groupby import GroupBy
    from ._lazyframe import LazyFrame
    from ._loc import At, ILoc, Loc, Resampler
    from ._table import JsonValue
    from ._time_index import TimeResampler
    from .dftracer_utils_ext import Scalar


# What an `@name` of `eval` and `query` may hold: a number, a string, a bool or a
# collection of them (a NumPy array or a Series also works), or a function or a
# module to call.
EvalScalar = Union[int, float, str, bool]
EvalVariable = Union[
    EvalScalar, Collection[EvalScalar], "Series[Any]", Callable[..., object], ModuleType
]
# Finite value sets for the viewer builder args (kept as reusable aliases so the
# wrappers, the dask plan, and the stub share one definition).
PhaseArg = Literal["events", "counters", "aggregated", "metadata", "any"]
TimeUnitArg = Literal["ns", "us", "ms", "sec", "s"]

# One window spec per appended output column; the func literal selects the shape.
RankSpec = Tuple[Literal["row_number", "rank", "dense_rank"], str]
OffsetSpec = Tuple[Literal["lag", "lead"], str, int, str]
RunSpec = Tuple[
    Literal["running_sum", "running_min", "running_max", "running_count", "running_prod"], str, str
]
DeltaSpec = Tuple[Literal["delta"], str, str]
RateSpec = Tuple[Literal["rate"], str, str, str]
RateCounterSpec = Tuple[Literal["rate"], str, str, str, bool]
SessSpec = Union[
    Tuple[Literal["sessionize"], str, float, str],
    Tuple[Literal["sessionize"], str, float, str, Optional[str]],
    Tuple[Literal["sessionize"], str, float, str, Optional[str], float],
]
FrameSpec = Tuple[
    Literal[
        "frame_sum",
        "frame_min",
        "frame_max",
        "frame_count",
        "frame_mean",
        "frame_var",
        "frame_std",
        "frame_count_distinct",
        "frame_collect",
    ],
    str,
    Optional[int],
    Optional[int],
    str,
]
FrameQuantileSpec = Tuple[
    Literal["frame_quantile"],
    str,
    Optional[int],
    Optional[int],
    str,
    int,
    Literal["rows", "range"],
    float,
]
FrameArgSpec = Tuple[
    Literal["frame_arg_max", "frame_arg_min"],
    str,
    Optional[int],
    Optional[int],
    str,
    int,
    Literal["rows", "range"],
    str,
]
NtileSpec = Tuple[Literal["ntile"], int, str]
FrameMinSpec = Tuple[
    Literal[
        "frame_sum",
        "frame_min",
        "frame_max",
        "frame_count",
        "frame_mean",
        "frame_var",
        "frame_std",
        "frame_count_distinct",
        "frame_collect",
    ],
    str,
    Optional[int],
    Optional[int],
    str,
    int,
]
FrameModeSpec = Tuple[
    Literal[
        "frame_sum",
        "frame_min",
        "frame_max",
        "frame_count",
        "frame_mean",
        "frame_var",
        "frame_std",
        "frame_count_distinct",
        "frame_collect",
    ],
    str,
    Optional[int],
    Optional[int],
    str,
    int,
    Literal["rows", "range"],
]
PosSpec = Tuple[Literal["first_value", "last_value", "fill_forward"], str, str]
NthSpec = Tuple[Literal["nth_value"], str, int, str]
WindowSpec = Union[
    RankSpec,
    OffsetSpec,
    RunSpec,
    DeltaSpec,
    RateSpec,
    RateCounterSpec,
    SessSpec,
    FrameSpec,
    FrameMinSpec,
    FrameModeSpec,
    FrameQuantileSpec,
    FrameArgSpec,
    NtileSpec,
    PosSpec,
    NthSpec,
]


JoinHow = Literal[
    "inner", "left", "right", "outer", "full", "semi", "anti", "cross", "lookup", "nest"
]
PivotAgg = Literal[
    "first", "last", "sum", "min", "max", "mean", "count", "var", "std", "skew", "kurt"
]
# The pivot_table aggregates: the native pivot ones and the group-by
# methods that reduce a group to one value.
PivotTableAgg = Literal[
    "first",
    "last",
    "sum",
    "min",
    "max",
    "mean",
    "count",
    "var",
    "std",
    "skew",
    "kurt",
    "median",
    "prod",
    "nunique",
]


def as_names(cols: str | Sequence[str] | None) -> list[str]:
    if cols is None:
        return []
    if isinstance(cols, str):
        return [cols]
    return list(cols)


def single_index(index: Sequence[str], op: str) -> str:
    """The one index column an op reads its time from."""
    if not index:
        raise ValueError(f"{op}: set_index(time) first, or pass on=")
    if len(index) != 1:
        raise ValueError(f"{op}: the index has {len(index)} columns; pass on=")
    return index[0]


def _nan_keys(frame: DataFrame, given: list[str | Series]) -> tuple[DataFrame, list[str | Series]]:
    """The frame and keys for a pandas ``groupby`` over float keys: a NaN is
    missing like a null, so it becomes a null and ``dropna`` treats the two
    alike (the rows keep their places, so the group-wise transforms keep the
    length of the frame)."""
    keys = list(given)
    for i in range(len(keys)):
        key = keys[i]
        column = frame._col(key) if isinstance(key, str) else key
        if not column.dtype.is_float or not column.is_nan().any():
            continue
        cleaned = column.where(column.is_nan().logical_not())
        if isinstance(key, str):
            frame = frame.with_column(key, cleaned)
        else:
            keys[i] = cleaned
    return frame, keys


def _fill_missing(frame: DataFrame, value: bool | int | float | str) -> DataFrame:
    """The nulls, and the NaNs of the float columns, of ``frame`` as ``value``;
    a text has no NaN to fill."""
    if isinstance(value, str):
        return _bound(_ext.DataFrame.fill_null(frame, value))
    return _bound(_ext.DataFrame.fill_null(_ext.DataFrame.fill_nan(frame, value), value))


def _keeps_every_row(mask: Series, rows: int) -> bool:
    """Whether the Bool Series ``mask`` is true on all ``rows`` rows."""
    return len(mask) == rows and mask.null_count == 0 and bool(mask.all())


def _value_kind(dtype: DType) -> str | None:
    """The comparison kind :meth:`DataFrame.eval` gives the lowering for a column:
    the types the engine compares directly (Float16 is not one)."""
    if dtype == DType.BOOL:
        return "bool"
    if dtype.is_numeric:
        return "num"
    return "text" if dtype.is_text else None


_T = TypeVar("_T")
_M = TypeVar("_M", bound=Callable[..., object])
_NA_DTYPES = ("Int", "UInt", "Float", "boolean", "string")
_NUMPY_DTYPES = ("int", "uint", "float")
_NAN_TEXT_DTYPES = ("str", "object")


def _marks_of(theirs: pd.DataFrame, frame: DataFrame) -> dict[str, tuple[str, DType]]:
    """The kind pandas holds each column of ``theirs`` with, with the type the
    column has in ``frame``: ``"na"`` for a nullable or Arrow dtype, which reads a
    null as NA, ``"numpy"`` for a numpy number dtype, which reads it as a NaN and
    has no null in an integer, and for ``object`` text, which reads it as a NaN
    too, and ``"str"`` for ``str`` text, whose tests also give no null. Another
    dtype has none."""
    marks: dict[str, tuple[str, DType]] = {}
    have = set(frame._names())
    for name, dtype in theirs.dtypes.items():
        text = str(dtype)
        if str(name) not in have:
            continue
        held = frame[str(name)].dtype
        if "pyarrow" in text or text.startswith(_NA_DTYPES):
            kind = "na"
        elif text.startswith(_NUMPY_DTYPES):
            kind = "numpy"
        elif held.is_text and text in _NAN_TEXT_DTYPES:
            kind = "str" if text == "str" else "numpy"
        else:
            continue
        marks[str(name)] = (kind, held)
    return marks


def _written_marks(
    marks: Mapping[str, Any],
    frame: DataFrame,
    written: Collection[str],
    kinds: Mapping[str, str] | None = None,
) -> dict[str, tuple[str, DType]]:
    """``marks`` for a ``frame`` that rewrote the columns ``written``, for the
    columns the frame holds. A column written from a known column (``kinds``
    names that column's kind) takes that kind; any other that had a kind keeps
    it with its new type when that type is a number, and has none otherwise.
    A name the frame does not hold has no kind, whatever it had once."""
    have = set(frame._names())
    out = {n: m for n, m in marks.items() if n not in written and n in have}
    for name in written:
        if name not in have:
            continue
        kind = (kinds or {}).get(name) or (marks[name][0] if name in marks else None)
        if kind is None:
            continue
        dtype = frame[name].dtype
        if dtype.is_numeric or (dtype.is_text and name in (kinds or {})):
            out[name] = (kind, dtype)
    return out


# The kind pandas held a column with, by the Series that a frame gave when it
# was read by name: the Series itself (by identity, so that a computed Series
# of equal values has none). An entry goes with its Series.
_READ_KINDS: dict[int, tuple[weakref.ref[Any], str]] = {}


def _note_kind(column: object, kind: str) -> None:
    key = id(column)

    def gone(_ref: object) -> None:
        _READ_KINDS.pop(key, None)

    try:
        _READ_KINDS[key] = (weakref.ref(column, gone), kind)
    except TypeError:  # a value that holds no weak reference has no kind
        return


def _source_kind(marks: Mapping[str, Any], value: object) -> str | None:
    """The kind of the column ``value`` is: the Series read from a column that
    has one by name, or a bare column expression naming such a column. Any
    other value (a scalar, a computed Series) has none, whatever its values."""
    if isinstance(value, Series):
        held = _READ_KINDS.get(id(value))
        return held[1] if held and held[0]() is value else None
    if type(value) is Col and value.name in marks:
        return str(marks[value.name][0])
    return None


def _moved_marks(marks: Mapping[str, Any], mapping: Mapping[str, str]) -> dict[str, Any]:
    """``marks`` after the columns are renamed by ``mapping``: a kind goes with
    its column to the new name, and a column the rename covers is gone."""
    covered = set(mapping) | set(mapping.values())
    out = {n: m for n, m in marks.items() if n not in covered}
    for old, new in mapping.items():
        if old in marks:
            out[new] = marks[old]
    return out


def _carry_marks(
    src: DataFrame,
    out: _T,
    skip: Collection[str] = (),
    rewritten: Collection[str] = (),
    kinds: Mapping[str, str] | None = None,
) -> _T:
    """``out``, made from ``src`` by an op that keeps its columns as they are,
    with the kinds ``src`` has for the columns ``skip`` leaves out. A column in
    ``rewritten`` keeps its kind when it is still a number (see
    :func:`_written_marks`)."""
    marks = getattr(src, "_marks", None)
    if marks and out is not src and isinstance(out, DataFrame):
        if rewritten or kinds:
            out._marks = _written_marks(marks, out, rewritten, kinds)
        else:
            have = set(out._names())
            out._marks = {n: m for n, m in marks.items() if n not in skip and n in have}
    return out


def _joined_marks(parts: Sequence[DataFrame], out: DataFrame) -> DataFrame:
    """``out``, the rows of ``parts`` one after the other, with the kind of each
    column that every part holds with the same kind, as pandas keeps a dtype
    only when the parts agree."""
    kept = _agreed_marks(parts)
    have = set(out._names())
    kept = {n: m for n, m in kept.items() if n in have}
    if kept:
        out._marks = kept
    return out


def _agreed_marks(parts: Sequence[Any]) -> dict[str, Any]:
    """The kinds every one of ``parts`` (frames or plans) holds a column with."""
    first = getattr(parts[0], "_marks", None)
    if not first:
        return {}
    return {
        n: m
        for n, m in first.items()
        if all((getattr(p, "_marks", None) or {}).get(n) == m for p in parts[1:])
    }


def _keeps_marks(method: _M) -> _M:
    """``method`` of a frame, whose result keeps the columns as they are."""

    @functools.wraps(method)
    def wrapper(self: DataFrame, *args: object, **kwargs: object) -> object:
        return _carry_marks(self, method(self, *args, **kwargs))

    return cast("_M", wrapper)


def _pandas_columns(frame: DataFrame) -> tuple[set[str], set[str], set[str]]:
    """The columns of ``frame`` that came from pandas as a nullable dtype, which
    reads a null as NA, as a numpy number dtype or ``str`` or ``object`` text,
    which reads it as a NaN, and the ``str`` ones of the second. A frame made
    elsewhere has none. The kinds come from the table header a read gave it, or
    from the marks `from_pandas` set, which the ops that keep a column pass on
    while it keeps its type."""
    header = getattr(frame, "_table_header", None)
    dtypes = {f["name"]: str(f.get("dtype", "")) for f in (header["fields"] if header else ())}
    text = {
        n
        for n, t in dtypes.items()
        if t in _NAN_TEXT_DTYPES and n in frame and frame[n].dtype.is_text
    }
    nullable = {n for n, t in dtypes.items() if t.startswith(_NA_DTYPES)}
    numpy_made = {n for n, t in dtypes.items() if t.startswith(_NUMPY_DTYPES)} | text
    strs = {n for n in text if dtypes[n] == "str"}
    for name, (kind, dtype) in (getattr(frame, "_marks", None) or {}).items():
        if name in frame and frame[name].dtype == dtype:
            (nullable if kind == "na" else numpy_made).add(name)
            if kind == "str":
                strs.add(name)
    return nullable, numpy_made, strs


def _kind_marks(
    frame: DataFrame, nullable: set[str], numpy_made: set[str], strs: set[str]
) -> dict[str, tuple[str, DType]]:
    """The sets of :func:`_pandas_columns` as marks on the columns ``frame`` holds."""
    have = set(frame._names())
    kinds = {
        **dict.fromkeys(numpy_made, "numpy"),
        **dict.fromkeys(strs, "str"),
        **dict.fromkeys(nullable, "na"),
    }
    return {n: (k, frame[n].dtype) for n, k in kinds.items() if n in have}


def _pandas_marks(frame: DataFrame) -> dict[str, tuple[str, DType]]:
    """The kinds of :func:`_pandas_columns` as marks on the columns' types."""
    return _kind_marks(frame, *_pandas_columns(frame))


def _lower_line(
    frame: DataFrame,
    line: str,
    variables: dict[str, Any],
    shown: dict[str, str],
    whole_line: bool = False,
    null_made: list[str] | None = None,
    null_cols: Collection[str] = (),
    na_cols: Collection[str] = (),
    numpy_cols: Collection[str] = (),
    str_cols: Collection[str] = (),
    value_reads: dict[str, bool] | None = None,
    one_value: list[int | float | str | None] | None = None,
) -> tuple[str | None, Expr, DataFrame]:
    """The target and the column expression of one eval line, or of a call
    argument when not ``whole_line``, and the frame to apply it to: ``frame``
    plus an all-null column when the expression reads one. ``null_made``
    receives the target when its line makes a null in a numpy integer column
    (a ``where``, ``mask``, ``%`` or ``//``) or reads a column of ``null_cols``,
    which an earlier line made so: pandas holds it as float64, as the lowering
    does. ``one_value`` receives the scalar of a line that an aggregate or
    ``math`` makes one constant."""
    from ._transpile import NULL_COLUMN, transpile_expr

    names = frame._names()
    dtypes = {c: frame[c].dtype for c in names}
    int_inputs = {c: t.name.startswith(("INT", "UINT")) for c, t in dtypes.items()}
    kinds = {c: k for c, k in ((c, _value_kind(t)) for c, t in dtypes.items()) if k}
    wide = [c for c, t in dtypes.items() if t == DType.LARGE_STRING]
    # A narrower unsigned column fits an Int64 null, as a signed one does.
    unsigned = [c for c, t in dtypes.items() if t == DType.UINT64]
    int_types = {c: t for c, t in dtypes.items() if t.is_integer}
    # pandas holds a column that has a null, or one imported from a nullable
    # integer dtype, with room for a null; any other integer column it holds as
    # numpy does.
    header = getattr(frame, "_table_header", None)
    nullable = {
        f["name"]
        for f in (header["fields"] if header else ())
        if str(f.get("dtype", "")).startswith(("Int", "UInt"))
    }
    # A nullable dtype reads a null as NA; a numpy float column holds it as a
    # NaN, which compares False.
    from_na, from_numpy, from_str = _pandas_columns(frame)
    na_dtypes = set(na_cols) | from_na
    numpy_made = (set(numpy_cols) | from_numpy) - na_dtypes
    # A numpy integer column that holds a null was made by a write of a
    # `where` or the like: pandas holds it as float64 with a NaN.
    held_null = {c for c in int_types if c in numpy_made and frame[c].null_count > 0}
    masked = [
        c for c in int_types if (frame[c].null_count > 0 and c not in held_null) or c in nullable
    ]
    # A text shift makes a null that no count of the column shows.
    nans = [
        c
        for c, t in dtypes.items()
        if c in numpy_made
        and (t.is_text or ((t.is_float or t == DType.BOOL) and frame[c].null_count > 0))
    ]
    checks: list[tuple[Expr, Exception]] = []

    def with_null(e: Expr) -> Series:
        if type(e) is Col:
            return frame[e.name]
        # An expression that reads the all-null column is applied to a frame that has it.
        if NULL_COLUMN not in Columnar(e).columns:
            return e.apply(frame)
        both = frame.with_columns(
            **{NULL_COLUMN: _ext._series_nulls(int(DType.FLOAT64), len(frame))}
        )
        return e.apply(both)

    target, column_expr = transpile_expr(
        line,
        names,
        int_inputs,
        variables,
        kinds,
        shown,
        wide,
        unsigned,
        whole_line,
        int_types,
        masked,
        checks,
        lambda e: bool(with_null(e).any()),
        null_made,
        [*null_cols, *held_null],
        sorted(na_dtypes),
        nans,
        sorted(numpy_made),
        sorted(set(str_cols) | from_str),
        value_reads,
        with_null,
        one_value,
    )
    # `where` / `mask` without a replacement read an all-null column (the
    # expression language has no null literal).
    if NULL_COLUMN in Columnar(column_expr).columns:
        frame = frame.with_columns(
            **{NULL_COLUMN: _ext._series_nulls(int(DType.FLOAT64), len(frame))}
        )
    for check, error in checks:
        if bool(check.apply(frame).any()):
            raise error
    return target, column_expr, frame


def _filled(column: Series) -> object:
    """The NumPy array of ``column`` with its nulls filled as pandas stores them,
    so an integer column keeps its exact values."""
    dtype = column.dtype
    if dtype == DType.BOOL:
        return column.fill_null(False).to_numpy()
    if dtype.is_float:
        return column.fill_null(float("nan")).to_numpy()
    if dtype.is_numeric:
        return column.fill_null(1).to_numpy()
    if dtype.is_text:
        return column.fill_null("").to_numpy()
    return column.to_numpy()


def _is_bool(numpy: ModuleType, value: object) -> bool:
    """Whether a ufunc argument holds Bools: a Bool column, array or scalar."""
    if isinstance(value, Series):
        return value.dtype == DType.BOOL
    return bool(numpy.asarray(value).dtype == numpy.bool_)


# pandas runs these ufuncs as its operators, which ignore NumPy float errors.
_OPERATOR_UFUNCS = frozenset(
    "add subtract multiply divide true_divide floor_divide power remainder"
    " equal not_equal less less_equal greater greater_equal bitwise_and bitwise_or"
    " bitwise_xor negative positive absolute".split()
)
# pandas takes a Python list only in its arithmetic and compare operators.
_LIST_UFUNCS = _OPERATOR_UFUNCS - {"bitwise_and", "bitwise_or", "bitwise_xor"}


def _check_ufunc(
    numpy: ModuleType,
    func: np.ufunc,
    args: list[object],
    kwargs: dict[str, object],
    inputs: Sequence[Series[Any]],
) -> None:
    """Raise for the ufunc calls on a column where pandas and NumPy give
    different answers."""
    from .errors import DFTUtilsTranspileError

    name = func.__name__
    if kwargs or len(args) != func.nin:
        raise DFTUtilsTranspileError(f"{name} takes only its {func.nin} inputs here")
    if func.signature is not None or func.nout != 1:
        raise DFTUtilsTranspileError(f"{name} does not give one value per row")
    rows = len(inputs[0])
    wide = (DType.BOOL, DType.INT64, DType.UINT64, DType.FLOAT64)
    for a in args:
        # Only Bools and 64-bit numbers of one type per value: pandas promotes a
        # narrow type, a NumPy scalar, a mixed list, a null, a NaN, text or an
        # index in other ways than NumPy.
        if isinstance(a, Series):
            # pandas reads a NaN that arithmetic made as null; ours keeps it.
            plain = (
                a.dtype in wide
                and len(a) == rows
                and not (
                    a.dtype == DType.FLOAT64
                    and bool(numpy.isnan(a.fill_null(0.0).to_numpy()).any())
                )
            )
        elif isinstance(a, (list, tuple)):
            if (
                name not in _LIST_UFUNCS
                or type(a).__name__ == "_Indexed"
                or any(c.dtype == DType.UINT64 for c in inputs)
            ):
                raise DFTUtilsTranspileError(f"{name} of a list has no single answer")
            plain = (
                len(a) == rows
                and len({type(v) for v in a}) == 1
                and type(a[0]) in (bool, int, float)
                and all(v == v and abs(v) < 2**63 for v in a)
            )
        elif isinstance(a, numpy.ndarray):
            plain = (
                not isinstance(a, numpy.ma.MaskedArray)
                and a.shape == (rows,)
                and a.dtype in (numpy.bool_, numpy.int64, numpy.uint64, numpy.float64)
                and not (a.dtype.kind == "f" and bool(numpy.isnan(a).any()))
            )
        else:
            plain = type(a) in (bool, int, float) and a == a
        if not plain:
            raise DFTUtilsTranspileError(f"{name} takes only Bool and 64-bit number values here")
    kinds = {
        ("u" if a.dtype == DType.UINT64 else "b" if a.dtype == DType.BOOL else "")
        if isinstance(a, Series)
        else a.dtype.kind
        if isinstance(a, numpy.ndarray)
        else ""
        for a in args
    } | {"i" for a in args if isinstance(a, Series) and a.dtype == DType.INT64}
    kinds |= {"i" for a in args if isinstance(a, numpy.ndarray) and a.dtype.kind == "i"}
    # NumPy turns a signed and an unsigned integer to float and a Bool and an
    # unsigned one to unsigned; pandas gives other types.
    if "u" in kinds and kinds & {"i", "b"}:
        raise DFTUtilsTranspileError(
            f"{name} of an unsigned integer and a signed or Bool value has no single answer"
        )
    if (
        name in ("bitwise_and", "bitwise_or", "bitwise_xor")
        and len({_is_bool(numpy, a) for a in args}) > 1
    ):
        # pandas gives a Bool for a Bool and an integer array and raises for an
        # integer scalar; numpy gives an integer.
        raise DFTUtilsTranspileError(f"{name} of a Bool and a number has no single answer")
    # pandas raises for some of these forms and gives inf or 0 for others.
    if name in ("divide", "true_divide", "floor_divide", "remainder", "power") and any(
        a.dtype == DType.BOOL for a in inputs
    ):
        raise DFTUtilsTranspileError(f"{name} of a Bool column has no single answer")
    if name not in ("floor_divide", "remainder", "fmod"):
        return

    def whole(a: object) -> bool:
        if isinstance(a, Series):
            return not a.dtype.is_float
        return numpy.asarray(a).dtype.kind in "biu"

    divisor = args[1]
    if isinstance(divisor, Series):
        divisor = divisor.fill_null(1).to_numpy()
    # A whole number by zero is 0 in NumPy and on pandas' nullable dtypes and
    # inf or NaN on int64, and the engine does not keep which one a column is.
    if all(whole(a) for a in args) and bool((numpy.asarray(divisor) == 0).any()):
        raise DFTUtilsTranspileError(f"{name} of whole numbers by zero has no single answer")


def _known_anyway(numpy: ModuleType, func: object, args: list[object]) -> npt.NDArray[np.bool_]:
    """The rows where pandas gives a value though an argument is null: ``x ** 0``
    and ``1 ** x`` are 1, and on Bools ``True | NA`` is True and ``False & NA`` is
    False (Kleene logic)."""
    rows = len(next(a for a in args if isinstance(a, Series)))

    def known(i: int, value: object) -> npt.NDArray[np.bool_]:
        a = args[i]
        if isinstance(a, Series):
            return cast(
                "npt.NDArray[np.bool_]",
                numpy.logical_and(a.notna().to_numpy(), numpy.equal(_filled(a), value)),
            )
        if isinstance(a, (bool, int, float)):
            return cast("npt.NDArray[np.bool_]", numpy.full(rows, a == value))
        return cast("npt.NDArray[np.bool_]", numpy.equal(numpy.asarray(a), value))

    out: npt.NDArray[np.bool_] = numpy.zeros(rows, dtype=bool)
    if len(args) != 2:
        return out
    if func is numpy.power:
        return known(1, 0) | known(0, 1)
    bools = all(_is_bool(numpy, a) for a in args)
    if bools and func in (numpy.bitwise_or, numpy.bitwise_and):
        flag = func is numpy.bitwise_or
        return known(0, flag) | known(1, flag)
    return out


def _argument_value(
    frame: DataFrame, text: str, variables: dict[str, Any], shown: dict[str, str]
) -> Series | int | float | str | None:
    """The argument ``text`` of a call: one value when an aggregate or ``math``
    makes it a constant, else its Series."""
    value: list[int | float | str | None] = []
    _, column_expr, work = _lower_line(frame, text, variables, shown, one_value=value)
    return value[0] if value else column_expr.apply(work)


def _lift_calls(
    frame: DataFrame,
    line: str,
    variables: dict[str, Any],
    shown: dict[str, str],
    originals: Mapping[str, object],
) -> tuple[str, DataFrame, dict[str, Any], dict[str, str]]:
    """``line`` with each ``@f(...)`` call of a Python function run, as pandas eval
    runs it: each argument is a constant, a variable or the Series of its eval
    text, and the result is a Series of the frame's length or a scalar. A Series
    result becomes a column of the returned frame and a scalar a variable, named
    in the returned text in place of the call."""
    from ._transpile import _scalar, _Unread, fold_constant, python_calls

    calls = python_calls(line, variables)
    if not calls:
        return line, frame, variables, shown
    variables, shown = dict(variables), dict(shown)
    columns: dict[str, Series] = {}
    pieces: list[str] = []
    done = 0
    for call in calls:

        def argument(text: str, func: object = call.func) -> object:
            node = ast.parse(text.strip(), mode="eval").body
            for n in ast.walk(node):
                held = variables.get(n.id) if isinstance(n, ast.Name) else None
                if isinstance(held, _Unread):
                    held.taken = True  # read here, before the lowering of the line
            if isinstance(node, ast.Name) and node.id in variables:
                # A function gets the variable as given, as in pandas.
                return originals[node.id] if node.id in originals else variables[node.id]
            try:
                return ast.literal_eval(node)
            except ValueError:
                pass
            # pandas computes an argument of constants before the call.
            folded = fold_constant(node, {k: originals.get(k, v) for k, v in variables.items()})
            if folded is not None:
                return folded
            numpy = sys.modules.get("numpy")
            if numpy is None or not isinstance(func, numpy.ufunc):
                inner, with_calls, names, inner_shown = _lift_calls(
                    frame, text, variables, shown, originals
                )
                return _argument_value(with_calls, inner, names, inner_shown)
            from .errors import DFTUtilsTranspileError

            try:
                inner, with_calls, names, inner_shown = _lift_calls(
                    frame, text, variables, shown, originals
                )
            except (TypeError, ValueError) as error:
                raise DFTUtilsTranspileError(
                    f"{func.__name__} of {text.strip()}: {error}"
                ) from error
            made = {
                n.id
                for n in ast.walk(ast.parse(inner.strip(), mode="eval"))
                if isinstance(n, ast.Name)
            }
            # Only a ufunc on a column gives a nested result with pandas' nulls.
            if any(n.startswith("__call_") and n not in shown for n in made & inner_shown.keys()):
                raise DFTUtilsTranspileError(
                    f"{func.__name__} of a call that is not a NumPy ufunc of a column"
                    " has no single answer"
                )
            return _argument_value(with_calls, inner, names, inner_shown)

        args = [argument(a) for a in call.args]
        kwargs = {k: argument(v) for k, v in call.keywords.items()}
        numpy = sys.modules.get("numpy")
        inputs = [a for a in [*args, *kwargs.values()] if isinstance(a, Series)]
        missing = None
        if numpy is not None and inputs and isinstance(call.func, numpy.ufunc):
            _check_ufunc(numpy, call.func, args, kwargs, inputs)
        if (
            numpy is not None
            and isinstance(call.func, numpy.ufunc)
            and any(a.null_count for a in inputs)
        ):
            # A ufunc runs on the exact values and a row with a null argument is
            # null, as pandas runs one on nullable dtypes.
            missing = numpy.zeros(len(inputs[0]), dtype=bool)
            for a in inputs:
                missing |= a.is_null().to_numpy()
            missing &= ~_known_anyway(numpy, call.func, args)
            args = [_filled(a) if isinstance(a, Series) else a for a in args]
            kwargs = {k: _filled(v) if isinstance(v, Series) else v for k, v in kwargs.items()}
        if numpy is not None and inputs and isinstance(call.func, numpy.ufunc):
            try:
                if call.func.__name__ in _OPERATOR_UFUNCS:
                    with numpy.errstate(all="ignore"):
                        result = _scalar(call.func(*args, **kwargs))
                else:
                    result = _scalar(call.func(*args, **kwargs))
            except (TypeError, ValueError, OverflowError) as error:
                from .errors import DFTUtilsTranspileError

                raise DFTUtilsTranspileError(
                    f"{call.func.__name__} has no answer on these values: {error}"
                ) from error
            if isinstance(result, numpy.ndarray) and result.dtype.kind not in "biuf":
                from .errors import DFTUtilsTranspileError

                raise DFTUtilsTranspileError(f"{call.func.__name__} gave {result.dtype} values")
        else:
            result = _scalar(call.func(*args, **kwargs))
        if numpy is not None and isinstance(result, numpy.ndarray) and result.ndim == 1:
            if (
                inputs
                and isinstance(call.func, numpy.ufunc)
                and call.func.__name__ not in ("negative", "positive", "absolute")
                and result.dtype.kind == "f"
            ):
                # pandas reads a NaN result as null, except from its unary
                # operators, which keep the NaN.
                nan = numpy.isnan(result)
                missing = nan if missing is None else missing | nan
            if (
                isinstance(call.func, numpy.ufunc)
                and result.dtype == numpy.float16
                and any(a.null_count for a in inputs)
            ):
                # pandas has no nullable Float16, so a null input widens it.
                result = result.astype(numpy.float32)
            result = Series.from_numpy(result)
            if missing is not None and len(result) == len(missing) and missing.any():
                result = result.mask(Series.from_numpy(missing))
        lifted = numpy is not None and inputs and isinstance(call.func, numpy.ufunc)
        name = f"__{'ufunc' if lifted else 'call'}_{len(shown)}"
        while name in variables or name in frame or name in columns:
            name += "_"
        call_text = line[call.start : call.end]
        for made, spelled in shown.items():
            call_text = call_text.replace(made, spelled)
        if isinstance(result, Series):
            if len(result) != len(frame):
                raise ValueError(
                    f"{call_text} gave {len(result)} values for a frame of {len(frame)} rows"
                )
            columns[name] = result
        elif isinstance(result, (bool, int, float, str)) or result is None:
            variables[name] = result
        else:
            module = type(result).__module__.split(".")[0]
            kind = (
                type(result).__name__
                if module == "builtins"
                else f"{module} {type(result).__name__}"
            )
            raise TypeError(f"{call_text} gave a {kind}, not a Series or a scalar")
        shown[name] = call_text
        # Spaces keep the name apart from a keyword next to it, such as `and`.
        pieces += [line[done : call.start], f" {name} "]
        done = call.end
    pieces.append(line[done:])
    return "".join(pieces), frame.with_columns(**columns) if columns else frame, variables, shown


def _is_key_name(name: str, frame: DataFrame) -> bool:
    return name != "count" and ":" not in name and name in frame


def _bound(native: _ext.DataFrame) -> DataFrame:
    """A native result as the public class: the native factories build it."""
    return cast("DataFrame", native)


def _present_count(column: Series) -> int:
    """The rows of ``column`` that are neither null nor, in a float column,
    NaN."""
    if not column.dtype.is_float:
        return len(column) - column.null_count
    return int(column.notna().astype("int64").sum())


def refuse_label_clash(labels: Sequence[str], keys: Sequence[str]) -> None:
    """A pivot's flat output holds the keys and the pivot values as columns."""
    clash = [k for k in keys if k in labels]
    if clash:
        raise ValueError(f"pivot value {clash[0]!r} clashes with the index column of that name")


class DataFrame(FramePandasMixin, FramePolarsMixin, WriteVerbs, _ext.DataFrame):
    """A named set of columns: native frame ops plus Arrow conversion.

    ``DataFrame({"a": [1, 2]})`` builds one from a ``{name: array-like}``
    mapping, the pandas / polars constructor. A labelled Series in the mapping
    gives the frame its labels, as pandas (see :func:`_with_series_labels`);
    :meth:`from_dict` takes the columns only."""

    # The header a table file gave this frame; only a table read sets it, and
    # to_pandas() reads it (see _table.py).
    __slots__ = ("_table_header", "_marks")
    _table_header: Mapping[str, Any]
    # The kind pandas holds each column with (see _marks_of), carried through
    # the ops that keep a column as it is.
    _marks: Mapping[str, Any]
    # Above an ndarray's, so a numpy scalar or an array on the left
    # (``np.int64(3) // df``) hands the op to this frame. A frame has no
    # ``__array__`` for numpy to read, unlike a Series.
    __array_priority__ = 1000

    # The native type has no constructor of its own: its factories build this
    # class directly (_bind_types), so only a Python-data call comes through
    # here, and __new__ hands back the frame a native importer built.
    def __new__(cls, data: Mapping[str, object] | _ext.DataFrame) -> DataFrame:
        if cls is not DataFrame:
            raise TypeError(
                "DataFrame cannot be subclassed: the native calls build the class bound by "
                "_bind_types, so an instance of a subclass would come back as a DataFrame"
            )
        if isinstance(data, _ext.DataFrame):
            return cast("DataFrame", data)
        native = _native_columns(data)
        if native is not None:
            return _with_series_labels(*native)
        return DataFrame.from_dict(data)

    def __init__(self, data: Mapping[str, object] | _ext.DataFrame) -> None:
        pass

    # -- the index: named columns, or the row position -------------------------
    @_keeps_marks
    def _labelled(self) -> DataFrame:
        """This frame with the row positions as its index when it has none:
        what a pandas op that selects rows keeps, so the rows it keeps say
        where they came from."""
        if _ext.DataFrame.index_names(self):
            return self
        first = default_name(0)
        numbered = _ext.DataFrame.with_row_index(self, first)
        with_labels = _ext.DataFrame.select(numbered, *self._names(), first)
        return _bound(_ext.DataFrame.with_index(with_labels, [first]))

    @_keeps_marks
    def _masked(self, mask: Series) -> DataFrame:
        """The rows the Bool ``mask`` keeps, labelled as :meth:`_selecting`
        labels a filter: the kept positions are both the take and the index,
        so no row index of the whole frame is built first."""
        if _ext.DataFrame.index_names(self) or mask.dtype != DType.BOOL or len(mask) != len(self):
            return self._selecting(lambda f: _bound(_ext.DataFrame.filter(f, mask)), True)
        taken, positions = _ext.DataFrame._filter_positions(self, mask)
        if len(positions) == len(self):
            return _bound(_ext.DataFrame.share(self))
        return self._labelled_by(taken, positions)

    @_keeps_marks
    def _taking(self, positions: Series) -> DataFrame:
        """The rows at the Int64 ``positions`` of this frame with no index,
        labelled by those positions (what :meth:`_labelled` then a take
        gives)."""
        return self._labelled_by(_ext.DataFrame.take(self, positions), positions)

    @staticmethod
    def _labelled_by(taken: _ext.DataFrame, positions: Series) -> DataFrame:
        """``taken`` with the Int64 ``positions`` it came from as its index."""
        first = default_name(0)
        labelled = _ext.DataFrame.with_column(taken, first, positions)
        return _bound(_ext.DataFrame.with_index(labelled, [first]))

    def _row_order(self, by: Sequence[str], descending: Sequence[bool], nulls_last: bool) -> Series:
        """The Int64 positions that order this frame by the distinct columns
        ``by`` (a stable lexicographic sort, one ``descending`` flag each),
        found on the key columns alone."""
        if len(by) == 1:
            return self[by[0]].argsort(descending[0], nulls_last)
        label = free_name("__dftu_pos__", by)
        keys = _ext.DataFrame.select(self, *by)
        numbered = _ext.DataFrame.with_row_index(keys, label)
        ordered = _ext.DataFrame.sort_by_multi(numbered, list(by), list(descending), nulls_last)
        return _ext.DataFrame.__getitem__(ordered, label)

    @_keeps_marks
    def _selecting(
        self, run: Callable[[DataFrame], DataFrame], in_order: bool = False
    ) -> DataFrame:
        """``run`` on this frame under row labels (see :meth:`_labelled`). With
        ``in_order`` (the op only drops rows) a result that kept every row
        has no labels to show and comes back as a frame with no index."""
        if _ext.DataFrame.index_names(self):
            return run(self)
        out = run(self._labelled())
        if in_order and len(out) == len(self):
            return _bound(_ext.DataFrame.select(out, *self._names()))
        return out

    @property
    def index(self) -> Series | DataFrame:
        """The index column set by :meth:`set_index` as a Series (several
        columns: a frame of them), else the row positions (pandas' default
        ``RangeIndex``)."""
        names = self.index_names()
        if not names:
            return self._row_numbers()
        if len(names) == 1:
            return _ext.DataFrame.__getitem__(self, names[0])
        return _bound(_ext.DataFrame.with_index(_ext.DataFrame.select(self, *names), []))

    def _row_numbers(self) -> Series:
        """The row positions as an Int64 Series, built natively."""
        return _ext.DataFrame.with_row_index(self, "__dftu_pos__")["__dftu_pos__"]

    def index_levels(self) -> list[Series]:
        """The index columns, one Series per level; the row positions when no
        index is set."""
        names = self.index_names()
        if not names:
            return [self._row_numbers()]
        return [_ext.DataFrame.__getitem__(self, name) for name in names]

    def set_index(self, names: str | Sequence[str], *, append: bool = False) -> DataFrame:
        """Name the column(s) ``loc`` / ``at`` / ``resample`` read labels
        from: the native row index of the frame. The columns stay in place;
        nothing is copied. Several names are the pandas ``MultiIndex``
        shape: ``loc[(a, b)]`` matches every level, ``loc[a]`` the first. A
        list or struct column cannot be an index. With ``append`` the columns
        become levels after the current ones (a frame with no index keeps its
        row positions as an unnamed first level); a name that is already a level
        is a ``KeyError``, as pandas. Without ``append`` the old index columns are
        dropped, as pandas does, and a name that is a level and not a column is a
        ``KeyError``."""
        keys = [names] if isinstance(names, str) else list(names)
        if not keys:
            raise ValueError("set_index: at least one column")
        if not append:
            missing = [name for name in keys if name not in self.columns]
            if missing:
                raise KeyError(f"None of {missing} are in the columns")
            gone = [n for n in self.index_names() if n not in keys]
            frame = self
            if gone:
                rest = [c for c in self._names() if c not in gone]
                frame = _bound(_ext.DataFrame.select(self, *rest))
            return _bound(_ext.DataFrame.with_index(frame, keys))
        shown = self.columns
        missing = [name for name in keys if name not in shown]
        if missing:
            raise KeyError(f"None of {missing} are in the columns")
        current = self.index_names()
        if current:
            return _bound(_ext.DataFrame.with_index(self, [*current, *keys]))
        first = default_name(0)
        frame = _ext.DataFrame.with_row_index(self, first)
        return _bound(_ext.DataFrame.with_index(frame, [first, *keys]))

    @_keeps_marks
    def reset_index(self, level: LevelArg = None, *, drop: bool = False) -> DataFrame:
        """The index levels ``level`` (a name, a position or a list; all by
        default) back to plain columns, in front of the others and named as
        pandas names them (``index`` for an unnamed single level, ``level_<i>``
        for an unnamed one of several); the other levels stay the index. With
        ``drop`` the levels are removed. With no index, prepend the row
        positions as ``index``, as pandas. ``ValueError`` when a level's name is
        already a column (a frame has no duplicate names)."""
        names = self.index_names()
        effective = names or [default_name(0)]
        picked = (
            sorted(set(pick_levels(effective, level)))
            if level is not None
            else list(range(len(effective)))
        )
        if not names:
            return self if drop else _bound(_ext.DataFrame.with_row_index(self, "index"))
        keep = [names[i] for i in range(len(names)) if i not in picked]
        gone = [names[i] for i in picked]
        if drop:
            rest = [c for c in self._names() if c not in gone]
            return _bound(_ext.DataFrame.with_index(_ext.DataFrame.select(self, *rest), keep))
        shown = [shown_name(names, i) for i in picked]
        visible = self.columns
        if len(set(shown)) != len(shown) or any(s in visible for s in shown):
            clash = next(s for s in shown if s in visible or shown.count(s) > 1)
            raise ValueError(f"cannot insert {clash}, already exists")
        renamed = {a: b for a, b in zip(gone, shown) if a != b}
        out = _ext.DataFrame.rename(self, renamed) if renamed else self
        order = [*shown, *visible, *keep]
        return _bound(_ext.DataFrame.with_index(_ext.DataFrame.select(out, *order), keep))

    @property
    def iloc(self) -> ILoc:
        """Rows and columns by position: ``df.iloc[3]``, ``df.iloc[2:5]``,
        ``df.iloc[[0, 4], "c"]``; assignment rebuilds the touched columns."""
        from ._loc import ILoc

        return ILoc(self)

    @property
    def loc(self) -> Loc:
        """Rows by index label (a value, an inclusive slice, a list, a Bool
        mask or an expression), columns by name; assignment rebuilds the
        touched columns (``df.loc[df["a"] > 1, "c"] = 0``)."""
        from ._loc import Loc

        return Loc(self)

    @property
    def at(self) -> At:
        """One value by index label and column name."""
        from ._loc import At

        return At(self, by_position=False)

    @property
    def iat(self) -> At:
        """One value by row position and column position."""
        from ._loc import At

        return At(self, by_position=True)

    def __setitem__(self, key: object, value: object) -> None:
        """``df["c"] = series | scalar`` adds or replaces a column;
        ``df[mask] = value`` writes every column where the mask holds. The
        frame's columns are immutable: the handle is rebound to a new frame
        that shares every untouched column."""
        from ._loc import Labels, Rows, assign_rows, rows_by_label

        if isinstance(key, str):
            assign_rows(self, Rows.all(), [key], value)
        elif isinstance(key, (list, tuple)):
            assign_rows(self, Rows.all(), [str(k) for k in key], value)
        elif isinstance(key, Series):
            assign_rows(self, rows_by_label(Labels(self), key), self.columns, value)
        else:
            raise TypeError("assign to a column name, a list of names or a Bool mask")

    def resample(
        self,
        rule: int | str | datetime.timedelta,
        closed: Literal["left", "right"] | None = None,
        label: Literal["left", "right"] | None = None,
        on: str | None = None,
        level: int | str | None = None,
        origin: str | datetime.datetime = "start_day",
        offset: str | datetime.timedelta | None = None,
        group_keys: bool = False,
        *,
        unit: str = "us",
    ) -> Resampler | TimeResampler:
        """Time bins of ``rule`` over a Timestamp index level, ``level`` of a
        MultiIndex or the column ``on`` (pandas ``resample``): ``rule`` is
        ``"5s"``, ``"1min"``, ``"D"`` or a calendar rule (``"W"``, ``"ME"``,
        ``"MS"``, ``"QE"``, ``"QS"``, ``"YE"``, ``"YS"``), ``closed``, ``label``,
        ``origin`` and ``offset`` as pandas. The result has one row per bin
        between the first and the last, empty bins included (sum 0, mean
        NaN, count 0), indexed by the bin label. The aggregations are ``sum``,
        ``prod``, ``mean``, ``median``, ``min``, ``max``, ``count``, ``size``,
        ``first``, ``last``, ``std``, ``var``, ``nunique``, ``ohlc`` and
        ``agg``. An Int64 column (DFTracer timestamps) is read in ``unit``
        (``"us"`` by default) with the width ``rule`` and fixed left-closed
        bins; each call is one ``group_by_dynamic`` over the time-sorted
        frame."""
        from ._loc import Resampler
        from ._time_index import is_timestamp, resample

        names = self.index_names()
        legacy = on if on is not None else (names[0] if len(names) == 1 else None)
        if level is None and legacy is not None and legacy in self:
            column = self[legacy]
            if not is_timestamp(column) and column.dtype == DType.INT64:
                if isinstance(rule, datetime.timedelta):
                    raise TypeError("resample: a timedelta rule needs a Timestamp index")
                if closed or label or origin != "start_day" or offset is not None:
                    raise NotImplementedError(
                        "resample: an Int64 column takes rule, on and unit only; "
                        "closed, label, origin and offset need a Timestamp column"
                    )
                return Resampler(self, legacy, rule_to_units(rule, unit))
        return resample(self, rule, closed, label, on, level, origin, offset)

    @classmethod
    def from_arrow(cls, table: pa.Table, rechunk: bool = True) -> DataFrame:
        """Import a ``pyarrow.Table`` (or any ``__arrow_c_stream__`` provider)
        via the Arrow C Data Interface. The buffers are shared, not copied,
        except that a column of several batches that is not nested is joined
        into one buffer, as polars ``from_arrow`` does, since every op reads
        one buffer fastest. ``rechunk=False`` keeps one chunk per batch and
        copies nothing."""
        return _dataframe_from_arrow(table, rechunk)

    @classmethod
    def from_pandas(cls, df: pd.DataFrame) -> DataFrame:
        """Import a ``pandas.DataFrame`` through NumPy, with no pyarrow (see
        :meth:`Series.from_pandas`). A non-default index becomes columns after the
        data columns, named by its levels or ``__index_level_<i>__``, and the
        frame's row index (:meth:`index_names`); the default ``RangeIndex`` (``0 .. n-1``
        with step 1 and no name) is no index, any other range is labels.

        The frame also carries the table header its pandas dtypes describe (width,
        nullable and Arrow dtypes, categories and their order, set and list
        cells, built with no Arrow conversion), so :meth:`write_table` stores
        them and ``to_pandas`` gives ``df`` back until a plan changes the
        frame. A frame with a dtype a table cannot describe, such as a
        datetime, carries none and is written from its schema."""
        columns = [(str(name), df[name]) for name in df.columns]
        if len({n for n, _ in columns}) != len(columns):
            raise ValueError("from_pandas: duplicate column names")
        levels = index_columns(df)
        names = [n for n, _ in levels]
        if len({n for n, _ in columns + levels}) != len(columns) + len(levels):
            raise ValueError("from_pandas: an index level name collides with a column name")
        from ._table import _describe_pandas

        imported, header = _describe_pandas(df, columns, levels)
        # The levels are columns of the frame, so a column takes no labels of its own.
        frame = _frame_of(imported, Series._from_pandas_values)
        if names:
            frame = _bound(_ext.DataFrame.with_index(frame, names))
        if header is not None:
            frame._table_header = header
        if marks := _marks_of(df, frame):
            frame._marks = marks
        return frame

    @classmethod
    def from_polars(cls, df: pl.DataFrame) -> DataFrame:
        """Import a ``polars.DataFrame`` with no pyarrow: through the Arrow C stream
        that polars exports (polars >= 1.3), sharing its buffers, else column by
        column (see :meth:`Series.from_polars`)."""
        if hasattr(df, "__arrow_c_stream__") and hasattr(_ext, "_dataframe_from_arrow"):
            return DataFrame(_ext._dataframe_from_arrow(df))
        return _frame_of([(name, df[name]) for name in df.columns], Series.from_polars)

    @classmethod
    def from_parquet(cls, path: str, columns: Sequence[str] | None = None) -> DataFrame:
        """Read a Parquet file into a frame (needs pyarrow)."""
        _require_pyarrow()
        import pyarrow.parquet as pq

        table = pq.read_table(path, columns=columns)
        # Dask writes its default index as a column of this name and lists it as
        # an index column; it is not data. Any other stored index stays a column.
        marker = "__null_dask_index__"
        if marker in table.column_names and marker not in (columns or ()):
            import json

            pandas_md = (table.schema.metadata or {}).get(b"pandas")
            if pandas_md and marker in json.loads(pandas_md).get("index_columns", ()):
                table = table.drop_columns([marker])
        return _dataframe_from_arrow(table)

    @classmethod
    def from_dict(cls, mapping: Mapping[str, object]) -> DataFrame:
        """Import a ``{name: array-like}`` mapping: Series, lists (nested too),
        tuples, ranges,
        NumPy arrays, pandas or polars Series, pandas arrays and flat indexes
        (their values) and Arrow arrays (zero copy through the C Data
        Interface). ``TypeError`` for any other value."""
        native = _native_columns(mapping)
        if native is None:
            kinds = sorted({type(v).__name__ for v in mapping.values()})
            raise TypeError(f"from_dict: cannot import a column of type {', '.join(kinds)}")
        return DataFrame(_ext._dataframe_from_columns(*native))

    @classmethod
    def from_numpy(
        cls,
        arr: npt.NDArray[np.generic] | dict[str, npt.NDArray[np.generic]],
        columns: Sequence[str],
    ) -> DataFrame:
        """Import NumPy columns into a frame.

        ``arr`` is either a 2-D array (one column per column index) or a
        ``{name: 1-D array}`` mapping; ``columns`` names the columns of a 2-D
        array (ignored for a mapping)."""
        if isinstance(arr, dict):
            cols = {name: Series.from_numpy(col) for name, col in arr.items()}
        else:
            cols = {name: Series.from_numpy(arr[:, i]) for i, name in enumerate(columns)}
        return DataFrame(_ext._dataframe_from_columns(list(cols), [c for c in cols.values()]))

    def to_arrow(self) -> pa.Table:
        """This frame as a ``pyarrow.Table`` (zero-copy via the C Data Interface
        stream). Text that ``from_arrow`` read as ``string`` or ``binary`` is
        held as views and copied back into that type."""
        return _require_pyarrow().table(self)

    def _arrow_for_parquet(self) -> pa.Table:
        """The Arrow table a Parquet writer saves: ``to_arrow`` plus the pandas
        metadata block that makes ``pandas.read_parquet`` restore the nullable
        extension dtype (``Int8`` to ``Int64``, ``UInt8`` to ``UInt64``,
        ``boolean``, ``string``) of every integer, bool and string column that
        holds a null. Other columns read as pandas reads them by default. The
        block is made by pyarrow from a zero-row pandas frame; without pandas
        nothing is added."""
        pa = _require_pyarrow()
        table = self.to_arrow()
        try:
            import pandas  # noqa: F401  (to_pandas below needs it)
        except ImportError:
            return table
        extension: dict[str, str] = {}
        for field in table.schema:
            if table.column(field.name).null_count == 0:
                continue
            t = field.type
            if pa.types.is_integer(t):
                extension[field.name] = ("Int" if pa.types.is_signed_integer(t) else "UInt") + str(
                    t.bit_width
                )
            elif pa.types.is_boolean(t):
                extension[field.name] = "boolean"
            elif pa.types.is_string(t) or pa.types.is_large_string(t):
                extension[field.name] = "string"
        if not extension:
            return table
        empty = table.slice(0, 0).to_pandas()
        for name, dtype in extension.items():
            empty[name] = empty[name].astype(dtype)
        block = pa.Table.from_pandas(empty, schema=table.schema, preserve_index=False)
        pandas_md = (block.schema.metadata or {}).get(b"pandas")
        if pandas_md is None:
            return table
        return table.replace_schema_metadata(
            {**(table.schema.metadata or {}), b"pandas": pandas_md}
        )

    def to_pandas(
        self,
        *,
        arrow: bool = False,
        nullable: bool = False,
        index: str | Sequence[str] | None = None,
        set_type: Callable[[list[JsonValue]], object] | None = None,
    ) -> pd.DataFrame:
        """This frame as a pandas DataFrame. By default the columns are NumPy
        dtypes, one copy built natively, except that a
        dictionary-encoded string column becomes ``category`` and an integer,
        bool or string column that holds nulls becomes pandas' own nullable
        dtype (``Int8`` .. ``UInt64``, ``boolean``, ``string``), so
        ``DataFrame.from_pandas(df).to_pandas()`` keeps those dtypes. On pandas 3
        a string column with nulls is the default ``str`` dtype, which holds
        missing values already. Float columns keep NaN. ``arrow=True``
        keeps the columns Arrow-backed (``int64[pyarrow]``, ``string[pyarrow]``,
        ...), sharing this frame's buffers with no copy; ``nullable=True`` gives
        the nullable dtypes (``Int8`` .. ``UInt64``, ``Float32``, ``Float64``,
        ``boolean``, ``string``) even for a column with no nulls, so a null is
        ``pd.NA`` and a float NaN stays NaN; a column of another type converts
        as usual. The NumPy and nullable forms are built natively, one copy
        that pandas owns. A dictionary column reads its native codes, so no
        string is built per row, and keeps the dictionary order of its used
        values; a column of dictionary chunks is one category too, its codes
        joined (a copy). With ``arrow`` each column shares the native buffers.

        ``index`` names the columns to move into the pandas index, in the order
        given: a flat index for one name, a MultiIndex for several. An unknown
        name raises ``KeyError`` and a repeated one ``ValueError``. Without
        ``index``, the frame's own row index (:meth:`index_names`) becomes the
        pandas index, a MultiIndex for several levels; a level that
        :meth:`from_pandas` named ``__index_level_<i>__`` is unnamed again.

        A frame that :class:`~dftracer.utils.trace.TraceViewer` read from a table file is the one
        exception to the rules above: called with no arguments it gives the
        exact pandas frame its table header describes (dtypes, categories, set
        and list cells, Arrow-backed and string-storage dtypes, the index and
        its names). Any explicit ``arrow``, ``nullable`` or ``index`` argument
        ignores the header. A new frame has no header, and a frame changed in
        place (``df["a"] = ...``, ``df.loc[...] = ...``) drops it.

        ``set_type`` builds each cell of a set field of that header from the
        list of the cell's values, in place of ``set``, such as ``frozenset``
        or a ``set`` subclass. It applies only where the header is used: it
        raises ``ValueError`` with ``arrow``, ``nullable`` or ``index`` and on a
        frame without a table header."""
        if arrow and nullable:
            raise ValueError("to_pandas: pass either arrow=True or nullable=True, not both")
        if set_type is not None and (arrow or nullable or index is not None):
            raise ValueError(
                "to_pandas: set_type applies to a table's set cells, which arrow, nullable"
                " and index do not build"
            )
        header = getattr(self, "_table_header", None)
        if header is not None and not arrow and not nullable and index is None:
            from ._table import _exact_pandas

            exact = _exact_pandas(self, header, set_type if set_type is not None else set)
            if exact is not None:
                return exact
        if set_type is not None:
            raise ValueError(
                "to_pandas: set_type needs a frame with a table header, from a table or from_pandas"
            )
        import pandas as pd

        if arrow:
            names = self._names()
            if not names:
                out = pd.DataFrame(index=pd.RangeIndex(self.num_rows))
            else:
                out = pd.DataFrame(
                    {n: arrow_pandas(_ext.DataFrame.__getitem__(self, n)) for n in names},
                    copy=False,
                )
        else:

            def one(name: str) -> pd.Series | npt.NDArray[np.generic] | ExtensionArray:
                col = _ext.DataFrame.__getitem__(self, name)
                values = _pandas_nullable(col) if nullable else None
                return values if values is not None else _pandas_default(col)

            # one copy, so the result is pandas' own and writable
            out = pd.DataFrame({name: one(name) for name in self._names()}, copy=True)
        if index is not None:
            return _apply_index(out, index)
        names = self.index_names()
        return _apply_index(out, names, restore_unnamed=True) if names else out

    def to_polars(self) -> pl.DataFrame:
        """This frame as a polars DataFrame. Where the extension has Arrow
        support and no column is Float16 or a decimal, the frame
        comes through the Arrow PyCapsule stream (polars >= 1.3; an older
        polars raises its own error), without pyarrow; otherwise each column
        uses the native conversion. A dictionary column becomes
        ``Categorical``."""
        polars = _require_polars()
        data: DataFrame | dict[str, pl.Series] | None
        if self.num_rows == 0:
            data = None
        elif hasattr(self, "__arrow_c_stream__") and all(
            _polars_via_arrow(_ext.DataFrame.__getitem__(self, name)) for name in self._names()
        ):
            data = self
        else:
            data = {name: self[name].to_polars() for name in self._names()}
        out: pl.DataFrame = polars.DataFrame(data)
        return out

    def __len__(self) -> int:
        return self.num_rows

    def __repr__(self) -> str:
        from ._repr import frame_repr

        return frame_repr(self)

    def _repr_html_(self) -> str:
        """The table that Jupyter shows for ``display(df)``: the rows of ``repr``."""
        from ._repr import frame_html

        return frame_html(self)

    # -- pandas / polars spellings ---------------------------------------------
    def _names(self) -> list[str]:
        """Every column, the index columns included (``columns`` leaves them out)."""
        return list(self.column_names)

    @property
    def columns(self) -> list[str]:
        """The columns, as pandas shows them: the index columns of
        :meth:`index_names` are not among them. A frame with no index lists
        every column, and the Polars names (``schema``, ``width``, ``select``,
        ``col``) see all of them."""
        names = list(self.column_names)
        index = _ext.DataFrame.index_names(self)
        return [c for c in names if c not in index] if index else names

    @overload
    def __getitem__(self, key: str, /) -> Series: ...
    @overload
    def __getitem__(self, key: list[str] | tuple[str, ...] | Series, /) -> Self: ...
    def __getitem__(self, key: str | list[str] | tuple[str, ...] | Series, /) -> Series | Self:
        """A column by name, a frame of the listed columns or a frame of the
        rows a Bool Series keeps. As pandas, a list takes the columns of
        :attr:`columns` and the frame keeps its index."""
        if isinstance(key, str):
            column = _ext.DataFrame.__getitem__(self, key)
            if (marks := getattr(self, "_marks", None)) and key in marks:
                _note_kind(column, marks[key][0])
            return column
        if isinstance(key, (list, tuple)):
            index = _ext.DataFrame.index_names(self)
            if index:
                shown = set(self.columns)
                missing = [c for c in key if c not in shown]
                if missing:
                    raise KeyError(f"None of {missing} are in the columns")
                return _carry_marks(
                    self, cast("Self", _bound(_ext.DataFrame.select(self, *key, *index)))
                )
        if isinstance(key, Series) and not _ext.DataFrame.index_names(self):
            if _keeps_every_row(key, len(self)):
                return _carry_marks(self, cast("Self", _bound(_ext.DataFrame.share(self))))
            return cast("Self", self._masked(key))
        return _carry_marks(self, _ext.DataFrame.__getitem__(self, key))

    def query(
        self,
        expr: str | None = None,
        *,
        duql: str | None = None,
        local_dict: Mapping[str, EvalVariable] | None = None,
        global_dict: Mapping[str, EvalVariable] | None = None,
        group_by: str | None = None,
        aggs: list[str] | None = None,
        select: list[str] | None = None,
        order_by: str | None = None,
        descending: bool = False,
        limit: int | None = None,
    ) -> DataFrame:
        """The pandas ``query``: the rows where ``expr`` is true, the same rows
        as ``df[df.eval(expr)]``, so a row where it is null is dropped. ``expr``
        takes the syntax of :meth:`eval`, and ``@name`` reads ``local_dict``, then ``global_dict``;
        each one not given is the caller's locals or globals, as pandas. It must
        be one expression that gives a Bool column, else ``TypeError``. The
        rows kept keep their labels, and a frame with no index is labelled by
        the positions kept.

        ``duql`` is a predicate in the duql expression language instead, for
        the duql forms such as ``cat ~ '^i'``; pass ``expr`` or ``duql``, not
        both. ``group_by``, ``aggs``, ``select``, ``order_by``, ``descending``
        and ``limit`` then run as a query plan on the rows kept."""
        if expr is not None and duql is not None:
            raise TypeError("query takes expr or duql=, not both")
        if expr is None and (local_dict is not None or global_dict is not None):
            raise TypeError("local_dict and global_dict apply to expr")
        plan = not (
            group_by is None
            and aggs is None
            and select is None
            and order_by is None
            and limit is None
        )
        if expr is not None:
            mask = self._eval_source(expr, local_dict, global_dict, predicate=True)
            assert isinstance(mask, Series)
            if not plan:
                kept: DataFrame = self[mask]
                return kept
            # The plan runs on the rows kept, as the duql= plan does: no row labels.
            return _bound(_ext.DataFrame.filter(self, mask)).query(
                group_by=group_by,
                aggs=aggs,
                select=select,
                order_by=order_by,
                descending=descending,
                limit=limit,
            )

        def run(f: DataFrame) -> DataFrame:
            return _bound(
                _ext.DataFrame.query(
                    f,
                    duql,
                    group_by=group_by,
                    aggs=aggs,
                    select=select,
                    order_by=order_by,
                    descending=descending,
                    limit=limit,
                )
            )

        if not plan:
            return self._selecting(run, True)
        return run(self)

    @property
    def shape(self) -> tuple[int, int]:
        return (self.num_rows, len(self.columns))

    @property
    def height(self) -> int:
        return self.num_rows

    def _polars_names(self) -> list[str]:
        """The columns the Polars names list: every column but the hidden
        default labels (``__index_level_<n>__``); named index levels stay."""
        hidden = {n for n in _ext.DataFrame.index_names(self) if public_name(n) is None}
        names = list(self.column_names)
        return [c for c in names if c not in hidden] if hidden else names

    @property
    def width(self) -> int:
        """The number of columns, named index levels included, hidden default
        labels not. ``to_arrow`` and ``to_pandas`` still carry the labels, for
        the round trip."""
        return len(self._polars_names())

    @property
    def dtypes(self) -> list[DType]:
        return [self[name].dtype for name in self.columns]

    @property
    def schema(self) -> dict[str, DType]:
        return {name: self[name].dtype for name in self._polars_names()}

    @_keeps_marks
    def drop(
        self,
        *names: str | Sequence[str],
        columns: str | Sequence[str] | None = None,
        axis: int | Literal["index", "columns"] | None = None,
        errors: Literal["raise", "ignore"] = "raise",
    ) -> DataFrame:
        """Every column except ``names`` (``columns=`` is the pandas spelling,
        which names shown columns only: an index column there is a ``KeyError``,
        while a positional name, the Polars form, may be one). ``axis`` is ``None``, ``1`` or ``"columns"``; any other value raises
        ``ValueError`` (the frame has no row labels for ``axis=0``). With
        ``errors="ignore"`` a name with no column is skipped, as pandas."""
        if errors not in ("raise", "ignore"):
            raise ValueError(f"drop: errors must be 'raise' or 'ignore', not {errors!r}")
        if (
            axis is not None
            and not (axis == 1 and not isinstance(axis, bool))
            and axis != "columns"
        ):
            raise ValueError(
                f"drop: axis must be None, 1 or 'columns', not {axis!r} "
                "(dropping rows by label needs the row index; use filter)"
            )
        pandas_named = set(as_names(columns))
        dropped = set(pandas_named)
        for n in names:
            dropped.update(as_names(n))
        shown = set(self.columns)
        missing = [n for n in dropped if n not in (shown if n in pandas_named else self)]
        if missing and errors == "raise":
            raise KeyError(f"drop: no column named {missing[0]!r}")
        dropped.difference_update(missing)
        return _bound(_ext.DataFrame.select(self, *[c for c in self._names() if c not in dropped]))

    def _constant_column(
        self, value: bool | int | float | str | None, rows: int | None = None
    ) -> Series:
        """A column of ``rows`` (this frame's row count by default) holding ``value``: an Int64, Float64,
        Bool or String column, empty for a frame with no rows. ``None`` gives an
        all-null String column, the type a column of only ``None`` has in
        ``from_dict`` and ``from_pandas``."""
        kind = (
            DType.BOOL
            if isinstance(value, bool)
            else DType.INT64
            if isinstance(value, int)
            else DType.FLOAT64
            if isinstance(value, float)
            else DType.STRING
        )
        n = len(self) if rows is None else rows
        if n == 0:
            return _ext._series_from_list([], int(kind))
        # Built from the row count alone, so no other column's nulls reach it.
        if value is None:
            return _ext._series_nulls(int(kind), n)
        return _ext._series_nulls(int(kind), n).fill_null(value)

    def assign(self, **columns: Series | Expr | bool | int | float | str | None) -> DataFrame:
        """Add or replace columns from Series, column expressions or Python
        scalars (pandas ``assign``; polars ``with_columns``). A scalar, or
        ``lit(value)``, gives a column of the frame's row count holding it;
        ``None`` (or ``lit(None)``) gives an all-null String column."""

        out = self
        kinds: dict[str, str] = {}
        marks = getattr(self, "_marks", None)
        for name, value in columns.items():
            if isinstance(value, Lit) and value.value is None:
                value = None  # lit(None) is the null constant, as a bare None is
            if value is None or isinstance(value, (bool, int, float, str)):
                value = out._constant_column(value)
            col = value if isinstance(value, Series) else value.apply(out)
            if marks and (kind := _source_kind(marks, value)):
                kinds[name] = kind
            out = _ext.DataFrame.with_column(out, name, col)
        return _carry_marks(self, out, rewritten=columns, kinds=kinds)

    def with_columns(
        self, *named: Named, **columns: Series | Expr | bool | int | float | str | None
    ) -> DataFrame:
        """:meth:`assign`, also taking named expressions positionally
        (``with_columns((col("a") * 2).alias("b"))``, the polars spelling)."""

        out = self
        for item in named:
            if not isinstance(item, Named):
                raise TypeError("with_columns: a positional item must be expr.alias(name)")
            out = out.assign(**{item.name: item.expr})
        return out.assign(**columns)

    def cast(
        self, dtype: Mapping[str, str | int | DType | type] | str | int | DType | type
    ) -> DataFrame:
        """Cast columns (``astype`` is the pandas name). A mapping casts
        only the named columns; a single dtype casts every column to it. If a
        column cannot be cast the call raises ``TypeError`` that names the column
        and the two types, and no frame is returned."""
        if not isinstance(dtype, Mapping):
            dtype = {name: dtype for name in self.columns}
        casted: dict[str, Series] = {}
        for name, target in dtype.items():
            try:
                casted[name] = _ext.DataFrame.__getitem__(self, name).cast(target)
            except TypeError as e:
                raise TypeError(f"cast: column {name!r}: {e}") from None
        out = self
        for name, column in casted.items():
            out = _ext.DataFrame.with_column(out, name, column)
        return _carry_marks(self, out, rewritten=casted)

    def duplicated(
        self,
        subset: str | Sequence[str] | None = None,
        keep: Literal["first", "last"] | bool = "first",
    ) -> Series:
        """Bool mask of the rows that repeat an earlier row (pandas
        ``DataFrame.duplicated``), compared on ``subset`` or every column:
        ``keep="first"`` leaves the first of equal rows unmarked, ``"last"``
        the last, and ``False`` marks every one of them. Nulls compare
        equal."""
        cols = list(self.columns) if subset is None else as_names(subset)
        frame = self[cols]
        if keep is False:
            return _ext.DataFrame.is_duplicated(frame._data_only())
        if keep == "last":
            back = list(range(frame.num_rows - 1, -1, -1))
            return frame.gather(back).duplicated(keep="first").take(back)
        if keep != "first":
            raise ValueError(f"duplicated: keep must be 'first', 'last' or False, not {keep!r}")
        return frame.groupby(cols, dropna=False, as_index=False).cumcount()["cumcount"] > 0

    @overload
    def groupby(
        self,
        by: str | Series | Sequence[str | Series],
        *,
        dropna: bool = True,
        sort: bool = True,
        as_index: bool = True,
    ) -> GroupBy: ...
    @overload
    def groupby(
        self,
        by: str | Series | Sequence[str | Series],
        agg: str | Agg,
        /,
        *aggs: str | Agg,
        dropna: bool = True,
        sort: bool = True,
        as_index: bool = True,
    ) -> DataFrame: ...
    def groupby(
        self,
        by: str | Series | Sequence[str | Series],
        *aggs: str | Agg,
        dropna: bool = True,
        sort: bool = True,
        as_index: bool = True,
    ) -> DataFrame | GroupBy:
        """The pandas ``groupby``: :meth:`group_by` with ``sort`` and
        ``as_index``. With ``sort`` (the pandas default) every aggregate result
        is ordered ascending by the key columns, nulls last; ``sort=False``
        keeps the engine's group order. With ``as_index`` (the pandas default)
        an aggregate result is indexed by the keys, as pandas does, even when
        this frame has no index; ``as_index=False`` keeps the keys as plain
        columns, as :meth:`group_by` always does. A float NaN key is missing like
        a null: left out with ``dropna`` (the default), and one group with the
        null keys without it, as pandas; :meth:`group_by` keeps NaN as its own
        group, as Polars."""
        given: list[str | Series] = [by] if isinstance(by, (str, Series)) else list(by)
        source = self
        hidden = [n for n in _ext.DataFrame.index_names(self) if n not in given]
        if hidden:
            # The index levels that are not keys are not value columns, as pandas.
            source = _bound(
                _ext.DataFrame.select(self, *[c for c in self._names() if c not in hidden])
            )
        source, given = _nan_keys(source, given)
        out = source.group_by(given, *aggs, dropna=dropna)
        if isinstance(out, DataFrame):
            keys = [
                k if isinstance(k, str) else "key" if len(given) == 1 else f"key{i}"
                for i, k in enumerate(given)
            ]
            if sort:
                out = out.sort_by_multi(keys)
            return out.set_index(keys) if as_index else out.reset_index()
        out._sort = sort
        out._as_index = as_index
        if hidden:
            out._origin = self
        return out

    def nlargest(self, n: int, columns: str) -> DataFrame:
        """The pandas ``nlargest``: the ``n`` rows with the largest ``columns``."""
        return self._top(n, columns, True)

    def nsmallest(self, n: int, columns: str) -> DataFrame:
        """The pandas ``nsmallest``: the ``n`` rows with the smallest ``columns``."""
        return self._top(n, columns, False)

    def _top(self, n: int, column: str, largest: bool) -> DataFrame:
        if _ext.DataFrame.index_names(self):
            return _bound(_ext.DataFrame.topk(self, column, n, largest))
        return self._taking(self[column]._arg_topk(n, largest))

    def pivot_table(
        self,
        values: str,
        index: str | Sequence[str],
        columns: str,
        aggfunc: PivotTableAgg = "first",
    ) -> DataFrame:
        """Long to wide with ``aggfunc`` over each (``index``, ``columns``)
        cell: one row for each combination of the ``index`` keys, in sorted
        order, and one column for each value of ``columns``. ``index`` may name
        several keys and ``aggfunc`` may be any group-by reduction, such as
        ``"median"``."""
        keys = as_names(index)
        if len(keys) == 1 and aggfunc in get_args(PivotAgg):
            return self.pivot(keys[0], columns, values, cast("PivotAgg", aggfunc))
        picked = self[keys + [columns, values]]
        cells: DataFrame = getattr(picked.groupby(keys + [columns], as_index=False), aggfunc)()
        ids = cells.groupby(keys, as_index=False).ngroup()["ngroup"]
        taken = [*keys, columns, values]
        row = free_name("__dftu_pivot_row__", taken)
        while True:
            # Only the engine knows how it names a pivot value, so a clash with
            # the row name shows as its error and the row takes another name.
            try:
                wide = cells.assign(**{row: ids})[[row, columns, values]].pivot(
                    row, columns, values, "first"
                )
                break
            except _ext.DFTUtilsValueError as e:
                if "clashes with the index column" not in str(e) or f"'{row}'" not in str(e):
                    raise
                taken.append(row)
                row = free_name(row, taken)
        refuse_label_clash(wide.columns[1:], keys)
        cells = cells.assign(**{row: ids})
        names = cells[[row] + keys].unique()
        out = names.merge(wide, on=row)._sort_values(keys)
        return out.drop(columns=[row])

    def to_dict(self) -> dict[str, list[Scalar | None]]:
        """Each shown column as a list; the index columns are not among them,
        as in pandas ``to_dict("list")``."""
        return {name: self[name].to_list() for name in self.columns}

    def __copy__(self) -> Self:
        return self.copy()

    def __deepcopy__(self, memo: object) -> Self:
        """The columns are immutable, so a deep copy is a shallow one."""
        return self.copy()

    def __reduce_ex__(
        self, protocol: SupportsIndex
    ) -> tuple[Callable[..., DataFrame], tuple[object, ...]]:
        """With protocol 5 or higher, a header and one ``pickle.PickleBuffer`` per
        column buffer, so a pickler with a ``buffer_callback`` sends the columns
        with no copy; below 5, the native frame bytes."""
        if operator.index(protocol) < 5:
            return (_dataframe_from_bytes, (_ext.DataFrame.to_bytes(self),))
        header, buffers = _ext._dataframe_to_buffers(self)
        return (_dataframe_from_buffers, (header, *[pickle.PickleBuffer(b) for b in buffers]))

    def apply(self, func: Expr | Callable[..., object], axis: int = 0) -> Series | DataFrame:
        """With a column expression: evaluate it against this frame and return
        the resulting :class:`~dftracer.utils.Series` (``df.apply(F.a / F.b)``
        equals ``(F.a / F.b).apply(df)``).

        With a callable, as pandas ``apply``: ``axis=0`` calls it once per
        column with that column's Series (results that are all Series come
        back as a frame under the same names; scalar results as a one-row
        frame, since there is no index to hold them in a Series); ``axis=1``
        calls it per row. The row form is engine-first: the function is
        traced once with a symbolic row whose fields are column expressions
        (``row["a"] + row.b``), and when that yields an expression the whole
        thing runs fused in the engine. Otherwise it runs in Python per row,
        with a warning naming why. See ``_apply``."""
        from ._apply import apply_rows

        if isinstance(func, Expr):
            return func.apply(self)
        if not callable(func):
            raise TypeError(
                "DataFrame.apply expects a column expression (col()/F./lit()) or a "
                f"callable, got {type(func).__name__}"
            )
        if axis == 1:
            return apply_rows(self, func, "DataFrame.apply(axis=1)")
        if axis != 0:
            raise ValueError("axis must be 0 (per column) or 1 (per row)")
        results = {name: func(_ext.DataFrame.__getitem__(self, name)) for name in self.columns}
        if all(isinstance(r, Series) for r in results.values()):
            out = self
            for name, r in results.items():
                out = out.with_column(name, cast(Series, r))
            return out.select(*self._names())
        if any(isinstance(r, Series) for r in results.values()):
            raise TypeError(
                "apply(): the callable must return a Series for every column, or for none"
            )
        return DataFrame({name: [r] for name, r in results.items()})

    def hash_partition(self, keys: str | list[str], n_parts: int) -> list[DataFrame]:
        """Hash-partition the rows into ``n_parts`` frames by
        :meth:`partition_id` (the shuffle primitive)."""
        return [DataFrame(p) for p in _ext.DataFrame.hash_partition(self, keys, n_parts)]

    def window(
        self,
        partition_by: Sequence[str] | None = None,
        order_by: Sequence[str] | None = None,
        specs: Sequence[WindowSpec] | None = None,
    ) -> DataFrame:
        """SQL window functions, PARTITION BY ``partition_by`` and ORDER BY
        ``order_by``.

        ``specs`` is a list of tuples, one per appended output column:

        - ``("row_number"|"rank"|"dense_rank", out)``
        - ``("lag"|"lead", value_col, offset, out)``
        - ``("running_sum"|"running_min"|"running_max"|"running_count"|"running_prod",
          value_col, out)`` (``running_prod`` keeps an int64 or uint64 column's
          type and wraps on overflow)
        - ``("delta", value_col, out)``
        - ``("rate", value_col, time_col, out[, counter])``
        - ``("sessionize", time_col, gap, out[, end_col[, span]])``: the
          1-based session of each row; a row starts a new session when its
          time is more than ``gap`` after the latest end of the session so
          far (``end_col``, else the time), or more than ``span`` after the
          session's first time; a null time is a null session
        - ``("frame_sum"|"frame_min"|"frame_max"|"frame_count"|"frame_mean",
          value_col, preceding, following, out[, min_periods[, mode]])`` (a bound
          of ``None`` is unbounded; the output is null while the frame holds
          fewer than ``min_periods`` present values; ``mode`` is ``"rows"``
          (default, bounds are row offsets) or ``"range"``, where the bounds
          are value deltas on the single numeric ``order_by`` column and peers
          are included)
        - ``("frame_var"|"frame_std"|"frame_count_distinct"|"frame_collect",
          value_col, preceding, following, out[, min_periods[, mode]])``: the
          sample variance and standard deviation (null below 2 values), the
          distinct count (0 for an empty frame) and the list of the frame's
          values in frame order (an empty list for an empty frame)
        - ``("frame_quantile", value_col, preceding, following, out,
          min_periods, mode, q)``: the exact quantile at level ``q`` in
          [0, 1] with linear interpolation
        - ``("frame_arg_max"|"frame_arg_min", value_col, preceding, following,
          out, min_periods, mode, by_col)``: the ``value_col`` value of the row
          with the largest (smallest) ``by_col`` in the frame, the earliest
          row on a tie (``by_col`` is numeric, string or bool)
        - ``("ntile", n, out)``
        - ``("first_value"|"last_value"|"fill_forward", value_col, out)``
          (``fill_forward`` is the nearest present value at or before the row)
        - ``("nth_value", value_col, k, out)``

        All input columns pass through, then one column per spec, in sorted
        (partition, order) row order."""
        norm = [norm_window_spec(s) for s in (specs or [])]
        return _bound(_ext.DataFrame.window(self, as_names(partition_by), as_names(order_by), norm))

    def gap_fill(
        self,
        partition_by: Sequence[str] | None,
        time: str,
        bucket: int,
        values: str | Sequence[str],
        mode: Literal["none", "locf", "linear"] = "none",
        start: int | None = None,
        end: int | None = None,
    ) -> DataFrame:
        """Materialize a regular time grid of width ``bucket``, PARTITION BY
        ``partition_by``, keyed on the integer ``time`` column.

        ``values`` (a name or list of names) are filled on generated rows per
        ``mode``: ``"none"`` leaves them null, ``"locf"`` carries the last real
        value forward, ``"linear"`` interpolates (emitting the value columns as
        double). ``start``/``end`` set an explicit grid range for every
        partition; pass both or neither."""
        if (start is None) != (end is None):
            raise ValueError("gap_fill: pass both start and end, or neither")
        return _ext.DataFrame.gap_fill(
            self,
            as_names(partition_by),
            time,
            int(bucket),
            as_names(values),
            mode,
            start,
            end,
        )

    def join(
        self,
        other: DataFrame,
        on: int | str | Sequence[str] | None = None,
        how: JoinHow | None = None,
        left_on: str | Sequence[str] | None = None,
        right_on: str | Sequence[str] | None = None,
        suffix: str | None = None,
        nulls_equal: bool = False,
        suffixes: Suffixes | None = None,
    ) -> DataFrame:
        """Hash join with ``other``; with no ``on``, ``left_on`` or ``right_on``
        and ``how`` not ``"cross"``, the pandas join on row labels (below).

        ``on`` names the key column(s) shared by both frames (a str, a list of
        names, or an int count of the leading columns); ``left_on`` /
        ``right_on`` name each side's keys instead when they differ. A null key
        never matches (the SQL rule), unless ``nulls_equal=True``: then a null
        key cell matches another null key cell (never a value), as pandas does;
        it is refused for ``"cross"``, ``"lookup"`` and ``"nest"``. ``how`` is ``"inner"``, ``"left"``, ``"right"``,
        ``"outer"`` (alias ``"full"``), ``"semi"``, ``"anti"``, ``"cross"``
        (no keys), ``"lookup"`` or ``"nest"``. Output is this frame's columns,
        then ``other``'s except a key sharing its left key's name; any other
        colliding name gets ``suffix``. Matched rows keep this frame's order;
        right / outer append the unmatched right rows. Semi / anti emit this
        frame's columns only.

        ``"lookup"`` keeps each row of this frame once and adds ``other``'s
        columns but its keys, from the matching row (null when none); rows of
        ``other`` sharing a key must hold equal values, and a column named
        like one of this frame's fills it, which must be null there.
        ``"nest"`` adds one list column named ``suffix`` holding every
        matching row of ``other`` as a struct. Both compare keys by value
        (``1 == 1.0``, ``"4" != 4``). See :meth:`merge` for the pandas
        argument order.

        With no key (and ``how`` ``"left"``, ``"right"``, ``"inner"``,
        ``"outer"`` or ``"full"``) this is the pandas join on the row index:
        the rows are matched on their labels (all levels of a MultiIndex; the
        row positions of a frame with no index) and ``how`` defaults to
        ``"left"``. The result keeps the joined index and its names. A column
        name on both sides needs ``suffixes=(left, right)``, which default to
        ``("", "")`` and so raise ``ValueError``; a ``None`` or empty side
        keeps its names. ``suffixes`` is only for this join and ``suffix`` only
        for a keyed one; the other is a ``TypeError``. A keyed join defaults to
        ``how="inner"``."""
        keyless = on is None and left_on is None and right_on is None
        if keyless and (how is None or how in LABEL_HOWS):
            if suffix is not None:
                raise TypeError(
                    "join: 'suffix' is for a keyed join; a join on row labels takes 'suffixes'"
                )
            if nulls_equal:
                raise TypeError("join: 'nulls_equal' is for a keyed join; row labels always match")
            return label_join(self, other, how or "left", suffixes or ("", ""))
        if suffixes is not None:
            raise TypeError("join: 'suffixes' is only for a join on row labels; use 'suffix'")
        how = how or "inner"
        suffix = "_right" if suffix is None else suffix
        if isinstance(on, bool):
            raise TypeError("join: 'on' must be a key name/list or an int count")
        if isinstance(on, int):
            names = list(self.column_names)
            if on < 1 or on > len(names):
                raise ValueError(
                    f"join: 'on' count {on} is out of range for a {len(names)}-column frame"
                )
            on = names[:on]
        return _ext.DataFrame.join(
            self,
            other,
            on=on,
            how=how,
            left_on=left_on,
            right_on=right_on,
            suffix=suffix,
            nulls_equal=nulls_equal,
        )

    def merge(
        self,
        right: DataFrame,
        how: JoinHow = "inner",
        on: str | Sequence[str] | None = None,
        left_on: str | Sequence[str] | None = None,
        right_on: str | Sequence[str] | None = None,
        suffixes: Suffixes = ("_x", "_y"),
        nulls_equal: bool = False,
        left_index: bool = False,
        right_index: bool = False,
    ) -> DataFrame:
        """pandas ``merge``: :meth:`join` with ``right`` first, then ``how``.
        With no key given, joins on the columns both frames share. A non-key
        column present on both sides is suffixed on BOTH sides with
        ``suffixes``, as pandas does. A null key does not match another null
        key unless ``nulls_equal=True``, which is the pandas rule.

        ``left_index`` / ``right_index`` use that frame's row labels as the
        key. Both: the join on row labels of :meth:`join`. One, with the other
        frame's ``right_on`` / ``left_on`` columns: the result takes the index
        of the frame whose columns are the key (null on the rows with no
        match), and a key column holds the key of whichever side has the row,
        as pandas. A combination pandas refuses is a ``ValueError``."""
        if left_index or right_index:
            if nulls_equal:
                raise TypeError(
                    "merge: 'nulls_equal' is for a keyed merge; row labels always match"
                )
            if on is not None and (left_index or right_index):
                raise ValueError(
                    'Can only pass argument "on" OR "left_index" and "right_index", '
                    "not a combination of both."
                )
            if left_index and left_on is not None:
                raise ValueError('Can only pass argument "left_on" OR "left_index" not both.')
            if right_index and right_on is not None:
                raise ValueError('Can only pass argument "right_on" OR "right_index" not both.')
            if left_index and right_index:
                check_how(how, "merge")
                return label_join(self, right, how, suffixes)
            if left_index:
                if right_on is None:
                    raise ValueError("Must pass right_on or right_index=True")
                return index_merge(self, right, how, None, as_names(right_on), suffixes)
            if left_on is None:
                raise ValueError("Must pass left_on or left_index=True")
            return index_merge(self, right, how, as_names(left_on), None, suffixes)
        if on is None and left_on is None and right_on is None:
            shared = [c for c in self._names() if c in right]
            if not shared:
                raise ValueError(
                    "merge(): no common columns to join on; pass on= or left_on=/right_on="
                )
            on = shared
        lkeys = as_names(on) if on is not None else as_names(left_on)
        rkeys = as_names(on) if on is not None else as_names(right_on)
        collide = [c for c in self._names() if c in right and c not in lkeys and c not in rkeys]
        left = self
        if collide:
            left = self.rename({c: c + (suffixes[0] or "") for c in collide})
            right = right.rename({c: c + (suffixes[1] or "") for c in collide})
        return left.join(
            right,
            on=on,
            how=how,
            left_on=left_on,
            right_on=right_on,
            suffix=suffixes[1] or "",
            nulls_equal=nulls_equal,
        )

    def compare_agg(self, variant: DataFrame, on: int | str | Sequence[str] = 1) -> DataFrame:
        """Compare two aggregation results: FULL-join on the shared leading key
        columns, then append ``delta_<m>``/``pct_<m>`` for each numeric
        ``l_``/``r_`` metric pair.

        ``on`` is an int count of the leading key columns both frames share, or
        the shared key column name(s). Output is [key columns, ``l_``/``r_`` per
        metric, ``delta_``/``pct_`` per metric]. Both frames must group and
        aggregate the same way."""
        if isinstance(on, bool):
            raise TypeError("compare_agg: 'on' must be a key name/list or an int count")
        if isinstance(on, int):
            names = list(self.column_names)
            if on < 1 or on > len(names):
                raise ValueError(
                    f"compare_agg: 'on' count {on} is out of range for a {len(names)}-column frame"
                )
            n_key = on
        else:
            keys = as_names(on)
            if not keys:
                raise ValueError("compare_agg: 'on' must name at least one key column")
            n_key = len(keys)
        return _bound(_ext.DataFrame.compare_agg(self, variant, n_key))

    def asof(
        self,
        other: DataFrame,
        on: str,
        by: str | Sequence[str] | None = None,
        direction: Literal["backward", "forward", "nearest"] = "backward",
        tolerance: float | None = None,
    ) -> DataFrame:
        """Temporal (as-of) join: match each row to the nearest ``other`` row by
        the time column ``on``, within optional equi-key partition ``by``.

        ``direction`` is ``"backward"`` (largest ts <= self.ts), ``"forward"``
        (smallest ts >= self.ts), or ``"nearest"``. ``tolerance`` (if given)
        bounds the allowed time distance. Output is all left columns then the
        right value columns; unmatched left rows get null right values."""
        return _bound(_ext.DataFrame.asof(self, other, on, as_names(by), direction, tolerance))

    def interval(
        self,
        other: DataFrame,
        point: str,
        lo: str,
        hi: str,
        by: str | Sequence[str] | None = None,
        outer: bool = False,
    ) -> DataFrame:
        """Point-in-range join: match each row (the ``point`` column) to every
        ``other`` row whose closed span ``[lo, hi]`` contains it, within optional
        equi-key partition ``by``.

        One output row per (left, matching right); ``outer=True`` also emits an
        unmatched left row once with null right values. Output is all left
        columns then the right value columns."""
        return _bound(
            _ext.DataFrame.interval(self, other, point, lo, hi, as_names(by), bool(outer))
        )

    def unnest(self, column: str, keep_empty: bool = False) -> DataFrame:
        """UNNEST / EXPLODE the list-typed ``column`` into one row per element,
        repeating every other column.

        ``column`` names a ``list<utf8>``, ``list<int64>``, or
        ``list<struct<...>>`` column; a ``list<struct>`` flattens its fields into
        columns (named by the struct fields). Other columns pass through by
        value. An empty or null list drops the row unless ``keep_empty=True``
        (then one row with the exploded column(s) null). See :meth:`explode` for
        the single-list variant that always keeps the row."""
        return _bound(_ext.DataFrame.unnest(self, column, bool(keep_empty)))

    def top_k(self, k: int, *, by: str | Sequence[str], reverse: bool = False) -> DataFrame:
        """The ``k`` rows with the largest ``by`` (the smallest with
        ``reverse=True``), best first; a null never ranks (polars ``top_k``).
        Several ``by`` columns rank lexicographically."""
        if isinstance(by, str):
            return _bound(_ext.DataFrame.topk(self, by, k, not reverse))
        cols = list(by)
        present = self[cols[0]].is_not_null()
        for c in cols[1:]:
            present = present & self[c].is_not_null()
        return self.filter(present).sort(cols, descending=not reverse).head(k)

    def bottom_k(self, k: int, *, by: str | Sequence[str], reverse: bool = False) -> DataFrame:
        """The ``k`` rows with the smallest ``by``, smallest first (polars
        ``bottom_k``): :meth:`top_k` with ``reverse`` flipped."""
        return self.top_k(k, by=by, reverse=not reverse)

    @_keeps_marks
    def sort_values(
        self,
        by: str | Sequence[str],
        ascending: bool | Sequence[bool] = True,
        na_position: Literal["first", "last"] = "last",
    ) -> DataFrame:
        """The pandas ``sort_values``: :meth:`sort` with ``ascending`` (a flag
        or one per column in ``by``) and ``na_position`` (nulls last by
        default, unlike :meth:`sort`). The rows keep their labels; a frame with
        no index is labelled by the positions, as pandas' index shows where
        each row came from."""
        names = [by] if isinstance(by, str) else list(by)
        flags = (
            [not ascending] * len(names)
            if isinstance(ascending, bool)
            else [not a for a in ascending]
        )
        columns = set(self._names())
        if (
            not _ext.DataFrame.index_names(self)
            and names
            and len(flags) == len(names)
            and na_position in ("first", "last")
            and all(n in columns for n in names)
        ):
            # A repeated key never breaks a tie its first use left.
            first_flag: dict[str, bool] = {}
            for n, f in zip(names, flags):
                first_flag.setdefault(n, f)
            try:
                order = self._row_order(
                    list(first_flag), list(first_flag.values()), na_position == "last"
                )
            except ValueError:
                # A key with no order: the labelled path words the error.
                order = None
            if order is not None:
                return self._taking(order)
        return self._selecting(lambda f: f._sort_values(by, ascending, na_position))

    def _sort_values(
        self,
        by: str | Sequence[str],
        ascending: bool | Sequence[bool] = True,
        na_position: Literal["first", "last"] = "last",
    ) -> DataFrame:
        if na_position not in ("first", "last"):
            raise ValueError("na_position must be 'first' or 'last'")
        if isinstance(ascending, bool):
            descending: bool | list[bool] = not ascending
        else:
            descending = [not a for a in ascending]
        return self.sort(by, descending=descending, nulls_last=na_position == "last")

    @_keeps_marks
    def sort(
        self,
        by: str | Sequence[str],
        *,
        descending: bool | Sequence[bool] = False,
        nulls_last: bool = False,
    ) -> DataFrame:
        """Order rows by one column (``by`` a name) or lexicographically by
        several (``by`` a list); ``descending`` is a flag or one per column.
        The rows whose key is null come first, or last with
        ``nulls_last=True`` (the polars keywords and default); a NaN sorts
        after every number and apart from the nulls."""
        names = [by] if isinstance(by, str) else list(by)
        flags = descending if isinstance(descending, bool) else list(descending)
        if len(names) == 1 and isinstance(flags, bool) and isinstance(nulls_last, bool):
            return _bound(_ext.DataFrame.sort_by(self, names[0], flags, nulls_last))
        return _bound(_ext.DataFrame.sort_by_multi(self, names, flags, nulls_last))

    def union(self, *others: DataFrame) -> DataFrame:
        """Vertically concatenate with ``others`` and drop duplicate rows (SQL
        UNION); use :meth:`concat` for UNION ALL (keep duplicates)."""
        return self.concat(*others).unique()

    # -- native engine ops (SIMD/relational kernels, wrapped from the C extension) --
    @_keeps_marks
    def filter(
        self,
        predicate: Series | Expr | None = None,
        *,
        items: Sequence[str] | None = None,
        like: str | None = None,
        regex: str | None = None,
    ) -> DataFrame:
        """Rows or columns. With ``predicate`` (a Bool Series, or a column expression
        evaluated against this frame): the rows where it is true. With the
        pandas keywords ``items`` / ``like`` / ``regex``: the columns whose
        name is listed / contains ``like`` / matches ``regex``."""
        keyed = [k for k in (items, like, regex) if k is not None]
        if len(keyed) > 1 or (keyed and predicate is not None):
            raise TypeError("filter() takes a row mask, or one of items= / like= / regex=")
        if items is not None:
            return _bound(
                _ext.DataFrame.select(
                    self, *[c for c in items if c in self], *_ext.DataFrame.index_names(self)
                )
            )
        if like is not None:
            return _bound(
                _ext.DataFrame.select(
                    self,
                    *[c for c in self.columns if like in c],
                    *_ext.DataFrame.index_names(self),
                )
            )
        if regex is not None:
            import re

            pat = re.compile(regex)
            return _bound(
                _ext.DataFrame.select(
                    self,
                    *[c for c in self.columns if pat.search(c)],
                    *_ext.DataFrame.index_names(self),
                )
            )
        if predicate is None:
            raise TypeError("filter() needs a row mask or one of items= / like= / regex=")
        if not isinstance(predicate, Series):
            predicate = predicate.apply(self)
        return _bound(_ext.DataFrame.filter(self, predicate))

    def select(self, *items: SelectItem) -> DataFrame:
        """Project to ``items``: column names, bare column expressions, or
        named expressions (``(col("a") * 2).alias("b")``), in that order; a
        set of aggregate expressions (``col("a").sum()``) gives the one-row
        frame ``group_by().agg(...)`` does, each unaliased aggregate of a
        column named after that column (the polars ``select``)."""
        from ._groupby import GroupBy

        if items and all(isinstance(i, Agg) for i in items):
            return GroupBy(self, []).agg(*select_aggs(items))
        pairs = resolve_selectors(items)

        def is_literal(expr: Expr | None) -> bool:
            return isinstance(expr, Lit) and (
                expr.value is None or isinstance(expr.value, (bool, int, float, str))
            )

        evaluated = {
            name: expr.apply(self)
            for name, expr in pairs
            if expr is not None and not is_literal(expr)
        }
        lengths = {len(c) for c in evaluated.values()}
        if any(expr is None for _, expr in pairs):
            lengths.add(len(self))
        if len(lengths) > 1:
            raise ValueError(f"select: the columns must have one length, got {sorted(lengths)}")
        rows = lengths.pop() if lengths else len(self)
        computed = {
            name: evaluated[name]
            if name in evaluated
            else self._constant_column(cast("Lit", expr).value, rows)
            for name, expr in pairs
            if expr is not None
        }
        if computed and len(computed) == len(pairs) and rows != len(self):
            out = DataFrame({})
            for name, column in computed.items():
                out = _bound(_ext.DataFrame.with_column(out, name, column))
            return out
        out = self
        for name, column in computed.items():
            out = out.assign(**{name: column})
        return _carry_marks(out, _ext.DataFrame.select(out, *[name for name, _ in pairs]))

    def rename(
        self,
        mapping: dict[str, str] | None = None,
        *,
        columns: dict[str, str] | None = None,
    ) -> DataFrame:
        """Rename columns by ``{old: new}`` (``columns=`` is the pandas spelling)."""
        if mapping is None:
            mapping = columns
        if mapping is None:
            raise TypeError("rename() needs a {old: new} mapping")
        out = _bound(_ext.DataFrame.rename(self, mapping))
        if marks := getattr(self, "_marks", None):
            out._marks = _moved_marks(marks, mapping)
        return out

    def with_column(self, name: str, col: Series | Expr) -> DataFrame:
        """Add or replace column ``name``. An ``Expr`` is evaluated on this
        frame and must give one value per row."""
        if isinstance(col, Expr):
            return self.assign(**{name: col})
        marks = getattr(self, "_marks", None)
        kind = _source_kind(marks, col) if marks else None
        return _carry_marks(
            self,
            _bound(_ext.DataFrame.with_column(self, name, col)),
            rewritten=(name,),
            kinds={name: kind} if kind else None,
        )

    def gather(self, indices: Series | Sequence[int]) -> DataFrame:
        """The rows at ``indices`` (a Series or a list; any order, repeats
        allowed); ``take`` is the pandas name. An index past the last row is an
        ``IndexError``. A negative index gives a null row, it does not count
        from the end as in pandas: the group transforms use that to leave a
        vacated row null. ``LazyFrame.gather`` refuses a negative index when
        it runs, because a plan has no null row to give a row that is not
        there."""
        return _bound(_ext.DataFrame.take(self, _row_indices(indices)))

    @_keeps_marks
    def head(self, n: int = 5) -> DataFrame:
        return _bound(_ext.DataFrame.head(self, n))

    @_keeps_marks
    def tail(self, n: int = 5) -> DataFrame:
        """The last ``n`` rows (all but the first ``-n`` for a negative ``n``).
        The rows keep their labels; a frame with no index is labelled by the
        positions it kept, as pandas."""
        out = _bound(_ext.DataFrame.tail(self, n if n >= 0 else max(len(self) + n, 0)))
        if _ext.DataFrame.index_names(self) or len(out) == len(self):
            return out
        first = default_name(0)
        kept = positions(len(out), len(self) - len(out))
        return _bound(
            _ext.DataFrame.with_index(_ext.DataFrame.with_column(out, first, kept), [first])
        )

    @_keeps_marks
    def take(self, indices: Sequence[int] | Series) -> DataFrame:
        """The pandas ``take``: :meth:`gather`. The rows keep their labels; a
        frame with no index is labelled by the positions taken."""
        if not _ext.DataFrame.index_names(self):
            rows = _row_indices(indices)
            order = Series.from_list(rows, DType.INT64) if isinstance(rows, list) else rows
            # A negative index is a null row, so its label is null too.
            if len(order) and (order >= 0).all():
                return self._taking(order)
            # `indices` may be a one-shot iterator that is now used up.
            return self._selecting(lambda f: f.gather(order))
        return self._selecting(lambda f: f.gather(indices))

    @_keeps_marks
    def reverse(self) -> DataFrame:
        return _bound(_ext.DataFrame.reverse(self))

    @_keeps_marks
    def drop_nulls(self) -> DataFrame:
        return _bound(_ext.DataFrame.drop_nulls(self))

    def fill_null(self, value: int | float) -> DataFrame:
        return _bound(_ext.DataFrame.fill_null(self, value))

    @_keeps_marks
    def unique(self, subset: str | Sequence[str] | None = None) -> DataFrame:
        """Distinct rows, keeping the first occurrence, keyed on every column
        (the index columns included) or on ``subset``. The pandas name is
        ``drop_duplicates``, which keys on the shown columns."""
        return _bound(_ext.DataFrame.unique(self, subset))

    def _shown_subset(self, subset: str | Sequence[str] | None, who: str) -> list[str] | None:
        """``subset`` as a list of shown columns: a name that is not in
        :attr:`columns` (an index column included) is a ``KeyError``, as in
        pandas. ``None`` stays ``None``."""
        if subset is None:
            return None
        names = as_names(subset)
        shown = set(self.columns)
        missing = [n for n in names if n not in shown]
        if missing:
            raise KeyError(f"{who}: no column named {missing[0]!r} in the columns")
        return names

    @_keeps_marks
    def drop_duplicates(self, subset: str | Sequence[str] | None = None) -> DataFrame:
        """The pandas ``drop_duplicates``: distinct rows keyed on ``subset`` or
        on :attr:`columns` (the index columns are not compared), keeping the
        first occurrence and the index with its row. A ``subset`` name that is
        not a shown column is a ``KeyError``, and an empty ``subset`` is a
        ``ValueError``, as in pandas."""
        names = self._shown_subset(subset, "drop_duplicates")
        if names is not None and not names:
            raise ValueError("drop_duplicates: subset names no column")
        if not _ext.DataFrame.index_names(self):
            # The kept positions are both the take and the index labels, so
            # no row index of the whole frame is built first.
            positions = _ext.DataFrame._unique_rows(self, names)
            if len(positions) == len(self):
                return _bound(_ext.DataFrame.share(self))
            return self._taking(positions)

        def run(f: DataFrame) -> DataFrame:
            keyed = f.columns if names is None and _ext.DataFrame.index_names(f) else names
            return _bound(_ext.DataFrame.unique(f, keyed))

        return self._selecting(run, True)

    @_keeps_marks
    def dropna(
        self,
        axis: int | Literal["index", "columns"] = 0,
        how: Literal["any", "all"] | None = None,
        thresh: int | None = None,
        subset: str | Sequence[str] | None = None,
    ) -> DataFrame:
        """The pandas ``dropna`` over :attr:`columns` (a null in an index column
        does not drop its row). A NaN in a float column counts as a null. ``axis=0``
        drops the rows with a null in
        ``subset`` (every shown column by default): ``how="any"`` (the default)
        a row with one null, ``"all"`` a row of only nulls, or ``thresh`` a row
        with fewer than ``thresh`` values. ``axis=1`` drops the columns with a
        null (``how="all"``: all null, ``thresh``: fewer than that many values),
        and takes no ``subset``, which would name row labels. ``how`` and
        ``thresh`` are exclusive (``TypeError``); a ``subset`` name that is not a
        shown column is a ``KeyError``."""
        if axis in (0, "index"):
            by_row = True
        elif axis in (1, "columns"):
            by_row = False
        else:
            raise ValueError(f"dropna: no axis named {axis!r}")
        if how is not None and thresh is not None:
            raise TypeError("dropna: you cannot set both the how and thresh arguments")
        if how not in (None, "any", "all"):
            raise ValueError(f"dropna: invalid how option: {how}")
        index = _ext.DataFrame.index_names(self)
        names = self._shown_subset(subset, "dropna")
        if not by_row:
            if names is not None:
                raise KeyError(
                    f"dropna: subset {names} with axis=1 names row labels, which a frame has none of"
                )
            rows = len(self)
            kept = []
            for name in self.columns:
                values = _present_count(self._col(name))
                keep = (
                    values >= thresh
                    if thresh is not None
                    else (values > 0 if how == "all" else values == rows)
                )
                if keep:
                    kept.append(name)
            return _bound(_ext.DataFrame.select(self, *kept, *index))
        if names is None:
            names = self.columns
            if not index and how is None and thresh is None:
                maybe_missing = [
                    c for c in names if self._col(c).null_count or self._col(c).dtype.is_float
                ]
                if not maybe_missing:
                    return _bound(_ext.DataFrame.share(self))
                mask = self._col(maybe_missing[0]).notna()
                for c in maybe_missing[1:]:
                    mask = mask & self._col(c).notna()
                if _keeps_every_row(mask, len(self)):
                    return _bound(_ext.DataFrame.share(self))
                return self._keep_rows(mask)
        if not names:
            return self
        counts: Series | None = None
        for name in names:
            present = self._col(name).notna().astype("int64")
            counts = present if counts is None else counts + present
        assert counts is not None
        if thresh is not None:
            mask = counts >= thresh
        elif how == "all":
            mask = counts >= 1
        else:
            mask = counts == len(names)
        if not index and _keeps_every_row(mask, len(self)):
            return _bound(_ext.DataFrame.share(self))
        return self._keep_rows(mask)

    def _keep_rows(self, mask: Series) -> DataFrame:
        """The rows where ``mask`` is true, under their row labels in one
        pass: the mask over the columns, then one gather of columns and
        positions. A frame with an index keeps it."""
        if _ext.DataFrame.index_names(self):
            return self.filter(mask)
        first = default_name(0)
        names = self._names()
        positions = _ext.DataFrame.with_row_index(
            _ext.DataFrame.select(self, names[0]), first
        )._col(first)
        body = _ext.DataFrame.with_column(self, first, positions)
        return _bound(_ext.DataFrame.with_index(body.filter(mask), [first]))

    @_keeps_marks
    def fillna(
        self,
        value: bool | int | float | str | Mapping[str, bool | int | float | str] | None = None,
        *,
        axis: int | Literal["index", "columns"] | None = None,
    ) -> DataFrame:
        """The pandas ``fillna``: the nulls of :attr:`columns`, and the NaNs of
        its float columns, become ``value``, a scalar or a ``{column: value}``
        mapping (a name that is not a shown
        column is ignored, as in pandas); the index columns are left as they
        are. A mapping with ``axis=1`` is refused (``NotImplementedError``, as
        pandas); a scalar fills the same cells for either axis."""
        if axis not in (None, 0, 1, "index", "columns"):
            raise ValueError(f"fillna: no axis named {axis!r}")
        if value is None:
            raise ValueError("fillna: must specify a fill value")
        names = _ext.DataFrame.index_names(self)
        if isinstance(value, Mapping):
            if axis in (1, "columns"):
                raise NotImplementedError("fillna: a mapping value with axis=1 is not supported")
            out: DataFrame = self
            shown = set(self.columns)
            for name, fill in value.items():
                if name in shown:
                    out = _bound(
                        _ext.DataFrame.with_column(out, name, self._col(name).fillna(fill))
                    )
            return _bound(_ext.DataFrame.share(out)) if out is self else out
        if not names:
            return _fill_missing(self, value)
        data = self._data_only()
        out = _fill_missing(data, value)
        for name in names:
            out = _ext.DataFrame.with_column(out, name, self._col(name))
        return _bound(_ext.DataFrame.with_index(out, names))

    def lazy(self) -> LazyFrame:
        """Start a deferred query over this batch. Ops are recorded and nothing
        runs until :meth:`LazyFrame.collect`."""
        out = _ext.DataFrame.lazy(self)
        out._st = (None, getattr(self, "_marks", None))
        return out

    @_keeps_marks
    def sort_by_multi(
        self,
        names: list[str],
        descending: bool | Sequence[bool] = False,
        nulls_last: bool | Sequence[bool] = True,
    ) -> DataFrame:
        """A single flag broadcasts to every key; a sequence maps one flag per
        name (size must be 1 or ``len(names)``). ``nulls_last`` places the
        nulls of each key."""
        return _bound(_ext.DataFrame.sort_by_multi(self, names, descending, nulls_last))

    @_keeps_marks
    def sample(self, n: int, seed: int = 0, *, random_state: int | None = None) -> DataFrame:
        """A deterministic ``n``-row sample (``random_state`` is the pandas
        spelling of ``seed``)."""
        if random_state is not None:
            seed = random_state
        if _ext.DataFrame.index_names(self):
            return self._selecting(lambda f: _bound(_ext.DataFrame.sample(f, n, seed)))
        label = free_name("__dftu_pos__", self.columns)
        numbered = _ext.DataFrame.with_row_index(self, label)
        rows = _ext.DataFrame.sample(_ext.DataFrame.select(numbered, label), n, seed)
        return self._taking(_ext.DataFrame.__getitem__(rows, label))

    def with_row_index(self, name: str = "index") -> DataFrame:
        return _bound(_ext.DataFrame.with_row_index(self, name))

    def describe(self) -> DataFrame:
        """The summary of every column; the index columns are not summarised,
        as pandas does not."""
        return _bound(_ext.DataFrame.describe(self._data_only()))

    def null_count(self) -> DataFrame:
        return _bound(_ext.DataFrame.null_count(self))

    def is_duplicated(self) -> Series:
        return _ext.DataFrame.is_duplicated(self)

    def is_unique(self) -> Series:
        return _ext.DataFrame.is_unique(self)

    @_keeps_marks
    def slice(self, offset: int, length: int) -> DataFrame:
        return _bound(_ext.DataFrame.slice(self, offset, length))

    @_keeps_marks
    def sort_by(self, name: str, descending: bool = False, nulls_last: bool = True) -> DataFrame:
        return _bound(_ext.DataFrame.sort_by(self, name, descending, nulls_last))

    @_keeps_marks
    def topk(self, name: str, k: int, largest: bool = True) -> DataFrame:
        return _bound(_ext.DataFrame.topk(self, name, k, largest))

    def concat(
        self, *others: DataFrame, how: Literal["vertical", "diagonal"] = "vertical"
    ) -> DataFrame:
        """Vertically concatenate with ``others`` (UNION ALL). ``how='vertical'``
        requires a shared schema; ``how='diagonal'`` unions columns, null-filling
        those absent from a part and promoting a mixed-numeric column to float."""
        parts = [self, *others]
        if any(_ext.DataFrame.index_names(p) for p in parts):
            parts = [p._labelled() for p in parts]
        return _joined_marks(
            [self, *others], _bound(_ext.DataFrame.concat(parts[0], *parts[1:], how=how))
        )

    def unpivot(
        self,
        id_vars: str | list[str] | None = None,
        value_vars: str | list[str] | None = None,
        *,
        index: str | list[str] | None = None,
        on: str | list[str] | None = None,
    ) -> DataFrame:
        """Wide to long: keep ``id_vars``, stack ``value_vars`` into a
        ``variable`` / ``value`` pair. ``index`` / ``on`` are the polars
        spellings of the same two arguments."""
        ids = id_vars if id_vars is not None else index
        vals = value_vars if value_vars is not None else on
        if vals is None:
            raise TypeError("unpivot() needs value_vars (polars: on=)")
        return _bound(_ext.DataFrame.unpivot(self, as_names(ids), as_names(vals)))

    def melt(
        self,
        id_vars: str | list[str] | None = None,
        value_vars: str | list[str] | None = None,
        *,
        index: str | list[str] | None = None,
        on: str | list[str] | None = None,
    ) -> DataFrame:
        return self.unpivot(id_vars, value_vars, index=index, on=on)

    def explode(self, column: str) -> DataFrame:
        return _bound(_ext.DataFrame.explode(self, column))

    def to_dummies(self, column: str) -> DataFrame:
        return _bound(_ext.DataFrame.to_dummies(self, column))

    def pivot(
        self,
        index: str,
        columns: str | None = None,
        values: str | None = None,
        agg: PivotAgg = "first",
        *,
        on: str | None = None,
        aggregate_function: PivotAgg | None = None,
        aggfunc: PivotAgg | None = None,
    ) -> DataFrame:
        """Long to wide (pandas argument names). ``on`` / ``aggregate_function``
        are the polars spellings of ``columns`` / ``agg``; ``aggfunc`` the
        pandas ``pivot_table`` one."""
        cols = columns if columns is not None else on
        if cols is None or values is None:
            raise TypeError("pivot() needs index, columns (polars: on=) and values")
        agg_name = aggregate_function or aggfunc or agg
        return _bound(_ext.DataFrame.pivot(self, index, cols, values, agg_name))

    def group_by_dynamic(
        self,
        time_col: str,
        every: int,
        period: int | None = None,
        aggs: Sequence[str | Agg | AggTuple | tuple[str, str, list[str]]] | None = None,
        origin: int | Literal["min"] | None = None,
    ) -> DataFrame:
        """Tumbling/sliding time-window aggregation. ``origin`` anchors the
        window grid at ``origin + k*every`` (default: the classic ts-floored
        grid); pass a window's begin, or ``"min"`` to align buckets to the
        minimum timestamp (the frame-native ``time_bucket("min")``)."""
        from ._lazyframe import dynamic_aggs

        return _bound(
            _ext.DataFrame.group_by_dynamic(
                self, time_col, every, period, dynamic_aggs(self, aggs), origin
            )
        )

    def eval(
        self,
        expr: str,
        *,
        local_dict: Mapping[str, EvalVariable] | None = None,
        global_dict: Mapping[str, EvalVariable] | None = None,
    ) -> Series | DataFrame | int | float | str | None:
        """Evaluate Python expressions over the columns (pandas ``eval``).
        ``df.eval("a / b")`` gives a Series; ``df.eval("m = a / b")`` gives a new
        frame with column ``m`` added or replaced. Several lines run in order, each
        seeing the columns the lines before it made; every line but the last is an
        assignment, and a last line that is an expression returns its value. A
        last line that an aggregate or ``math`` makes one value, such as
        ``a.sum() / a.count()``, returns that Python value, or None when the
        aggregate has none (NaN on a numpy column of ``from_pandas``). The
        text is parsed with ``ast`` and each line lowered by the same code as
        :meth:`apply`'s source tier into one column expression; it is never run as
        Python code.

        Supported (what that lowering supports): column names; number literals;
        ``+ - * /`` (a number may be on either side); ``//`` and ``%`` (integer
        columns give integers, as Python does); ``**`` with a column or a number
        on either side; unary ``- +`` (``-`` of a Bool is its logical not);
        ``< <= > >= == !=`` (chains too);
        ``and``, ``or``, ``not`` and the mask operators ``& | ~``; ``x if c else
        y``; ``in`` and ``not in`` a list of constants; ``x is None`` and ``x is
        not None``; ``abs``, ``min``, ``max``, ``int``, ``float``, ``round``
        (whole numbers) and ``len``; the one-argument ``math`` functions
        (``sqrt``, ``log1p``, ``sin``, ...), the ``math`` constants and any
        ``math`` function of constants (``math.log(8, 2)``); the aggregates
        ``sum``, ``mean``, ``median``, ``count``, ``min``, ``max``, ``prod``,
        ``nunique``, ``any``, ``all``, ``std``, ``var`` (``ddof``) and
        ``quantile`` (``q``), which skip nulls and NaN; the order methods
        ``rank`` (``method``, ``ascending``), ``cumsum``, ``cumprod``,
        ``cummax``, ``cummin``, ``diff`` and ``shift`` (``periods``); and the
        string methods ``lower``, ``upper``, ``strip``,
        ``lstrip``, ``rstrip``, ``startswith``, ``endswith`` and ``replace``
        with literal arguments; and the pandas methods ``fillna`` (a number, a
        column, or ``True`` or ``False`` on a Bool column), ``isna``,
        ``isnull``, ``notna``, ``notnull``, ``abs``, ``clip`` (``lower``,
        ``upper`` or both), ``round`` (``decimals``), ``where`` and ``mask``
        (with or without ``other``) and ``str.contains`` (``regex``, ``case``),
        with the keyword spellings pandas takes; any other keyword raises,
        naming it; ``isin`` with a list; ``str.split`` (a separator of one
        character or with no regex character) and ``str.rsplit``, each with
        ``n``, and ``.str[i]`` for one part, null past the end; ``True`` and ``False`` in a comparison (a Bool column, or 1 and 0
        against a number); and ``@name`` for a Python variable, a number, a
        string, a bool or a list (a NumPy array or a Series too), read from
        ``local_dict``, then ``global_dict``; each one not given is the caller's
        locals or globals, as pandas. An unknown ``@name`` raises ``NameError``.
        ``@f(...)`` calls a Python function, as pandas does: each argument is a
        constant, a variable or the Series of its text, and the result is a
        Series or a 1-D NumPy array of the frame's length, or a scalar.
        ``@mod.f(...)`` calls a function of a module, such as ``@np.sqrt(x)``.
        A bare ``f(...)`` or ``mod.f(...)`` of a function or a module in
        ``local_dict`` is the same call (pandas raises there), except that
        ``abs``, ``min``, ``max``, ``int``, ``float``, ``len``, ``round`` and
        ``math`` keep their engine forms where ``local_dict`` holds no other
        function of that name. A NumPy ufunc such as ``np.equal``
        runs on the exact values and gives null where an argument is null, as
        pandas (``x ** 0`` is 1 and ``True | NA`` is True there too, and a
        NaN result is null except from ``negative``, ``positive`` and
        ``absolute``). On a column, a ufunc takes only Bool, Int64, UInt64
        and Float64 columns and arrays with no NaN, Python Bools and real
        numbers, lists or tuples of one Python type with values below 2**63 in
        size in the arithmetic and compare ufuncs and nested NumPy ufuncs of a column, and raises where
        pandas and NumPy give different answers, such as ``bitwise_or`` of a Bool and a number,
        ``divide`` of a Bool column, ``floor_divide`` of whole numbers by a
        divisor column with a zero, a keyword argument, ``matmul`` or
        ``divmod``, or a list or array of another length than the frame.
        Another function gets the Series, where NumPy reads a null as NaN. ``1 in [1, 2]`` with a number on the left is a Bool constant
        inside a larger expression; a string constant ``in`` a constant raises,
        as pandas gives an answer that depends on the container. A compare of
        two number, Bool or string constants is a Bool constant inside a larger
        expression, but ``==``
        and ``!=`` of two string constants raise. ``+`` joins
        two text values. A condition that is a constant alone, such as ``1 ==
        1``, ``True`` or ``1 in [1, 2]``, is that Bool on every row of a frame
        with at least one column. A number
        ``in`` a column (pandas tests the index labels), an operator result such
        as ``(x + 1)`` ``in`` a string and ``isin`` of one value
        raise ``TypeError``. ``not`` and ``~`` of an integer are its bitwise
        not, as pandas reads them (``not 1`` is -2), and arithmetic on constants
        such as ``x * (2 + 3)`` folds with Python's rules.
        Every answer is the answer of pandas ``eval`` on the nullable dtypes
        ``Int64``, ``Float64``, ``boolean`` and ``string`` with python storage:
        a null propagates, except that a null text cell is unequal under ``==``
        and ``!=`` with a string; a text value against a value of another type
        is unequal and has no order; a compare with ``None``, a NaN or ``pd.NA``
        gives what pandas gives for each; a Bool against a number compares as 1
        and 0; ``"v" in s`` is ``s.isin(["v"])``; and a missing value in an
        ``isin`` or ``in`` list matches the null rows of a text column, and only
        ``pd.NA`` matches them on another column. An ``in`` list gives the
        answer of ``isin`` where pandas 3 gives another. A list value of another
        type than the column's matches nothing. ``&``, ``|`` and ``~`` combine
        and negate masks (comparisons), as ``and``, ``or`` and ``not`` do. Two
        answers differ. A test of a part of a split ``string`` column is null both
        when the part is missing and when the text is, where pandas has NaN and
        NA, so ``test | True`` is False on both rows and pandas gives True on the
        second. A number ``//`` or ``%`` an integer column, such as
        ``7 // y``, is ``Int64`` when no divisor is 0, as pandas gives for an
        integer column, and ``Float64`` with a null where a divisor is 0 on a
        frame made by ``from_dict``, where pandas gives inf or NA (a column from
        ``from_pandas`` with a numpy dtype gives inf and NaN as pandas does; on
        data with no 0 the two agree). On an integer column,
        ``fillna``, ``clip``, ``where`` and ``mask`` keep its type. When the
        column holds a null, as a pandas nullable column does, a value the type
        cannot hold (``x.fillna(0.5)``, ``u.fillna(-1)`` on a UInt64 column)
        raises pandas' error and message when it replaces a row, and a call
        that replaces no row keeps the column, as pandas does. With no null the
        column widens as a numpy one does in pandas, and only when the value
        replaces a row. An
        unknown column raises ``KeyError``; anything else raises
        ``DFTUtilsTranspileError`` naming the first unsupported construct
        (attribute access, ...)."""
        return self._eval_source(expr, local_dict, global_dict, predicate=False)

    def _eval_source(
        self,
        expr: str,
        local_dict: Mapping[str, Any] | None,
        global_dict: Mapping[str, Any] | None,
        *,
        predicate: bool,
    ) -> Series | DataFrame | int | float | str | None:
        """The body of :meth:`eval` and :meth:`query`, which call it directly: a
        dict not given is the locals or globals of their caller, read only when
        the text has an ``@``. With ``predicate`` the text must be one expression
        with a Bool result."""
        from ._transpile import bare_calls, eval_statements, has_at, resolve_at
        from .errors import DFTUtilsTranspileError

        # Only local_dict: a name from global_dict could lose to a caller local.
        expr = bare_calls(expr, local_dict or {}, self._names())
        if (local_dict is None or global_dict is None) and has_at(expr):
            caller = sys._getframe(2)
            local_dict = caller.f_locals if local_dict is None else local_dict
            global_dict = caller.f_globals if global_dict is None else global_dict
        text, variables, shown = resolve_at(expr, local_dict or {}, global_dict or {})
        originals = {
            name: (local_dict or {})[spelled[1:]]
            if spelled[1:] in (local_dict or {})
            else (global_dict or {})[spelled[1:]]
            for name, spelled in shown.items()
        }
        statements = eval_statements(text)
        if not statements:
            raise DFTUtilsTranspileError(f"{'query' if predicate else 'eval'} needs an expression")
        if predicate and len(statements) != 1:
            raise TypeError("query takes one expression, not several lines")
        frame = self
        null_cols: set[str] = set()

        na_cols, numpy_cols, str_cols = _pandas_columns(self)
        for i, line in enumerate(statements):
            if predicate and isinstance(ast.parse(line.strip()).body[0], ast.Assign):
                raise TypeError("query takes an expression, not an assignment")
            lifted, with_calls, names, lifted_shown = _lift_calls(
                frame, line, variables, shown, originals
            )
            made: list[str] = []
            reads: dict[str, bool] = {}
            value: list[int | float | str | None] = []
            target, column_expr, work = _lower_line(
                with_calls,
                lifted,
                names,
                lifted_shown,
                whole_line=True,
                null_made=made,
                null_cols=null_cols,
                na_cols=na_cols,
                numpy_cols=numpy_cols,
                str_cols=str_cols,
                value_reads=reads,
                one_value=None if predicate else value,
            )
            if target is not None:
                null_cols.discard(target)
                null_cols.update(made)
                # A column made from a nullable one holds an NA. The marks are
                # read before the line's own column replaces one of its name.
                # A part of a split text is a NaN for each kind of text.
                from_na = any(whole and c in na_cols for c, whole in reads.items())
                from_numpy = bool(reads) and all(
                    c in numpy_cols or (c in na_cols and not whole) for c, whole in reads.items()
                )
                from_str = bool(reads) and all(
                    whole and c in str_cols for c, whole in reads.items()
                )
                na_cols.discard(target)
                numpy_cols.discard(target)
                str_cols.discard(target)
                if from_na:
                    na_cols.add(target)
                elif from_numpy:
                    numpy_cols.add(target)
                    if from_str:
                        str_cols.add(target)
            if target is None:
                if i != len(statements) - 1:
                    raise DFTUtilsTranspileError("only the last line of eval can be an expression")
                if value:
                    return value[0]
                result = column_expr.apply(work)
                if predicate and result.dtype != DType.BOOL:
                    raise TypeError(f"query needs a Bool expression, got {result.dtype.name}")
                return result
            out = work.with_columns(**{target: column_expr})
            extra = (set(work._names()) - set(frame._names())) - {target}
            frame = out.select(*[c for c in out._names() if c not in extra]) if extra else out
        # The result is a new frame: the lines' kinds are the kinds a second eval reads.
        frame._marks = _kind_marks(frame, na_cols, numpy_cols, str_cols)
        return frame

    @overload
    def group_by(
        self,
        key: str | Series | Sequence[str | Series] | None = None,
        *,
        dropna: bool = True,
    ) -> GroupBy: ...
    @overload
    def group_by(
        self,
        key: str | Series | Sequence[str | Series] | None,
        agg: Agg | Literal["count"],
        /,
        *aggs: str | Agg,
        dropna: bool = True,
    ) -> DataFrame: ...
    # A leading string that names a column is another key, so only the
    # frame's columns decide whether a string-only call aggregates.
    @overload
    def group_by(
        self,
        key: str | Series | Sequence[str | Series] | None,
        agg: str,
        /,
        *aggs: str | Agg,
        dropna: bool = True,
    ) -> DataFrame | GroupBy: ...
    def group_by(
        self,
        key: str | Series | Sequence[str | Series] | None = None,
        *aggs: str | Agg,
        dropna: bool = True,
    ) -> DataFrame | GroupBy:
        """Group by one column name or several (a composite key), then either
        run inline legacy specs or return a lazy :class:`GroupBy` for
        ``.agg(...)``. With no key the whole frame is one group: ``.agg(...)``
        gives a one-row frame of any aggregates (``col("y").corr(col("x"))``
        included) and ``.sum()`` / ``.mean()`` / ... broadcast one. A row
        whose key is null is left out, as pandas; ``dropna=False`` keeps the
        null keys as their own group (polars), the key null in the result."""
        from ._groupby import GroupBy

        given: list[str | Series] = (
            [] if key is None else [key] if isinstance(key, (str, Series)) else list(key)
        )
        # Leading names that are columns are more keys, as Polars'
        # group_by("a", "b") and the native group_by read them.
        rest = list(aggs)
        while rest:
            first = rest[0]
            if not isinstance(first, str) or not _is_key_name(first, self):
                break
            given.append(first)
            rest.pop(0)
        aggs = tuple(rest)
        if not given:
            whole = GroupBy(self, [])
            return whole.agg(*aggs) if aggs else whole
        # A Series key (``df.groupby(df["ts"] // 1000)``) becomes a column
        # named ``key`` (``key<i>`` among several), as a computed expression
        # key is.
        source = self
        keys: list[str] = []
        for i, k in enumerate(given):
            if isinstance(k, Series):
                name = "key" if len(given) == 1 else f"key{i}"
                source = source.with_column(name, k)
                keys.append(name)
            elif k in self:
                keys.append(k)
            else:
                raise KeyError(f"group_by: no column named {k!r}")
        rows: Series | None = None
        total = len(source)
        if dropna:
            for k in keys:
                if source._col(k).null_count:
                    if rows is None:
                        rows = DataFrame.from_dict({"v": source._col(k)}).with_row_index("_i")["_i"]
                    present = source._col(k).is_not_null()
                    rows = rows.filter(present)
                    source = source.filter(present)
        # The native varargs form reads "count" or a name with ':' as a spec,
        # unless a spec tuple follows the keys.
        tuples = any(isinstance(a, tuple) and len(a) == 7 for a in aggs)
        if not aggs or not (tuples or all(_is_key_name(k, source) for k in keys)):
            # The Python object over this wrapper, so the index names carry.
            grouped = GroupBy(source, keys)
            grouped._rows = rows
            grouped._total = total
            return grouped.agg(*aggs) if aggs else grouped
        return _ext.DataFrame.group_by(source, *[k for k in keys], *[a for a in aggs])

    def reduce(self, agg: str) -> DataFrame:
        """One row: the engine aggregate named ``agg`` (``sum``, ``mean``,
        ``min``, ``max``, ``count_valid``, ``var``, ``std``, ``skew``,
        ``kurt``, ``sumsq``, ``first``, ``last``, ``prod``) over every
        eligible column, each under its own name. The grouped form is
        :meth:`group_by` ``(keys).reduce(agg)``. The index columns are not
        reduced, as pandas does not."""
        return _bound(_ext.DataFrame.reduce(self._data_only(), agg))

    def _data_only(self) -> DataFrame:
        """This frame without its index columns (itself when it has no index)."""
        if not _ext.DataFrame.index_names(self):
            return self
        return _bound(_ext.DataFrame.select(self, *self.columns))

    def agg(
        self, func: AggForm | None = None, axis: int | str = 0, **named: AggKeyword
    ) -> DataFrame | Series:
        """The pandas ``DataFrame.agg`` forms. ``axis=0`` reduces each column
        over the whole frame, one row: a name (``"sum"``), a list of names
        (flat ``<column>_<name>`` columns), a ``{column: name | [names]}``
        dict, ``out=("column", name)`` keywords, or aggregate expressions.
        ``axis=1`` reduces each row across its numeric columns into one
        Series: ``sum``, ``mean``, ``min``, ``max`` or ``count`` (nulls
        skipped, as pandas)."""
        if axis in (1, "columns"):
            if named or not isinstance(func, str):
                raise TypeError("agg(axis=1) takes one aggregate name")
            return self._reduce_rows(func)
        if axis not in (0, "index"):
            raise ValueError(f"agg: axis must be 0/'index' or 1/'columns', got {axis!r}")
        from ._groupby import GroupBy

        return GroupBy(self._data_only(), []).agg(*([] if func is None else [func]), **named)

    def _reduce_rows(self, func: str) -> Series:
        """One value per row across the numeric columns, nulls skipped: the
        pandas ``axis=1`` reductions, as engine column ops (fill, add, the
        select kernel) and no per-row Python."""
        cols: list[Series] = [_ext.DataFrame.__getitem__(self, name) for name in self.columns]
        cols = [c for c in cols if c.dtype.is_numeric]
        if not cols:
            raise ValueError("agg(axis=1): no numeric columns")
        if func == "count":
            acc: Series = cols[0].is_not_null().astype("int64")
            for c in cols[1:]:
                acc = acc + c.is_not_null().astype("int64")
            return acc
        if func in ("sum", "mean"):
            total: Series = cols[0].fill_null(0)
            for c in cols[1:]:
                total = total + c.fill_null(0)
            if func == "sum":
                return total
            return total.astype("float64") / self._reduce_rows("count").astype("float64")
        if func in ("min", "max"):
            if len({c.dtype for c in cols}) > 1:
                cols = [c.astype("float64") for c in cols]
            best: Series = cols[0]
            for c in cols[1:]:
                pair = DataFrame.from_dict({"a": best, "b": c})
                diff = col("a") - col("b")
                pick = (diff <= 0) if func == "min" else (diff >= 0)
                both = when(pick).then(col("a")).otherwise(col("b")).apply(pair)
                best = best.where(c.is_null(), both)
                best = c.where(best.is_null(), best)
            return best
        raise ValueError(
            f"agg({func!r}, axis=1): the per-row reductions are sum, mean, min, max and count"
        )

    # The pandas ``df.sum()`` family: one row, one aggregate per column.
    def sum(self) -> DataFrame:
        return self.reduce(agg="sum")

    def mean(self) -> DataFrame:
        return self.reduce(agg="mean")

    def min(self) -> DataFrame:
        return self.reduce(agg="min")

    def max(self) -> DataFrame:
        return self.reduce(agg="max")

    def count(self) -> DataFrame:
        return self.reduce(agg="count_valid")

    def var(self) -> DataFrame:
        return self.reduce(agg="var")

    def std(self) -> DataFrame:
        return self.reduce(agg="std")

    def skew(self) -> DataFrame:
        """The pandas unbiased skewness of every column, one row (see :meth:`Series.skew`)."""
        return self.reduce("skew_unbiased")

    def kurt(self) -> DataFrame:
        """The pandas unbiased excess kurtosis of every column, one row."""
        return self.reduce("kurt_unbiased")

    # BEGIN GENERATED aliases from _aliases.py by scripts/gen_pyi.py
    if TYPE_CHECKING:
        aggregate = agg
        astype = cast
        divide = FramePandasMixin.div
        truediv = FramePandasMixin.div
        multiply = FramePandasMixin.mul
        subtract = FramePandasMixin.sub
        product = FramePandasMixin.prod
        rtruediv = FramePandasMixin.rdiv
        map = FramePandasMixin.applymap
        isnull = FramePandasMixin.isna
        notnull = FramePandasMixin.notna
        backfill = FramePandasMixin.bfill
        pad = FramePandasMixin.ffill
        limit = head
        clone = FramePandasMixin.copy
        select_seq = select
        with_columns_seq = with_columns
        pass
    # END GENERATED aliases


def _frame_of(columns: Sequence[tuple[str, object]], read: Callable[[Any], Series]) -> DataFrame:
    """A frame of ``read(value)`` for each ``(name, value)``."""
    return DataFrame(
        _ext._dataframe_from_columns([n for n, _ in columns], [read(v) for _, v in columns])
    )


def _native_columns(
    mapping: Mapping[str, object],
) -> tuple[list[str], list[Series]] | None:
    """The names and native columns of a mapping whose values are all Series,
    lists of scalars, NumPy arrays or pandas and polars Series that import
    without Arrow; None otherwise."""
    from ._series_index import pandas_labels, with_levels

    names: list[str] = []
    cols: list[Series] = []
    # The columns of one pandas frame share its index; import its labels once.
    labels_of: dict[int, tuple[object, tuple[list[str], list[Series]] | None]] = {}
    for name, value in mapping.items():
        if isinstance(value, Series):
            cols.append(value)
        elif isinstance(value, (list, tuple, range)):
            try:
                cols.append(Series.from_list(list(value)))
            except TypeError:
                return None
        elif type(value).__module__.startswith("pandas") and type(value).__name__ == "Series":
            pandas_series = cast(Any, value)
            try:
                col = Series._from_pandas_values(pandas_series)
            except TypeError:
                return None
            index = pandas_series.index
            seen = labels_of.get(id(index))
            if seen is None or seen[0] is not index:
                seen = (index, pandas_labels(pandas_series))
                labels_of[id(index)] = seen
            if seen[1] is not None:
                col = with_levels(col, *seen[1])
            cols.append(col)
        elif _is_flat_pandas_index(value):
            # an Index gives values, not row labels, as in the pandas constructor
            try:
                cols.append(
                    Series.from_pandas(
                        sys.modules["pandas"].Series(cast(Any, value).array, copy=False)
                    )
                )
            except TypeError:
                return None
        elif type(value).__module__.startswith("polars") and type(value).__name__ == "Series":
            try:
                cols.append(Series.from_polars(cast(Any, value)))
            except TypeError:
                return None
        elif type(value).__module__ == "numpy" and type(value).__name__ == "ndarray":
            try:
                cols.append(Series.from_numpy(cast(Any, value)))
            except (TypeError, BufferError, RuntimeError, ImportError):
                return None
        elif hasattr(value, "__arrow_c_array__") or hasattr(value, "__arrow_c_stream__"):
            cols.append(Series.from_arrow(cast(Any, value)))
        elif _is_pandas_array(value):
            try:
                pd = sys.modules["pandas"]
                cols.append(Series.from_pandas(pd.Series(cast(Any, value), copy=False)))
            except TypeError:
                return None
        else:
            return None
        names.append(name)
    return names, cols


def _is_pandas_array(value: object) -> bool:
    pd = sys.modules.get("pandas")
    return pd is not None and isinstance(value, (pd.Categorical, pd.api.extensions.ExtensionArray))


def _is_flat_pandas_index(value: object) -> bool:
    pd = sys.modules.get("pandas")
    return pd is not None and isinstance(value, pd.Index) and not isinstance(value, pd.MultiIndex)


def _with_series_labels(names: list[str], cols: list[Series]) -> DataFrame:
    """The frame of ``cols`` under the row labels of the labelled Series among
    them, as the pandas constructor does: one labelled Series, or several with
    equal labels, give those labels; several with different labels are aligned
    on the union of their labels (:meth:`Series.align`, an integer column that
    misses a row becomes Float64). A column with no labels is positional, so it
    needs labels equal to the others'; next to Series with different labels it
    is a ``ValueError``. Frames of columns with no labels carry none."""
    from . import _series_index as si

    labelled = [i for i, c in enumerate(cols) if si.names_of(c)]
    if not labelled:
        return DataFrame(_ext._dataframe_from_columns(names, cols))
    first = cols[labelled[0]]
    level_names = si.names_of(first)
    same = all(
        si.names_of(cols[i]) == level_names
        and len(cols[i]) == len(first)
        and all(a.equals(b) for a, b in zip(si.levels_of(cols[i]), si.levels_of(first)))
        for i in labelled[1:]
    )
    if same and len(labelled) < len(cols) and any(len(c) != len(first) for c in cols):
        raise ValueError("all columns must have the same length")
    if not same:
        if len(labelled) < len(cols):
            raise ValueError(
                "cannot align Series with different labels next to a column with no labels; "
                "give it labels with set_axis or reset_index them first"
            )
        union = first
        for i in labelled[1:]:
            union = union.align(cols[i])[0]
        cols = [c.reindex_like(union) for c in cols]
        first = cols[0]
        level_names = si.names_of(first)
    # a column that shares its name with a level keeps the name; the level
    # becomes an unnamed (hidden) one
    level_names = [si.default_name(i) if n in names else n for i, n in enumerate(level_names)]
    levels = si.levels_of(first)
    plain = [si.drop_levels(c) for c in cols]
    frame = _ext._dataframe_from_columns([*names, *level_names], [*plain, *levels])
    return _bound(_ext.DataFrame.with_index(DataFrame(frame), level_names))


def _dataframe_from_bytes(data: bytes) -> DataFrame:
    """The DataFrame a pickle holds (``DataFrame.to_bytes`` of the native frame format)."""
    return DataFrame(_ext._dataframe_from_bytes(data))


def _dataframe_from_buffers(header: bytes, *buffers: Buffer) -> DataFrame:
    """The DataFrame a protocol 5 pickle holds; its columns read ``buffers`` in place."""
    return DataFrame(_ext._dataframe_from_buffers(header, buffers))


def _dataframe_from_arrow(table: pa.Table, rechunk: bool = True) -> DataFrame:
    """Import a pyarrow Table into a native DataFrame wrapper, with the row
    index its schema metadata names: ``dftracer.utils.index``, else the
    ``index_columns`` of its pandas metadata (a default ``RangeIndex``, ``0 .. n-1``
    with step 1 and no name, is none; another range becomes an index column of
    its values)."""
    frame = DataFrame(_arrow_native("_dataframe_from_arrow")(table, rechunk))
    # a stream provider other than a pyarrow Table may have no schema object
    metadata = getattr(getattr(table, "schema", None), "metadata", None)
    names = _arrow_index_names(metadata, frame)
    if not names:
        return _range_index(metadata, frame)
    try:
        return _bound(_ext.DataFrame.with_index(frame, names))
    except ValueError:
        return frame


def _range_index(metadata: Mapping[bytes, bytes] | None, frame: DataFrame) -> DataFrame:
    """``frame`` indexed by the range its pandas metadata stores in place of a
    column (``{"kind": "range", ...}``), unless it is the default ``0 .. n-1``
    with no name."""
    if not metadata or b"dftracer.utils.index" in metadata:
        return frame
    import json

    listed = json.loads(metadata[b"pandas"]).get("index_columns") if b"pandas" in metadata else None
    if not isinstance(listed, list) or len(listed) != 1 or not isinstance(listed[0], dict):
        return frame
    spec = listed[0]
    start, step = spec.get("start"), spec.get("step")
    if spec.get("kind") != "range" or not isinstance(start, int) or not isinstance(step, int):
        return frame
    name = spec.get("name")
    if (start == 0 and step == 1 and name is None) or step == 0:
        return frame
    name = default_name(0) if name is None else str(name)
    if name in frame._names():
        return frame
    from ._series_index import positions

    labels = positions(len(frame)) * step + start
    framed = _ext.DataFrame.with_column(frame, name, labels)
    return _bound(_ext.DataFrame.with_index(framed, [name]))


def _arrow_index_names(metadata: Mapping[bytes, bytes] | None, frame: DataFrame) -> list[str]:
    """The index column names a pyarrow schema metadata carries that are
    columns of ``frame``, without repeats."""
    if not metadata:
        return []
    import json

    listed: object = None
    if b"dftracer.utils.index" in metadata:
        listed = json.loads(metadata[b"dftracer.utils.index"])
    elif b"pandas" in metadata:
        listed = json.loads(metadata[b"pandas"]).get("index_columns")
    names: list[str] = []
    for name in listed if isinstance(listed, list) else ():
        if isinstance(name, str) and name in frame and name not in names:
            names.append(name)
    return names


_install_aliases("DataFrame", DataFrame)
_ext._bind_types(DataFrame=DataFrame)
