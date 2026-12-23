# SPDX-License-Identifier: MIT
"""The one way a plan step that waits keeps an argument.

A step on a plan that holds columns its data names (after a pivot, to_dummies
or describe) runs when the plan runs. Until then it keeps what it was given,
so what it keeps must be its own: the caller changing an argument later must
not change the step, and no argument may keep the plan alive.
:func:`owned` is the only function that makes such a copy."""

from __future__ import annotations

import builtins
import datetime
import sys
from typing import Any, cast

from . import _expr
from . import dftracer_utils_ext as _ext
from ._apply import Row
from ._enums import DType
from ._expr import Expr, col
from ._series import Series
from ._series_index import drop_levels, levels_of, names_of, with_levels


def _ids(*kinds: type) -> frozenset[int]:
    return frozenset(id(k) for k in kinds)


# Kinds are compared by identity, so no hook of a user's class (its metaclass
# ``__hash__`` or ``__eq__`` included) runs while a value is checked.
_LEAVES = _ids(
    str, int, float, bool, type(None), bytes, range, datetime.date, datetime.timedelta, DType
)
_SLOTTED = _ids(_expr.ColumnOp, _expr.Named)
_NODES = _ids(
    _expr.ColumnOp,
    _expr.Agg,
    _expr.Named,
    *(v for v in vars(_expr).values() if isinstance(v, type) and issubclass(v, Expr)),
)
_class_name = vars(type)["__name__"].__get__
_row_values = vars(Row)["_values"].__get__
# Arrays of a fixed width, whose dtype is rebuilt from its string. An object
# array (and a NumPy 2 ``StringDType`` one, which has no such string) is
# copied by element.
_ARRAY_KINDS = frozenset("biufcmMSU")


def _name_of(kind: type) -> str:
    """The name of a class, read without a hook of the class: a class made with a
    name that is a str subclass has the hooks of that subclass."""
    name = _class_name(kind)
    return name if type(name) is str else "a class with a name that is not a str"


def _unplain(label: str, form: str) -> TypeError:
    return TypeError(
        f"{label}: a step on a plan that waits for its data takes plain values only "
        "(str, int, float, bool, None, bytes, a date or time, a slice, list or tuple of "
        "them, a set, a frozenset, a dict keyed by str, an Expr, a NumPy array, a Series, "
        "a frame, a Row, or a plan for asof, interval and compare_agg), "
        f"not {form}; pass a plain value, collect the plan first, or use the eager frame"
    )


def owned(label: str, value: object, plans: bool = False) -> Any:  # noqa: ANN401
    """``value`` as a step on a waiting plan keeps it: built only of exact
    builtin values and copies in memory of its own, so a later change by the
    caller is never read and nothing the caller holds is held by the step.

    The walk reads ``type(value)`` and nothing else before it knows the kind, so
    no hook of the value runs (``__class__``, ``__hash__``, ``__eq__``,
    ``__iter__``, ``__str__``, ``__int__``, ``__index__``). The kinds:

    - an exact str, int, float, bool, None, bytes, range, date, timedelta,
      Decimal, a time zone of exact parts or a ``DType``, which are immutable;
    - a list, tuple, slice, dict (keyed by exact str) or Row of them;
    - a set or frozenset of them that iterates in the order ``value`` does;
    - an Expr tree rebuilt from owned parts, and a ``BoundColumn`` as its name;
    - a pandas ``NamedAgg`` (its column, function and extra arguments owned);
    - a Series or frame whose values and index levels are in new buffers;
    - a NumPy array copied with no dtype metadata;
    - with ``plans``, a LazyFrame (a snapshot) or a trace viewer (its plan).

    Any other value is a ``TypeError``: the step would have to guess what it
    means."""
    kind = type(value)
    if id(kind) in _LEAVES:
        return value
    if kind is list:
        return [owned(label, item, plans) for item in cast("list[object]", value)]
    if kind is tuple:
        parts = cast("tuple[object, ...]", value)
        items_kept = tuple(owned(label, item, plans) for item in parts)
        return value if all(a is b for a, b in zip(items_kept, parts)) else items_kept
    if kind is builtins.slice:
        bounds = cast("builtins.slice", value)
        return builtins.slice(
            owned(label, bounds.start, plans),
            owned(label, bounds.stop, plans),
            owned(label, bounds.step, plans),
        )
    if kind is dict or kind is Row:
        items = value if kind is dict else _row_values(value)
        if type(items) is not dict:
            raise _unplain(label, f"a {_name_of(kind)} that does not hold a dict")
        for name in items:
            if type(name) is not str:
                raise _unplain(
                    label, f"a {_name_of(kind)} with a key of type {_name_of(type(name))}"
                )
        copied = {name: owned(label, v, plans) for name, v in items.items()}
        return copied if kind is dict else Row(cast("dict[str, object]", copied))
    if kind is set or kind is frozenset:
        # A copy of a set that had items deleted can iterate in another order,
        # and a read of it takes that order. Keep the set itself where its
        # items need no copy, else rebuild it and refuse it if the order differs.
        items = list(cast("set[object]", value))
        kept = [owned(label, item, plans) for item in items]
        if all(a is b for a, b in zip(items, kept)):
            if kind is frozenset:
                return value
            same = cast("set[object]", value).copy()
            if list(same) == kept:
                return same
        rebuilt = set(kept) if kind is set else frozenset(kept)
        if list(rebuilt) != kept:
            raise _unplain(label, f"a {_name_of(kind)} whose order a copy cannot keep")
        return rebuilt
    if kind is datetime.datetime or kind is datetime.time:
        zone = cast("datetime.datetime | datetime.time", value).tzinfo
        if zone is None:
            return value
        if type(zone) is datetime.timezone:
            offset, name = zone.utcoffset(None), zone.tzname(None)
            if type(offset) is datetime.timedelta and type(name) is str:
                return value
            raise _unplain(label, f"a {_name_of(kind)} with a time zone of inexact parts")
        raise _unplain(label, f"a {_name_of(kind)} with a time zone of type {_name_of(type(zone))}")
    if kind is Series:
        series = cast("Series", value)
        names = names_of(series)
        base = drop_levels(series) if names else series
        copy = base.where(base.is_null().is_not_null(), base)
        if names:
            levels = [owned(label, level) for level in levels_of(series)]
            copy = with_levels(copy, names, levels)
        return copy
    if id(kind) in _NODES:
        node = object.__new__(kind)
        if id(kind) in _SLOTTED:
            for slot in cast("tuple[str, ...]", vars(kind)["__slots__"]):
                setattr(node, slot, owned(label, getattr(value, slot), plans))
            return node
        parts_of = node.__dict__
        for name, part in vars(value).items():
            if type(name) is not str:
                raise _unplain(
                    label, f"an expression with an attribute named by a {_name_of(type(name))}"
                )
            # The native handle of a UDF keeps its plugin loaded.
            parts_of[name] = (
                part if name == "handle" and kind is _expr._Udf else owned(label, part, plans)
            )
        return node
    from ._dataframe import DataFrame

    if kind is DataFrame:
        from ._dataframe import _carry_marks

        # Joined to itself, every column of the result is a new one, by
        # position: a name can repeat. A frame is not copied by itself (a
        # one-row frame is reversed to the same columns).
        frame = cast("DataFrame", value)
        return _carry_marks(frame, frame.concat(frame).head(frame.num_rows))
    from ._lazyframe import BoundColumn, LazyFrame

    if kind is BoundColumn:
        name = cast("BoundColumn", value).name
        if type(name) is not str:
            raise _unplain(label, f"a column of a plan named by a {_name_of(type(name))}")
        return col(name)
    numpy = sys.modules.get("numpy")
    if numpy is not None and kind is numpy.ndarray:
        array = cast("Any", value)
        dtype = array.dtype
        if dtype.kind in _ARRAY_KINDS and dtype.fields is None and dtype.subdtype is None:
            fixed = numpy.empty(array.shape, dtype=numpy.dtype(dtype.str))
            fixed[...] = array
            return fixed
        if dtype.kind != "O" and dtype.kind != "T":
            raise _unplain(label, f"a NumPy array of dtype kind '{dtype.kind}'")
        boxed = numpy.empty(array.shape, dtype=object)
        for at in numpy.ndindex(array.shape):
            boxed[at] = owned(label, array[at], plans)
        return boxed
    decimal = sys.modules.get("decimal")
    if decimal is not None and kind is decimal.Decimal:
        return value
    if plans and kind is LazyFrame:
        plan = cast("LazyFrame", value)
        return plan._new(_ext.LazyFrame.share(plan))
    if plans:
        from .trace._viewer import TraceViewer

        if kind is TraceViewer:
            return TraceViewer.lazy(cast("TraceViewer", value))
    pandas = sys.modules.get("pandas")
    if pandas is not None and kind is getattr(pandas, "NamedAgg", None):
        # A tuple of two in pandas 2, a dataclass in pandas 3.
        named_agg = cast("Any", kind)
        if issubclass(kind, tuple):
            pair = cast("tuple[object, object]", value)
            return named_agg(
                owned(label, tuple.__getitem__(pair, 0), plans),
                owned(label, tuple.__getitem__(pair, 1), plans),
            )
        fields = vars(value)
        return named_agg(
            owned(label, fields["column"], plans),
            owned(label, fields["aggfunc"], plans),
            *owned(label, fields["args"], plans),
            **owned(label, fields["kwargs"], plans),
        )
    raise _unplain(label, f"a {_name_of(kind)}")
