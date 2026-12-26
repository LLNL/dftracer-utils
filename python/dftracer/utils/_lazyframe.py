# SPDX-License-Identifier: MIT
"""The ``LazyFrame`` Python wrapper: a deferred query over a native batch.

``LazyFrame`` subclasses the native ``LazyFrame``. Builder methods record ops
and return a new ``LazyFrame``; nothing runs until :meth:`collect`, which
materializes a :class:`~dftracer.utils.DataFrame`. Start one with
``df.lazy()`` or ``lazy(df)``. A ``filter``/``with_column`` expression is a
:class:`~dftracer.utils.Expr` (``col("dur") > 100``); its column
references resolve by position against the frame's schema at that point, so a
step that reads columns by name after a data-dependent op (``pivot`` /
``to_dummies`` / ``describe``, whose schema is known only after running)
waits: it is made from the frame the plan collects to, once the plan runs, and
a column that frame lacks is an error then.
"""

from __future__ import annotations

import copy
import functools
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Generic,
    Iterable,
    Iterator,
    Literal,
    Mapping,
    Sequence,
    TypeVar,
    Union,
    cast,
    overload,
)

from . import dftracer_utils_ext as _ext
from ._agg import (
    NUNIQUE_OP,
    PANDAS_AGG_NAMES,
    AggForm,
    AggKeyword,
    AggTuple,
    Computed,
    UdafAgg,
    agg_tuple,
    check_unique_outputs,
    computed_order,
    flatten_agg_specs,
    free_name,
    free_names,
    has_agg_leaf,
    lower_computed,
    select_aggs,
    split_aggs,
    to_agg,
)
from ._aliases import install as _install_aliases
from ._dataframe import (
    DataFrame,
    JoinHow,
    WindowSpec,
    _agreed_marks,
    _moved_marks,
    as_names,
    single_index,
)
from ._enums import CAST_DTYPES, rule_to_units
from ._expr import (
    Agg,
    AggLeaf,
    Col,
    Expr,
    Lit,
    Named,
    SelectItem,
    as_expr,
    col,
    collect_columns,
    emit_ast,
    has_column_op,
    resolve_selectors,
)
from ._expr_ops import lower_column_ops
from ._group_transforms import GroupTransforms
from ._groupby import (
    GroupKey,
    GroupResample,
    GroupRolling,
    group_quantile,
    refuse_value_key,
    trace_group,
)
from ._owned import owned
from ._series import Series
from ._series_index import default_name, shown_name
from ._sink_verbs import SinkVerbs
from ._window_spec import norm_window_spec
from .runtime import TaskHandle

if TYPE_CHECKING:
    from typing_extensions import Concatenate, ParamSpec

    from ._enums import DType
    from ._loc import LazyILoc, LazyLoc, Resampler
    from .runtime import Runtime
    from .trace._viewer import TraceViewer

    _P = ParamSpec("_P")
    _R = TypeVar("_R")

Value = Union[int, float]


def _col_is_not_null(name: str) -> Expr:
    return col(name).is_not_null()


_CastName = Literal["int64", "uint64", "float64", "bool", "string", "binary"]
_CAST_NAMES: tuple[_CastName, ...] = tuple(cast(_CastName, name) for name in CAST_DTYPES)


def _cast_name(dtype: str | DType) -> _CastName:
    by_type: dict[DType, _CastName] = {CAST_DTYPES[name]: name for name in _CAST_NAMES}
    if isinstance(dtype, str):
        for name in _CAST_NAMES:
            if name == dtype:
                return name
    elif dtype in by_type:
        return by_type[dtype]
    raise TypeError(f"cast: a plan casts to {list(_CAST_NAMES)}, not {dtype!r}")


def _as_plan(other: object) -> LazyFrame:
    """``other`` as a plan: a trace viewer joins and concatenates by its plan."""
    if isinstance(other, _ext.TraceViewer):
        return other.lazy()
    if isinstance(other, LazyFrame):
        return other
    raise TypeError(f"expected a LazyFrame, got {type(other).__name__}")


def _inside(outer: LazyFrame, plan: LazyFrame) -> LazyFrame:
    """``plan`` as an operand of ``outer``: the first look at the columns of a
    trace can scan it whole, so it keeps to the memory budget of ``outer``."""
    return plan._new(_ext.LazyFrame._reads_within(plan, outer))


_NO_STATE: tuple[None, None] = (None, None)
_plan_waits = _ext.LazyFrame.holds_packed_columns
_has_undeclared = _ext.LazyFrame.has_undeclared_columns
_plan_untyped = _ext.LazyFrame.holds_untyped_columns


def _types_wait(plan: LazyFrame) -> bool:
    """Whether a step that picks columns by type waits for the data of ``plan``:
    some column is named by the data, or listed without its type."""
    return _plan_waits(plan) or _plan_untyped(plan)


def _after_input(
    label: str, plans: bool = False, typed: bool = False
) -> Callable[[Callable[..., LazyFrame]], Callable[..., LazyFrame]]:
    """A plan step that reads its input's columns by name. When some columns of
    the plan are named by its data (after a pivot, to_dummies or describe),
    the step runs on the frame the plan collects to, once it runs: it is made
    then, from the names that frame has, and from the arguments as they were
    when the step was added. With ``plans``, a plan argument that waits does
    the same. With ``typed``, so does a plan that lists a column without its
    type, as the step picks columns by type."""
    waits = _types_wait if typed else _plan_waits

    def decorate(step: Callable[..., LazyFrame]) -> Callable[..., LazyFrame]:
        if not plans:

            @functools.wraps(step)
            def run(self: LazyFrame, *args: Any, **kwargs: Any) -> LazyFrame:  # noqa: ANN401
                if waits(self):
                    return self._later(label, step, args, kwargs)
                return step(self, *args, **kwargs)

            return run

        @functools.wraps(step)
        def run_with_plans(self: LazyFrame, *args: Any, **kwargs: Any) -> LazyFrame:  # noqa: ANN401
            args = tuple(_inside(self, a) if type(a) is LazyFrame else a for a in args)
            for key, a in kwargs.items():
                if type(a) is LazyFrame:
                    kwargs[key] = _inside(self, a)
            if not _plan_waits(self):
                for arg in (*args, *kwargs.values()) if kwargs else args:
                    if type(arg) is LazyFrame and _plan_waits(arg):
                        break
                else:
                    return step(self, *args, **kwargs)
            return self._later(label, step, args, kwargs)

        return run_with_plans

    return decorate


class _LazyReduceVerbs:
    """The named reductions of a plan and of a lazy group-by, over ``reduce``."""

    __slots__ = ()

    def reduce(self, agg: str) -> LazyFrame:
        raise NotImplementedError

    def sum(self) -> LazyFrame:
        return self.reduce("sum")

    def mean(self) -> LazyFrame:
        return self.reduce("mean")

    def min(self) -> LazyFrame:
        return self.reduce("min")

    def max(self) -> LazyFrame:
        return self.reduce("max")

    def count(self) -> LazyFrame:
        return self.reduce("count_valid")

    def var(self) -> LazyFrame:
        return self.reduce("var")

    def std(self) -> LazyFrame:
        return self.reduce("std")

    def skew(self) -> LazyFrame:
        return self.reduce("skew_unbiased")

    def kurt(self) -> LazyFrame:
        return self.reduce("kurt_unbiased")


class LazyFrame(_LazyReduceVerbs, SinkVerbs, _ext.LazyFrame):
    """A deferred query over a native batch; :meth:`collect` runs it."""

    # ``_st`` holds ``(runtime, marks)``, so building a plan from one reads a
    # single slot. A plan that a native call built has none until it is given
    # one (see ``_new``).
    __slots__ = ("_st", "_open", "_index_hint")
    _open: bool
    _index_hint: Sequence[str]

    # The native type has no constructor of its own: its factories build this
    # class directly (_bind_types), so a call here wraps a plan that a native
    # call built, on ``runtime``.
    def __new__(cls, native: _ext.LazyFrame, runtime: Runtime | None = None) -> LazyFrame:
        if cls is not LazyFrame:
            raise TypeError(
                "LazyFrame cannot be subclassed: the native calls build the class bound by "
                "_bind_types, so an instance of a subclass would come back as a LazyFrame"
            )
        out = cast("LazyFrame", _ext.LazyFrame.share(native))
        out._runtime = runtime
        return out

    def __init__(self, native: _ext.LazyFrame, runtime: Runtime | None = None) -> None:
        pass

    @property
    def _runtime(self) -> Runtime | None:
        return getattr(self, "_st", _NO_STATE)[0]

    @_runtime.setter
    def _runtime(self, runtime: Runtime | None) -> None:
        self._st = (runtime, self._marks)

    @property
    def _marks(self) -> Mapping[str, Any] | None:
        return getattr(self, "_st", _NO_STATE)[1]

    @_marks.setter
    def _marks(self, marks: Mapping[str, Any] | None) -> None:
        self._st = (self._runtime, marks)

    def _forget_marks(self, names: Iterable[str]) -> None:
        """Drop the kind pandas held each of ``names`` with: the plan made them anew."""
        if marks := getattr(self, "_marks", None):
            gone = set(names)
            self._marks = {n: m for n, m in marks.items() if n not in gone}

    def _move_marks(self, mapping: Mapping[str, str]) -> None:
        """The kind pandas held each renamed column with goes to its new name."""
        if marks := getattr(self, "_marks", None):
            self._marks = _moved_marks(marks, mapping)

    def _new(self, out: LazyFrame) -> LazyFrame:
        """A plan built from this one, on this plan's runtime, with the kinds
        pandas held its columns with (a column of another type has none)."""
        out._st = getattr(self, "_st", _NO_STATE)
        return out

    # -- the index: named columns, or the row position -------------------------
    def _index_names(self) -> list[str]:
        from ._loc import row_name

        return self.index_names() or [row_name(self)]

    def set_index(self, names: str | Sequence[str], *, append: bool = False) -> LazyFrame:
        """Name the column(s) ``loc`` / ``resample`` read labels from; the
        columns stay in place. Several names: ``loc[(a, b)]`` matches every
        level, ``loc[a]`` the first. With ``append`` they become levels after
        the current ones (row positions come first when there is no index)."""
        current = self._index_unless_waiting()
        if current is None:
            names, append = owned("set_index", (names, append), True)
            out = self._later("set_index", LazyFrame.set_index, (names,), {"append": append})
            # The plan the step gives knows its index until another step is added.
            if append is False and (
                type(names) is str
                or (type(names) in (list, tuple) and all(type(n) is str for n in names))
            ):
                out._index_hint = [names] if type(names) is str else list(names)
            return out
        keys = [names] if isinstance(names, str) else list(names)
        if not keys:
            raise ValueError("set_index: at least one column")
        names_here = self._schema_names("set_index")
        missing = [name for name in keys if name in current or name not in names_here]
        if missing:
            raise KeyError(f"None of {missing} are in the columns")
        if not append:
            plan = self
            if current:
                gone = [n for n in current if n not in keys]
                if gone:
                    plan = self._new(_ext.LazyFrame.drop(self, gone))
            return self._new(_ext.LazyFrame.with_index(plan, keys))
        if current:
            return self._new(_ext.LazyFrame.with_index(self, [*current, *keys]))
        first = default_name(0)
        return self._new(
            _ext.LazyFrame.with_index(_ext.LazyFrame.with_row_index(self, first), [first, *keys])
        )

    def reset_index(self, drop: bool = False) -> LazyFrame:
        """Forget the index columns (kept as plain columns unless ``drop``);
        with no index set, prepend the row positions as ``index``."""
        names = self._index_unless_waiting()
        if not names:
            if names is None:
                return self._later("reset_index", LazyFrame.reset_index, (), {"drop": drop})
            return self if drop else self._new(_ext.LazyFrame.with_row_index(self, "index"))
        return self._reset_named(names, drop)

    def _reset_named(self, names: list[str], drop: bool) -> LazyFrame:
        if drop:
            return self._new(_ext.LazyFrame.drop(self, names))
        columns = self.columns
        shown = [shown_name(names, i) for i in range(len(names))]
        if shown == names:
            plan = self
            if columns[: len(names)] != names or not self._schema_complete():
                plan = self._new(_ext.LazyFrame._to_front(self, names))
            return self._new(_ext.LazyFrame.with_index(plan, []))
        visible = [c for c in columns if c not in names]
        if len(set(shown)) != len(shown) or any(s in visible for s in shown):
            clash = next(s for s in shown if s in visible or shown.count(s) > 1)
            raise ValueError(f"cannot insert {clash}, already exists")
        renamed = {a: b for a, b in zip(names, shown) if a != b}
        plan = self._new(_ext.LazyFrame.rename_columns(self, list(renamed), list(renamed.values())))
        plan = self._new(_ext.LazyFrame._to_front(plan, shown))
        return self._new(_ext.LazyFrame.with_index(plan, []))

    @property
    def iloc(self) -> LazyILoc:
        """Rows by a non-negative position or unit-step slice (``slice`` plan
        steps), a position list (``take``) or a Bool mask; columns by
        position. Assignment appends ``with_column`` steps."""
        from ._loc import LazyILoc

        return LazyILoc(self)

    @property
    def loc(self) -> LazyLoc:
        """Rows by index label (a value, an inclusive slice, a list, an
        expression or a Bool mask), columns by name; assignment appends
        ``with_column`` steps (``lf.loc[col("a") > 1, "c"] = 0``)."""
        from ._loc import LazyLoc

        return LazyLoc(self)

    def resample(self, rule: int | str, on: str | None = None, unit: str = "us") -> Resampler:
        """:meth:`DataFrame.resample` as a plan: tumbling windows of ``rule``
        over the index column or ``on``, each aggregate call one streaming
        ``group_by_dynamic`` over the time-sorted plan."""
        from ._loc import Resampler

        if _types_wait(self):
            from ._time_index import TimeResampler

            calls = (("resample", (rule,), {"on": on, "unit": unit}),)
            return cast(
                Resampler, _WaitingGrouping(self, calls, _methods(Resampler, TimeResampler))
            )
        time = on if on is not None else single_index(self.index_names(), "resample")
        self._resolve("resample")(time)
        return Resampler(self, time, rule_to_units(rule, unit))

    @property
    def columns(self) -> list[str]:
        """Output column names without running, or ``[]`` when the plan ends in
        a data-dependent op (``pivot`` / ``to_dummies`` / ``describe``)."""
        return _ext.LazyFrame.schema(self)

    @property
    def schema(self) -> dict[str, DType]:
        """Output column names and dtypes without running; a dtype the plan
        cannot know before it runs is ``DType.UNKNOWN``. Empty where
        :attr:`columns` is."""
        from ._enums import DType

        return {
            name: DType(code) for name, code, _unit, _zone in _ext.LazyFrame.output_schema(self)
        }

    @property
    def dtypes(self) -> list[DType]:
        """The dtypes of :attr:`schema`, in column order."""
        return list(self.schema.values())

    @property
    def width(self) -> int:
        """The number of output columns (see :attr:`columns`)."""
        return len(self.columns)

    def collect_schema(self) -> dict[str, DType]:
        """:attr:`schema` (polars ``collect_schema``)."""
        return self.schema

    def lazy(self) -> LazyFrame:
        """This plan itself."""
        return self

    def clone(self) -> LazyFrame:
        """This plan itself (plans are immutable)."""
        return self

    def clear(self, n: int = 0) -> LazyFrame:
        """The plan with its columns and no rows (polars ``clear``; ``n > 0``,
        null rows, is not taken)."""
        if n != 0:
            raise ValueError("clear: only n=0 is taken")
        return self.head(0)

    def first(self) -> LazyFrame:
        """The first row as a one-row plan."""
        return self.head(1)

    def last(self) -> LazyFrame:
        """The last row as a one-row plan."""
        return self.tail(1)

    def pipe(
        self,
        function: Callable[Concatenate[LazyFrame, _P], _R],
        *args: _P.args,
        **kwargs: _P.kwargs,
    ) -> _R:
        """``function(self, *args, **kwargs)``."""
        return function(self, *args, **kwargs)

    def _later(
        self,
        label: str,
        build: Callable[..., LazyFrame],
        args: tuple[object, ...] = (),
        kwargs: Mapping[str, object] | None = None,
    ) -> LazyFrame:
        """A plan that runs ``build(plan, *args, **kwargs)`` on the frame this
        plan collects to, once it runs, and goes on from the plan ``build``
        returns. The arguments are kept as :func:`owned` copies, the only thing
        a step keeps of what the caller gave: ``build`` must be a function of
        its own, holding nothing but these."""
        kept_args, kept_kwargs = owned(label, (args, {} if kwargs is None else dict(kwargs)), True)

        def run(plan: LazyFrame) -> LazyFrame:
            return build(plan, *kept_args, **kept_kwargs)

        return self._new(_ext.LazyFrame._defer(self, label, lambda plan: run(self._new(plan))))

    def _later_frame(
        self,
        label: str,
        step: Callable[..., DataFrame],
        args: tuple[object, ...] = (),
        names_of: Callable[[tuple[object, ...]], list[str] | None] | None = None,
    ) -> LazyFrame:
        """A plan that runs ``step(frame, *args)`` on the frame this plan
        collects to, once it runs, and goes on from the frame it returns. The
        frame carries the index the plan gives it. The arguments are kept as
        :func:`owned` copies; ``step`` must not hold this plan: the plan keeps
        ``step``, and the collector cannot see that reference. ``names_of``
        gives the columns ``step`` makes from those copies alone, or None when
        the data names them. The plan lists them at once only when it lists its
        own columns and has no index, which the eager step would make the key
        of its result."""
        kept = owned(label, args)
        names = None
        if names_of is not None and _ext.LazyFrame.output_schema(self) and not self.index_names():
            names = names_of(kept)
        if names is None:
            return self._new(
                _ext.LazyFrame._defer_frame(self, label, lambda frame: step(frame, *kept))
            )

        def run(frame: DataFrame) -> DataFrame:
            out = step(frame, *kept)
            if list(out.columns) != names:
                raise ValueError(f"{label}: gives the columns {list(out.columns)}, not {names}")
            return out

        return self._new(_ext.LazyFrame._defer_frame(self, label, run, names))

    def _waits_for(self, expr: Expr) -> bool:
        """Whether ``expr`` reads columns that the data of this plan names, so
        its columns cannot be found before the plan runs."""
        if not _plan_waits(self):
            return False
        names = set(_ext.LazyFrame.schema(self))
        try:
            return not names or has_column_op(expr) or not set(collect_columns(expr)) <= names
        except TypeError:
            return True

    def _schema_names(self, op: str) -> list[str]:
        names = _ext.LazyFrame.schema(self)
        if not names:
            raise ValueError(
                op + "(): the frame's schema is data-dependent here (after a "
                "pivot/to_dummies/describe), so an expression's columns cannot "
                "be resolved by name; apply it before that op"
            )
        return names

    def _resolve(self, op: str) -> Callable[[str], int]:
        names = _ext.LazyFrame.schema(self)
        if names:
            return {name: i for i, name in enumerate(names)}.__getitem__

        # An empty schema is refused only for a name: an expression with no
        # column needs none, also on a frame with no column.
        def refuse(name: str) -> int:
            self._schema_names(op)
            raise KeyError(name)

        return refuse

    def _with_scan_names(self, names: Iterable[str]) -> LazyFrame:
        """This plan with each of ``names`` its schema lacks named at its trace
        scan, null in a row without it: a scan of a file with no index finds
        its arg columns per batch. The plan as it is when it cannot."""
        if not _has_undeclared(self):
            return self
        named = _ext.TraceViewer._name_scan_columns(self, list(dict.fromkeys(names)), False, True)
        return self if named is None else self._new(named)

    def _emit(self, expr: Expr, op: str, ast: list[tuple[object, ...]]) -> LazyFrame:
        """Writes ``expr`` to ``ast`` over this plan's columns and returns the
        plan it reads, with a column ``expr`` reads that the schema lacks
        named at the trace scan (:meth:`_with_scan_names`)."""
        try:
            emit_ast(expr, self._resolve(op), ast)
            return self
        except KeyError:
            plan = self._with_scan_names(collect_columns(expr))
            if plan is self:
                raise
        ast.clear()
        emit_ast(expr, plan._resolve(op), ast)
        return plan

    def _lowered(
        self, expr: Expr, op: str, keep: Sequence[str] = ()
    ) -> tuple[LazyFrame, Expr, list[str]]:
        # A column op (cum_sum, rolling_*, sort, .dt.*, over, ...) reads the
        # whole column: it becomes its own plan step over a temporary column,
        # and the expression continues over that column.
        if not has_column_op(expr):
            return self, expr, []
        # The trace scan names the columns first: past an op step it cannot,
        # and an op reads its second column by name.
        plan = self
        if _has_undeclared(self):
            try:
                plan = self._with_scan_names(collect_columns(expr))
            except TypeError:
                pass  # a predicate-only node, which _emit refuses itself
        return lower_column_ops(plan, expr, keep)

    def filter(self, predicate: Expr) -> LazyFrame:
        """Keep rows where ``predicate`` holds."""
        if _plan_waits(self):
            predicate = owned("filter", predicate)
            if self._waits_for(as_expr(predicate)):
                return self._later("filter", LazyFrame.filter, (predicate,))
        expr = as_expr(predicate)
        plan, expr, temps = self._lowered(expr, "filter")
        ast: list[tuple[object, ...]] = []
        plan = plan._emit(expr, "filter", ast)
        out = plan._new(_ext.LazyFrame.filter(plan, ast))
        return out.drop(temps) if temps else out

    def with_column(self, name: str, expr: Expr) -> LazyFrame:
        """Add or replace column ``name`` with ``expr``."""
        if _plan_waits(self):
            return self._later("with_column", LazyFrame.with_column, (name, expr))
        expr = as_expr(expr)
        if isinstance(expr, Lit) and expr.value is None:
            # A bare null is a String column, as the eager frame gives.
            expr = expr.cast("string")
        plan, expr, temps = self._lowered(expr, "with_column", (name,))
        ast: list[tuple[object, ...]] = []
        plan = plan._emit(expr, "with_column", ast)
        out = plan._new(_ext.LazyFrame.with_column(plan, name, ast))
        if out._st[1]:
            out._forget_marks((name,))
        return out.drop(temps) if temps else out

    def with_columns(self, *named: Named, **columns: Expr) -> LazyFrame:
        """Add or replace several columns from expressions (the polars
        spelling of repeated :meth:`with_column`), positionally as
        ``expr.alias(name)`` or as keywords."""

        if _plan_waits(self):
            named, columns = owned("with_columns", (named, columns))
        out = self
        for item in named:
            if not isinstance(item, Named):
                raise TypeError("with_columns: a positional item must be expr.alias(name)")
            out = out.with_column(item.name, item.expr)
        for name, expr in columns.items():
            out = out.with_column(name, expr)
        return out

    def select(self, *items: SelectItem) -> LazyFrame:
        """Project to ``items``: column names, bare column expressions, or
        named expressions (``(col("a") * 2).alias("b")``), in that order; a
        set of aggregate expressions gives the one-row ``group_by().agg``
        plan, each unaliased aggregate of a column named after that column
        (the polars ``select``)."""

        if _plan_waits(self):
            items = owned("select", items)
        if items and all(isinstance(i, Agg) for i in items):
            return LazyGroupBy(self, []).agg(*select_aggs(items))
        pairs = resolve_selectors(items)
        out = self
        if _has_undeclared(self):
            out = self._with_scan_names(name for name, expr in pairs if expr is None)
        for name, expr in pairs:
            if expr is not None:
                out = out.with_column(name, expr)
        return out._new(_ext.LazyFrame.select(out, [name for name, _ in pairs]))

    def _schema_complete(self) -> bool:
        """Whether the schema lists every column the plan can produce. A trace
        scan adds columns per batch, so a name it does not list may still be
        a column."""
        return not getattr(self, "_open", False) and not _has_undeclared(self)

    def drop(self, *names: str | Sequence[str]) -> LazyFrame:
        """Every column except ``names``, including the columns a trace scan
        adds per batch. A name no column carries is a ``KeyError`` when the
        schema is complete and ignored otherwise."""
        dropped: list[str] = []
        for n in names:
            dropped.extend([n] if isinstance(n, str) else list(n))
        if self._schema_complete():
            schema = self._resolve("drop")
            for n in dropped:
                schema(n)
        return self._new(_ext.LazyFrame.drop(self, dropped))

    def rename(self, names: Sequence[str] | Mapping[str, str]) -> LazyFrame:
        """Rename columns: a ``{old: new}`` mapping (pandas / polars), which
        also reaches the columns a trace scan adds per batch, or a full
        positional name list."""
        if isinstance(names, Mapping):
            current = _ext.LazyFrame.schema(self)
            if current and self._schema_complete():
                missing = [k for k in names if k not in current]
                if missing:
                    raise KeyError(f"rename: no column named {missing[0]!r}")
            out = self._new(_ext.LazyFrame.rename_columns(self, list(names), list(names.values())))
            out._move_marks(names)
            return out
        out = self._new(_ext.LazyFrame.rename(self, list(names)))
        current = list(_ext.LazyFrame.schema(self))
        if len(current) == len(names):
            out._move_marks(dict(zip(current, names)))
        else:
            out._forget_marks(current)
        return out

    def slice(self, offset: int, length: int) -> LazyFrame:
        """The row window ``[offset, offset + length)``."""
        return self._new(_ext.LazyFrame.slice(self, offset, length))

    def head(self, n: int = 5) -> LazyFrame:
        """The first ``n`` rows."""
        return self._new(_ext.LazyFrame.head(self, n))

    def tail(self, n: int = 5) -> LazyFrame:
        """The last ``n`` rows."""
        return self._new(_ext.LazyFrame.tail(self, n))

    def drop_nulls(self) -> LazyFrame:
        """Drop rows holding any null."""
        return self._new(_ext.LazyFrame.drop_nulls(self))

    def fill_null(self, value: Value) -> LazyFrame:
        """Fill nulls in every column with ``value``."""
        return self._new(_ext.LazyFrame.fill_null(self, value))

    def drop_nans(self) -> LazyFrame:
        """Drop rows holding a NaN in a float column (a null is not a NaN)."""
        return self._new(_ext.LazyFrame.drop_nans(self))

    def fill_nan(self, value: int | float | None) -> LazyFrame:
        """Replace the NaN of every float column with ``value`` (null for
        ``None``)."""
        return self._new(_ext.LazyFrame.fill_nan(self, value))

    def top_k(self, k: int, *, by: str | Sequence[str], reverse: bool = False) -> LazyFrame:
        """The ``k`` rows with the largest ``by`` (the smallest with
        ``reverse=True``), best first; a null never ranks (polars ``top_k``)."""
        if _plan_waits(self):
            k, by, reverse = owned("top_k", (k, by, reverse))
        keys = [by] if isinstance(by, str) else list(by)
        present = _col_is_not_null(keys[0])
        for key in keys[1:]:
            present = present & _col_is_not_null(key)
        return self.filter(present).sort(keys, descending=not reverse).head(k)

    def bottom_k(self, k: int, *, by: str | Sequence[str], reverse: bool = False) -> LazyFrame:
        """The ``k`` rows with the smallest ``by``, smallest first (polars
        ``bottom_k``): :meth:`top_k` with ``reverse`` flipped."""
        if _plan_waits(self):
            k, by, reverse = owned("bottom_k", (k, by, reverse))
        return self.top_k(k, by=by, reverse=not reverse)

    @_after_input("shift")
    def shift(self, n: int = 1, *, fill_value: Value | None = None) -> LazyFrame:
        """Every column shifted down by ``n`` rows (up for a negative ``n``);
        the vacated rows are null, or ``fill_value`` (polars ``shift``)."""
        out = self
        index = self.index_names()
        for name in self.columns:
            if name in index:
                continue
            shifted = col(name).shift(n)
            if fill_value is not None:
                shifted = shifted.fill_null(fill_value)
            out = out.with_column(name, shifted)
        return out

    @_after_input("cast")
    def cast(
        self,
        dtypes: Mapping[str, str | DType] | str | DType,
        *,
        strict: bool = True,
    ) -> LazyFrame:
        """Cast the named columns (a mapping) or every column (one dtype) to
        ``int64``, ``uint64``, ``float64``, ``bool``, ``string`` or ``binary``
        (polars ``cast``). A value that cannot be cast fails when the plan
        runs; ``strict=False`` is not taken."""
        if not strict:
            raise ValueError("cast: only strict=True is taken")
        mapping = (
            dict(dtypes) if isinstance(dtypes, Mapping) else {name: dtypes for name in self.columns}
        )
        out = self
        for name, target in mapping.items():
            out = out.with_column(name, col(name).cast(_cast_name(target)))
        return out

    def gather_every(self, n: int, offset: int = 0) -> LazyFrame:
        """Every ``n``-th row from ``offset`` (polars ``gather_every``)."""
        names = self._index_unless_waiting()
        if names is None:
            return self._later("gather_every", LazyFrame.gather_every, (n, offset))
        if n < 1:
            raise ValueError("gather_every: n must be at least 1")
        index = free_name("__dftu_row__", self.columns)
        step = (col(index) - offset) / n
        keep = (col(index) >= offset) & (step == step.floor())
        if not names:
            return self._new(_ext.LazyFrame.with_row_index(self, index)).filter(keep).drop(index)
        plain = self._new(_ext.LazyFrame.with_index(self, []))
        out = self._new(_ext.LazyFrame.with_row_index(plain, index)).filter(keep).drop(index)
        return out._new(_ext.LazyFrame.with_index(out, names))

    def remove(self, predicate: Expr) -> LazyFrame:
        """The rows where ``predicate`` is not true: false and null rows stay
        (polars ``remove``), where :meth:`filter` of the negation drops the
        null ones."""
        if _plan_waits(self):
            predicate = owned("remove", predicate)
        predicate = as_expr(predicate)
        return self.filter((~predicate) | predicate.is_null())

    def with_row_index(self, name: str = "index") -> LazyFrame:
        """Prepend an Int64 row-index column."""
        return self._new(_ext.LazyFrame.with_row_index(self, name))

    def null_count(self) -> LazyFrame:
        """A one-row frame of each column's null count."""
        return self._new(_ext.LazyFrame.null_count(self))

    def explode(self, column: str) -> LazyFrame:
        """Expand a List ``column``: each element becomes its own row."""
        plan = self._with_scan_names([column])
        return plan._new(_ext.LazyFrame.explode(plan, column))

    def unnest(self, column: str, keep_empty: bool = False) -> LazyFrame:
        """UNNEST the List ``column`` per morsel, as :meth:`DataFrame.unnest`:
        an empty or null list drops the row unless ``keep_empty``, and a
        ``list<struct>`` flattens into one column per field."""
        plan = self._with_scan_names([column])
        return plan._new(_ext.LazyFrame.unnest(plan, column, bool(keep_empty)))

    @_after_input("compare_agg", plans=True)
    def compare_agg(self, variant: LazyFrame, on: int | str | Sequence[str] = 1) -> LazyFrame:
        """:meth:`DataFrame.compare_agg` over the two collected plans. ``on`` is
        an int count of the leading key columns, or the key column name(s)
        (which must lead both plans' schemas)."""
        if isinstance(on, bool):
            raise TypeError("compare_agg: 'on' must be a key name/list or an int count")
        n_key = on if isinstance(on, int) else len(as_names(on))
        if n_key < 1:
            raise ValueError("compare_agg: 'on' must name at least one key column")
        return self._new(_ext.LazyFrame.compare_agg(self, _as_plan(variant), n_key))

    @_after_input("window")
    def window(
        self,
        partition_by: Sequence[str] | None = None,
        order_by: Sequence[str] | None = None,
        specs: Sequence[WindowSpec] | None = None,
    ) -> LazyFrame:
        """:meth:`DataFrame.window` over the collected plan (a pipeline
        breaker); ``specs`` take the same tuples."""
        norm = [norm_window_spec(s) for s in (specs or [])]
        return self._new(
            _ext.LazyFrame.window(self, as_names(partition_by), as_names(order_by), norm)
        )

    @_after_input("gap_fill")
    def gap_fill(
        self,
        partition_by: Sequence[str] | None,
        time: str,
        bucket: int,
        values: str | Sequence[str],
        mode: Literal["none", "locf", "linear"] = "none",
        start: int | None = None,
        end: int | None = None,
    ) -> LazyFrame:
        """:meth:`DataFrame.gap_fill` over the collected plan."""
        if (start is None) != (end is None):
            raise ValueError("gap_fill: pass both start and end, or neither")
        return self._new(
            _ext.LazyFrame.gap_fill(
                self, as_names(partition_by), time, int(bucket), as_names(values), mode, start, end
            )
        )

    @_after_input("asof", plans=True)
    def asof(
        self,
        other: LazyFrame,
        on: str,
        by: str | Sequence[str] | None = None,
        direction: Literal["backward", "forward", "nearest"] = "backward",
        tolerance: float | None = None,
    ) -> LazyFrame:
        """:meth:`DataFrame.asof` over the two plans. Both sides are sorted by
        ``(by, on)`` with the spilling sort and merged under the plan's budget
        (:meth:`memory_budget`, else the automatic one), holding only the right
        rows of the current ``by`` group window, so neither plan is collected.
        Rows come out ordered by ``(by, on)``, as the eager join returns them."""
        return self._new(
            _ext.LazyFrame.asof(self, _as_plan(other), on, as_names(by), direction, tolerance)
        )

    @_after_input("interval", plans=True)
    def interval(
        self,
        other: LazyFrame,
        point: str,
        lo: str,
        hi: str,
        by: str | Sequence[str] | None = None,
        outer: bool = False,
    ) -> LazyFrame:
        """:meth:`DataFrame.interval` over the two plans. Both sides are sorted
        and merged under the plan's budget, holding the ranges open at the
        current point and leaving in morsels within the budget."""
        return self._new(
            _ext.LazyFrame.interval(self, _as_plan(other), point, lo, hi, as_names(by), bool(outer))
        )

    def unpivot(self, id_vars: list[str], value_vars: list[str]) -> LazyFrame:
        """Reshape wide to long."""
        plan = self._with_scan_names([*id_vars, *value_vars])
        return plan._new(_ext.LazyFrame.unpivot(plan, list(id_vars), list(value_vars)))

    def melt(self, id_vars: list[str], value_vars: list[str]) -> LazyFrame:
        """Alias of :meth:`unpivot`."""
        plan = self._with_scan_names([*id_vars, *value_vars])
        return plan._new(_ext.LazyFrame.melt(plan, list(id_vars), list(value_vars)))

    def topk(self, name: str, k: int, largest: bool = True) -> LazyFrame:
        """The ``k`` rows with the largest (or smallest) ``name`` values."""
        return self._new(_ext.LazyFrame.topk(self, name, k, largest))

    def group_by(
        self, key: str | Sequence[str] | None = None, *aggs: str, dropna: bool = True
    ) -> LazyFrame | LazyGroupBy:
        """Group by ``key`` (one column, several for a composite key, or
        ``None`` / ``[]`` for the whole plan as one group). With
        ``"op[:column[:out]]"`` specs the group-by step is appended now;
        without, a :class:`LazyGroupBy` takes the aggregates
        (``.agg(...)``, ``.sum()``, ...). A row whose key is null is
        filtered out first, as pandas; ``dropna=False`` keeps the null keys
        as their own group. Leading names that are columns are more keys,
        as Polars reads ``group_by("a", "b")``."""
        if _plan_waits(self) or _plan_untyped(self):
            calls = (("group_by", (key, *aggs), {"dropna": dropna}),)
            if aggs:
                return self._later_frame(
                    "group_by", _grouping_step, (calls,), names_of=_grouping_names
                )
            return cast(LazyGroupBy, _WaitingGrouping(self, calls, _group_methods()))
        keys = as_names(key)
        rest = list(aggs)
        if rest:
            names = set(self.columns)
            while (
                rest
                and isinstance(rest[0], str)
                and rest[0] != "count"
                and ":" not in rest[0]
                and rest[0] in names
            ):
                keys.append(rest.pop(0))
        undeclared = _has_undeclared(self)
        plan = self._with_scan_names(keys) if undeclared else self
        if not rest:
            return LazyGroupBy(plan, keys, dropna=dropna)
        # With no key a bare op ("count", "sum") is the pandas form, an
        # aggregate of every column, which the group-by reads from the schema.
        is_spec = bool(keys)
        for spec in rest:
            if not isinstance(spec, str):
                is_spec = False
                break
        if not is_spec:
            return LazyGroupBy(plan, keys, dropna=dropna).agg(*rest)
        if undeclared:
            plan = plan._with_scan_names(_agg_columns(rest))
        out = plan._new(_ext.LazyFrame.group_by(plan, keys, rest))
        return _drop_null_key_groups(out, keys) if dropna else out

    @_after_input("reduce", typed=True)
    def reduce(self, agg: str) -> LazyFrame:
        """:meth:`DataFrame.reduce` as a streaming one-group group-by: ``agg``
        over every eligible column, one row. The grouped form is
        ``group_by(keys).reduce(agg)``."""
        return self._new(_ext.LazyFrame.reduce(self._data_only(), agg))

    def _data_only(self) -> LazyFrame:
        """This plan without its index columns (itself when it has no index),
        and with every other column, the ones a trace scan adds per batch
        too."""
        index = self.index_names()
        if not index:
            return self
        return self._new(_ext.LazyFrame.drop(self, list(index)))

    def agg(
        self, func: AggForm | None = None, axis: int | str = 0, **named: AggKeyword
    ) -> LazyFrame:
        """The pandas ``agg`` forms over the whole plan, one row (see
        :meth:`DataFrame.agg`); ``axis=1`` is refused."""
        if _types_wait(self):
            calls = (("agg", (func, axis), named),)
            return self._later_frame("agg", _grouping_step, (calls,), names_of=_grouping_names)
        if axis not in (0, "index"):
            raise NotImplementedError("agg(axis=1): no per-row reduction across columns")
        return LazyGroupBy(self._data_only(), []).agg(*([] if func is None else [func]), **named)

    def sort_by(self, name: str, descending: bool = False, nulls_last: bool = True) -> LazyFrame:
        """Sort by one column (external merge sort, bounded memory)."""
        plan = self._with_scan_names([name])
        return plan._new(_ext.LazyFrame.sort_by(plan, name, descending, nulls_last))

    def gather(self, indices: Sequence[int]) -> LazyFrame:
        """Keep the rows at ``indices`` (any order, repeats allowed); ``take``
        is the pandas name. Not streaming: the whole frame is resident before
        the indices apply. An index outside the frame, a negative one too, is
        an error when the plan runs; the eager ``DataFrame.gather`` gives a
        null row for a negative index."""
        return self._new(_ext.LazyFrame.take(self, list(indices)))

    def filter_mask(self, mask: Series) -> LazyFrame:
        """Keep rows where the precomputed Bool ``mask`` is true, aligned by
        position to this frame's rows. A mask with rows that is not Bool raises
        ``TypeError`` here; one of another length raises when the plan runs."""
        return self._new(_ext.LazyFrame.filter_mask(self, mask))

    def reverse(self) -> LazyFrame:
        """Rows in reverse order. Not streaming."""
        return self._new(_ext.LazyFrame.reverse(self))

    def sort_by_multi(
        self,
        names: Sequence[str],
        descending: bool | Sequence[bool] = False,
        nulls_last: bool | Sequence[bool] = True,
    ) -> LazyFrame:
        """Stable lexicographic sort by several key columns. A single flag
        broadcasts; a sequence maps one flag per name."""
        plan = self._with_scan_names(names)
        return plan._new(_ext.LazyFrame.sort_by_multi(plan, list(names), descending, nulls_last))

    def sort(
        self,
        by: str | Sequence[str],
        *,
        descending: bool | Sequence[bool] = False,
        nulls_last: bool = False,
    ) -> LazyFrame:
        """Sort by one column (external merge sort) or lexicographically by
        several, over :meth:`sort_by` / :meth:`sort_by_multi`. The null-keyed
        rows come first, or last with ``nulls_last=True`` (the polars keywords
        and default): a hidden 0 / 1 presence column sorts ahead of each key."""
        names = [by] if isinstance(by, str) else list(by)
        plan = self._with_scan_names(names)
        if isinstance(by, str) and isinstance(descending, bool) and isinstance(nulls_last, bool):
            return plan._new(_ext.LazyFrame.sort_by(plan, by, descending, nulls_last))
        return plan._new(_ext.LazyFrame.sort_by_multi(plan, names, descending, nulls_last))

    def sort_values(
        self,
        by: str | Sequence[str],
        ascending: bool | Sequence[bool] = True,
        na_position: Literal["first", "last"] = "last",
    ) -> LazyFrame:
        """The pandas ``sort_values``: :meth:`sort` with ``ascending`` and
        ``na_position`` (nulls last by default, unlike :meth:`sort`)."""
        if na_position not in ("first", "last"):
            raise ValueError("na_position must be 'first' or 'last'")
        if isinstance(ascending, bool):
            return self.sort(by, descending=not ascending, nulls_last=na_position == "last")
        return self.sort(
            by, descending=[not a for a in ascending], nulls_last=na_position == "last"
        )

    def join(
        self,
        other: LazyFrame,
        on: str | Sequence[str] | None = None,
        how: JoinHow = "inner",
        left_on: str | Sequence[str] | None = None,
        right_on: str | Sequence[str] | None = None,
        suffix: str = "_right",
        nulls_equal: bool = False,
    ) -> LazyFrame:
        """Hash join with another ``LazyFrame``, as :meth:`DataFrame.join`
        (``nulls_equal`` included).
        ``other`` is collected in full when this plan runs (the build side);
        this plan streams through it morsel by morsel. No filter or projection
        is moved across the join."""
        if not isinstance(other, (LazyFrame, _ext.TraceViewer)):
            raise TypeError(f"join expects a LazyFrame, got {type(other).__name__}")
        plan = self._with_scan_names(as_names(on if on is not None else left_on))
        right = _inside(self, _as_plan(other))
        right = right._with_scan_names(as_names(on if on is not None else right_on))
        # A right column the left file also holds takes the suffix, as the
        # indexed left lists it; the catalog says which ones it holds. Only a
        # join that returns right columns can need it, and the native call
        # reads a catalog only for a name a scan can give as a column.
        extra: list[str] = []
        if how not in ("semi", "anti", "nest"):
            left_names = set(_ext.LazyFrame.schema(plan))
            extra = [n for n in _ext.LazyFrame.schema(right) if n not in left_names]
        if extra:
            held = _ext.TraceViewer._name_scan_columns(plan, extra, True)
            plan = plan if held is None else plan._new(held)
        return plan._new(
            _ext.LazyFrame.join(
                plan,
                right,
                on=on,
                how=how,
                left_on=left_on,
                right_on=right_on,
                suffix=suffix,
                nulls_equal=nulls_equal,
            )
        )

    def concat(self, *others: LazyFrame) -> LazyFrame:
        """Every row of this plan, then every row of each of ``others`` in
        turn (UNION ALL). All plans must share a schema. Streams each side in
        turn with no state; no filter or projection is moved across it."""
        plans = [_as_plan(o) for o in others]
        out = _ext.LazyFrame.concat(self, *plans)
        state = out._st = getattr(self, "_st", _NO_STATE)
        # As eager concat: a column keeps its kind only when every plan agrees.
        if state[1]:
            out._marks = _agreed_marks([self, *plans])
        return out

    def union(self, *others: LazyFrame) -> LazyFrame:
        """:meth:`concat` then :meth:`unique` (SQL UNION)."""
        return self.concat(*others).unique()

    def unique(self, subset: str | Sequence[str] | None = None) -> LazyFrame:
        """Distinct rows, first occurrence, in original order, keyed on every
        column (the index columns included) or on ``subset``. The pandas
        :meth:`drop_duplicates` leaves the index columns out of the key."""
        if subset is None:
            return self._new(_ext.LazyFrame.unique(self, None))
        plan = self._with_scan_names(as_names(subset)) if _has_undeclared(self) else self
        return plan._new(_ext.LazyFrame.unique(plan, subset))

    def drop_duplicates(self, subset: str | Sequence[str] | None = None) -> LazyFrame:
        """The pandas ``drop_duplicates``: distinct rows keyed on ``subset`` or,
        with none, on every column that is not an index column (the columns a
        scan returns beyond its schema included), keeping the first
        occurrence and the index with its row. :meth:`unique` keys on every
        column, the index columns included."""
        if _plan_waits(self):
            return self._later_frame("drop_duplicates", _drop_duplicates_step, (subset,))
        plan = self
        if subset is not None and _has_undeclared(self):
            plan = self._with_scan_names(as_names(subset))
        out = _ext.LazyFrame._drop_duplicates(plan, subset)
        assert out is not None
        return plan._new(out)

    def sample(self, n: int, seed: int = 0) -> LazyFrame:
        """A deterministic ``n``-row sample."""
        return self._new(_ext.LazyFrame.sample(self, n, seed))

    def head_by(self, keys: str | Sequence[str], n: int) -> LazyFrame:
        """For each distinct ``keys`` tuple, the first ``n`` rows with that
        key, in input order. A null key is its own key; equal numbers are one
        key. Streams, holding one counter per distinct key."""
        plan = self._with_scan_names(as_names(keys))
        return plan._new(_ext.LazyFrame.head_by(plan, keys, n))

    def is_duplicated(self) -> LazyFrame:
        """One Bool column: true where the whole row is duplicated."""
        return self._new(_ext.LazyFrame.is_duplicated(self))

    def is_unique(self) -> LazyFrame:
        """One Bool column: true where the whole row is unique."""
        return self._new(_ext.LazyFrame.is_unique(self))

    def group_by_dynamic(
        self,
        time_col: str,
        every: int,
        period: int | None = None,
        aggs: Sequence[str | Agg | AggTuple | tuple[str, str, list[str]]] | None = None,
        origin: int = 0,
        origin_min: bool = False,
    ) -> LazyFrame:
        """Tumbling/sliding time-window aggregation over an ascending Int64
        time column. ``period`` defaults to ``every`` (tumbling)."""
        return self._new(
            _ext.LazyFrame.group_by_dynamic(
                self, time_col, every, period, dynamic_aggs(self, aggs), origin, origin_min
            )
        )

    def pivot(self, index: str, on: str, values: str, agg: str = "first") -> LazyFrame:
        """Reshape long to wide (schema is data-dependent until collected)."""
        plan = self._with_scan_names([index, on, values])
        return plan._new(_ext.LazyFrame.pivot(plan, index, on, values, agg))

    def to_dummies(self, column: str) -> LazyFrame:
        """One-hot encode ``column`` (schema is data-dependent)."""
        plan = self._with_scan_names([column])
        return plan._new(_ext.LazyFrame.to_dummies(plan, column))

    def describe(self) -> LazyFrame:
        """Per-column summary statistics (schema is data-dependent)."""
        return self._new(_ext.LazyFrame.describe(self))

    def memory_budget(self, nbytes: int) -> LazyFrame:
        """Out-of-core spill budget for the pipeline breakers (bytes). 0 means
        auto (~1/3 of memory); a huge value disables spilling."""
        return self._new(_ext.LazyFrame.memory_budget(self, nbytes))

    def auto_spill(self) -> LazyFrame:
        """Set the spill budget to ~1/3 of available memory."""
        return self._new(_ext.LazyFrame.auto_spill(self))

    def collect(self, batch_size: int = 0) -> DataFrame:
        """Run the pipeline and materialize a :class:`DataFrame`. ``batch_size``
        is the chunk a streaming source is pulled in; ``0`` (the default) is
        auto, and runs a resident source whole-column, as the eager path."""
        out = _ext.LazyFrame.collect(self, batch_size, self._runtime)
        if marks := getattr(self, "_marks", None):
            have = set(out._names())
            out._marks = {n: m for n, m in marks.items() if n in have}
        return out

    def collect_async(self, batch_size: int = 0) -> TaskHandle[DataFrame]:
        """Start :meth:`collect` on the native pool and return at once.

        The native plan is copied into the task, so later changes to the sources
        do not reach it. ``get()`` returns the :class:`DataFrame` ``collect`` would,
        or raises its error, and releases the GIL while it waits.
        """
        native = _ext.LazyFrame.collect_async(self, batch_size, self._runtime)
        return TaskHandle(
            native=native,
            name=native.name,
            task_id=native.task_id,
            finish=lambda out: out,
        )

    def _sink_target(self) -> tuple[LazyFrame, dict[str, Any], Runtime | None]:
        return self, {}, self._runtime

    def stream(self, batch_size: int = 0) -> Iterator[DataFrame]:
        """Run the pipeline and yield its rows as :class:`DataFrame` chunks of
        about ``batch_size`` rows (``0`` is auto), holding a bounded amount in
        memory. Each chunk carries its own schema. The run starts at once and
        stops when the iterator is dropped."""
        return (chunk for chunk in _ext.LazyFrame.stream(self, batch_size, self._runtime))

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Stream the query through the Arrow C Stream Interface: one batch per
        ``get_next``, run on the native pool, so ``pa.RecordBatchReader.from_stream``
        and ``pl.DataFrame`` read it without a full collect."""
        return _ext.LazyFrame.__arrow_c_stream__(self, requested_schema, self._runtime)

    def __copy__(self) -> LazyFrame:
        """A new handle on the same plan, with its runtime and schema
        openness."""
        out = _ext.LazyFrame.share(self)
        out._st = getattr(self, "_st", _NO_STATE)
        out._open = getattr(self, "_open", False)
        return out

    def __deepcopy__(self, memo: object) -> LazyFrame:
        """A plan is an immutable value, so a deep copy is a shallow one."""
        return self.__copy__()

    def __getitem__(self, key: object) -> BoundColumn | LazyFrame:
        """Lazy indexing: a name gives a column expression bound to this plan
        (its reductions are :class:`LazyScalar` values), a list of names a
        :meth:`select`, an expression a :meth:`filter`, and a unit-step slice
        with non-negative bounds a :meth:`slice`. A plan that holds columns
        its data names has no column to look a name up in: a name is bound,
        and the column it names is read when the plan runs."""
        waits = type(self) is LazyFrame and _plan_waits(self)  # a viewer calls this too
        if waits:
            key = owned("__getitem__", key)
        if isinstance(key, str):
            if key not in self.columns and not waits:
                raise KeyError(key)
            return BoundColumn(key, self)
        if isinstance(key, slice):
            if key.step not in (None, 1):
                raise ValueError("a lazy slice takes no step")
            start = 0 if key.start is None else key.start
            if start < 0 or (key.stop is not None and key.stop < 0):
                raise ValueError("a lazy slice takes non-negative bounds")
            if key.stop is None:
                return self.slice(start, _ALL_ROWS)
            return self.slice(start, max(0, key.stop - start))
        if isinstance(key, Expr):
            return self.filter(key)
        if isinstance(key, (list, tuple)) and all(isinstance(k, str) for k in key):
            return self.select(*key)
        raise TypeError(f"cannot index a LazyFrame with {type(key).__name__}")

    def __repr__(self) -> str:
        try:
            plan = _ext.LazyFrame.explain(self)
        except Exception:  # noqa: BLE001 - repr must never raise
            return "<LazyFrame>"
        return "<LazyFrame>\n" + plan

    # BEGIN GENERATED aliases from _aliases.py by scripts/gen_pyi.py
    if TYPE_CHECKING:
        aggregate = agg
        take = gather
        limit = head
        select_seq = select
        with_columns_seq = with_columns
        pass
    # END GENERATED aliases


def dynamic_aggs(
    frame: LazyFrame | DataFrame,
    aggs: Sequence[str | Agg | AggTuple | tuple[str, str, list[str]]] | None,
) -> list[str | AggTuple | tuple[str, str, list[str]]]:
    """The ``aggs`` of ``group_by_dynamic``: spec strings and UDAF spec tuples
    stay as they are and an ``Agg`` becomes its spec tuple."""

    out: list[str | AggTuple | tuple[str, str, list[str]]] = []
    for item in aggs or []:
        if isinstance(item, Agg):
            out.extend(agg_spec_strings(frame, [], [item], {}))
        elif isinstance(item, (str, tuple)):
            out.append(item)
        else:
            raise TypeError(f"aggs takes str or Agg items, got {type(item).__name__}")
    return out


def agg_spec_strings(
    frame: LazyFrame | DataFrame,
    keys: Sequence[str],
    specs: Sequence[AggForm],
    named: Mapping[str, AggKeyword],
) -> list[str | AggTuple | tuple[str, str, list[str]]]:
    """The specs the streaming group-by and ``group_by_dynamic`` take (spec
    strings and ``(op, column, out, by, param, interp, form)`` tuples), from
    ``Agg`` objects, spec strings and the
    pandas ``agg`` forms (a name, a list, a dict, ``out=("column", name)``). A
    UDAF ``Agg`` becomes the tuple ``(udaf_name, out, [column, ...])``."""

    return _spec_strings(flatten_agg_specs(frame, keys, specs, named))


def _spec_strings(
    flat: Sequence[str | Agg | Named], computed: Sequence[Computed] = ()
) -> list[str | AggTuple | tuple[str, str, list[str]]]:
    # An error names the output the caller wrote, not its hidden aggregate.
    shown = {h: c.name for c in computed for h in c.hidden}
    strings: list[str | AggTuple | tuple[str, str, list[str]]] = []
    for spec in flat:
        if isinstance(spec, str):
            strings.append(spec)
            continue
        if not isinstance(spec, Agg):
            raise TypeError(f"agg() takes Agg or str specs, got {type(spec).__name__}")
        out = shown.get(spec.out, spec.out)
        if spec.op == NUNIQUE_OP:
            raise ValueError(
                f"lazy group_by: {out!r} asks for an exact nunique, which a streaming "
                "group-by has no aggregate for; collect first, or use col(...).distinct() "
                "(a sketch, exact below 1024 values)"
            )
        if isinstance(spec, UdafAgg):
            if not all(isinstance(a, Col) for a in spec.args):
                raise ValueError(
                    f"lazy group_by: the udaf {spec.name!r} takes bare columns; the "
                    "streaming group-by aggregates columns by name"
                )
            strings.append((spec.name, spec.out, [a.name for a in spec.args if isinstance(a, Col)]))
            continue
        if spec.by is not None and not isinstance(spec.by, Col):
            raise ValueError(
                f"lazy group_by: aggregate {out!r} has a computed second column; "
                "the streaming group-by aggregates columns by name"
            )
        item = agg_tuple(spec)
        if item is None:
            raise ValueError(
                f"lazy group_by: aggregate {out!r} has a computed value; the "
                "streaming group-by aggregates columns by name"
            )
        strings.append(item)
    return strings


def _value_columns(
    plan: LazyFrame, flat: Sequence[str | Agg], taken: Iterable[str]
) -> tuple[LazyFrame, list[str | Agg]]:
    """``plan`` with each computed value, second column or UDAF argument of
    ``flat`` made a hidden column first, and ``flat`` over those columns: the
    streaming group-by aggregates columns by name, as ``LazyFrame.group_by``
    over expressions does in the engine. The group-by drops the hidden
    columns, since only keys and outputs leave it."""
    used: set[str] | None = None
    made: dict[int, Col] = {}

    def named(e: Expr | None) -> Expr | None:
        nonlocal plan, used
        if e is None or type(e) is Col:
            return e
        hit = made.get(id(e))
        if hit is None:
            if used is None:
                used = {*plan.columns, *taken}
            name = free_name(f"__dftu_value_{len(made)}__", used)
            used.add(name)
            plan = plan.with_column(name, e)
            hit = made[id(e)] = Col(name)
        return hit

    out: list[str | Agg] = []
    for spec in flat:
        if isinstance(spec, UdafAgg):
            args = tuple(cast("Expr", named(a)) for a in spec.args)
            if any(a is not b for a, b in zip(args, spec.args)):
                spec = UdafAgg(spec.name, spec.handle, args, spec.out)
        elif isinstance(spec, Agg):
            value, by = named(spec.value), named(spec.by)
            if value is not spec.value or by is not spec.by:
                # The output keeps the name the computed value gave it.
                out_name = spec.out
                spec = copy.copy(spec)
                spec.value, spec.by, spec._out = value, by, out_name
        out.append(spec)
    return plan, out


def _agg_columns(specs: Iterable[str | Agg]) -> list[str]:
    """The columns ``specs`` aggregate."""
    names: list[str] = []
    for spec in specs:
        agg = to_agg(spec)
        for value in (agg.value, agg.by, *getattr(agg, "args", ())):
            if isinstance(value, Expr):
                names.extend(collect_columns(value))
    return names


def _drop_null_key_groups(grouped: LazyFrame, keys: Sequence[str]) -> LazyFrame:
    """``grouped`` without the groups whose key is null: a filter over the
    group-by's output (one row per group), not over the input rows."""
    out = grouped
    if keys:
        # A plan with no schema cannot name the key: say so for group_by.
        grouped._schema_names("group_by")
    for k in keys:
        out = out.filter(Col(k).is_not_null())
    return out


def _grouping_step(
    frame: DataFrame, calls: tuple[tuple[str, tuple[Any, ...], dict[str, Any]], ...]
) -> DataFrame:
    """The group-by, the resample or the aggregate of the frame a waiting plan
    collects to, made by the eager frame: ``calls`` are the methods to call,
    one on the result of the one before."""
    out: object = frame
    for name, args, kwargs in calls:
        out = getattr(out, name)(*args, **kwargs)
    if isinstance(out, DataFrame):
        return out
    if isinstance(out, Series):
        return out.to_frame()
    raise TypeError(f"{calls[-1][0]}: gives a {type(out).__name__}, not a frame")


def _is_name(value: object) -> bool:
    return type(value) is str and value != "" and ":" not in value and "*" not in value


def _is_function(value: object) -> bool:
    return type(value) is str and value.isidentifier()


def _key_names(key: object) -> list[str] | None:
    """The key columns a ``group_by`` call names, or None when it names a
    column by another value than a ``str``."""
    if key is None:
        return []
    if type(key) is str:
        return [key] if _is_name(key) else None
    if type(key) in (list, tuple) and all(_is_name(k) for k in cast("Sequence[object]", key)):
        return list(cast("Sequence[str]", key))
    return None


def _inline_out(spec: object, keyed: bool) -> str | None:
    """The column an inline ``group_by`` spec gives: ``"op:column:out"`` gives
    ``out``, and ``"count"`` next to a key gives ``count`` (with no key it counts
    every column, which the data names). None for any other value, a spec with
    no output name among them: it might be a key."""
    if type(spec) is not str:
        return None
    if spec == "count":
        return "count" if keyed else None
    parts = spec.split(":")
    return parts[2] if len(parts) == 3 and all(parts) else None


def _named_outs(specs: Sequence[object], named: Mapping[str, object]) -> list[str] | None:
    """The output columns of the aggregates ``specs`` and ``named`` of an
    ``agg`` call, when each names its input, its function and its output:
    ``"op:column:out"``, ``{"column": "function"}`` (the column is the output),
    ``out=("column", "function")`` and a pandas ``NamedAgg``; None for any
    other form, which the data may name (``"sum"``, ``["sum", "max"]``, an
    expression, a wildcard)."""
    outs: list[str] = []
    for spec in specs:
        if type(spec) is str:
            out = _inline_out(spec, False)
            if out is None:
                return None
            outs.append(out)
        elif type(spec) is dict and spec:
            if not all(_is_name(k) and _is_function(v) for k, v in spec.items()):
                return None
            outs.extend(cast("dict[str, object]", spec))
        else:
            return None
    for out, value in named.items():
        if type(value) is tuple and len(value) == 2:
            column, function = value
        elif type(value).__name__ == "NamedAgg" and type(value).__module__.startswith("pandas"):
            if getattr(value, "args", ()) or getattr(value, "kwargs", {}):
                return None
            column, function = getattr(value, "column", None), getattr(value, "aggfunc", None)
        else:
            return None
        if not (_is_name(column) and _is_function(function) and _is_name(out)):
            return None
        outs.append(out)
    return outs


def _distinct(names: list[str] | None) -> list[str] | None:
    return names if names and len(set(names)) == len(names) else None


def _is_rule(rule: object) -> bool:
    """Whether ``rule`` is a resample rule in some unit of time: a positive
    ``int`` or a string a pandas offset names."""
    if type(rule) not in (int, str):
        return False
    try:
        rule_to_units(cast("int | str", rule), "ns")
    except (TypeError, ValueError):
        return False
    return True


def _group_key_names(key: object) -> list[str] | None:
    """The names ``DataFrame.group_by`` gives the key columns of ``key``: a
    name stays, a Series becomes ``key`` (``key<i>`` among several); None for
    a key it would refuse."""
    if key is None:
        given: list[object] = []
    elif type(key) in (str, Series):
        given = [key]
    elif type(key) in (list, tuple):
        given = list(cast("Sequence[object]", key))
    else:
        return None
    names: list[str] = []
    for i, k in enumerate(given):
        if type(k) is Series:
            names.append("key" if len(given) == 1 else f"key{i}")
        elif type(k) is str:
            names.append(k)
        else:
            return None
    return names


def _grouping_names(args: tuple[object, ...]) -> list[str] | None:
    """The columns of a group-by or an aggregate of a plan that waits, when its
    arguments alone settle them (the eager frame gives them in this order). The
    forms that do, and no other:

    - ``group_by(keys, spec, ...)``: ``keys`` is None, a name or names, each
      spec is ``"op:column:out"``, or ``"count"`` next to at least one key;
      gives the keys, then each ``out`` (``count``);
    - ``group_by(keys).agg(...)``: gives the keys, then the outputs of the
      aggregates below;
    - ``agg(...)`` of the plan: gives the outputs of the aggregates below;
    - an aggregate is ``"op:column:out"``, ``{column: function}`` (the column is
      the output), ``out=(column, function)`` or a pandas ``NamedAgg``.

    Every other call has the data name its columns: a function for every column
    (``agg("sum")``, ``agg(["sum", "max"])``), a wildcard, an expression, a key
    that is not a name, a whole-frame ``count``, a resample (its time column is
    the index, not a column) and a spec with no output name (it might be a
    key)."""
    calls = cast("tuple[tuple[str, tuple[Any, ...], dict[str, Any]], ...]", args[0])
    root, call_args, call_kwargs = calls[0]
    if len(calls) == 1 and root == "group_by":
        keys = _key_names(call_args[0])
        if keys is None or len(call_args) < 2:
            return None
        outs = [_inline_out(spec, bool(keys)) for spec in call_args[1:]]
        if None in outs:
            return None
        return _distinct([*keys, *cast("list[str]", outs)])
    if len(calls) == 1 and root == "agg":
        func, axis = call_args
        if not (type(axis) is int and axis == 0 or type(axis) is str and axis == "index"):
            return None
        return _distinct(_named_outs([] if func is None else [func], call_kwargs))
    if len(calls) != 2 or root != "group_by" or calls[1][0] not in ("agg", "aggregate"):
        return None
    keys = _key_names(call_args[0])
    outs_of = _named_outs(calls[1][1], calls[1][2])
    if keys is None or outs_of is None:
        return None
    return _distinct([*keys, *outs_of])


def _drop_duplicates_step(frame: DataFrame, subset: str | Sequence[str] | None) -> DataFrame:
    return frame.drop_duplicates(None if subset is None else as_names(subset))


class LazyGroupBy(_LazyReduceVerbs, GroupTransforms[LazyFrame]):
    """The two-step lazy group-by: a plan and its key columns (none makes the
    whole plan one group). Every method appends one streaming group-by step.
    ``.agg(...)`` takes ``"op:column[:out]"`` strings, the pandas forms (a
    name, a list of names, a ``{column: name}`` dict, ``out=("column", name)``
    keywords), aggregate expressions over any value
    (``col("x").abs().max()``, ``(col("a") * col("b")).sum()``) and aliased
    arithmetic over them (``(col("x").max() - col("y").min()).alias("r")``),
    as :meth:`DataFrame.group_by` does."""

    def __init__(self, plan: LazyFrame, keys: Sequence[str], dropna: bool = True) -> None:
        # A reduction groups the whole plan and drops the null-key groups from
        # its (small) output; a row-wise method (a transform, head, filter)
        # reads the rows with a null key filtered out first, as pandas.
        self._source = plan
        self._dropna = dropna
        self._keys: list[str] = list(keys)
        rows = plan
        if dropna and self._keys:
            # A plan with no schema cannot name the key: say so for group_by.
            plan._schema_names("group_by")
            for k in self._keys:
                rows = rows.filter(Col(k).is_not_null())
        self._plan = rows

    def _value_dtypes(self) -> Mapping[str, DType]:
        schema = self._source.collect_schema()
        return {n: d for n, d in schema.items() if n not in self._keys}

    def _grouped(self, native: LazyFrame) -> LazyFrame:
        out = self._source._new(native)
        return _drop_null_key_groups(out, self._keys) if self._dropna else out

    @property
    def keys(self) -> list[str]:
        return list(self._keys)

    def agg(self, *specs: AggForm, **named: AggKeyword) -> LazyFrame:
        given = flatten_agg_specs(self._source, self._keys, specs, named)
        flat, computed = lower_computed(given, self._keys)
        check_unique_outputs((to_agg(s) for s in flat), self._keys)
        inputs = _agg_columns(flat)
        source = self._source._with_scan_names(inputs)
        outs = [to_agg(s).out for s in flat]
        # A hidden value name never takes a name an aggregate reads, so a
        # missing input stays missing.
        source, flat = _value_columns(source, flat, [*self._keys, *outs, *inputs])
        strings = _spec_strings(flat, computed)
        out = self._grouped(_ext.LazyFrame.group_by(source, self._keys, strings))
        if not computed:
            return out
        order = computed_order(out.columns, computed)
        for name, expr, _ in computed:
            out = out.with_column(name, expr)
        return out.select(*order)

    def reduce(self, agg: str) -> LazyFrame:
        native = self._source
        if not self._keys:
            return self._source._new(_ext.LazyFrame.reduce(native, agg))
        specs = _ext.LazyFrame._reduce_specs(native, agg, self._keys)
        return self._grouped(_ext.LazyFrame.group_by(native, self._keys, specs))

    def first(self) -> LazyFrame:
        return self.reduce("first")

    def last(self) -> LazyFrame:
        return self.reduce("last")

    def size(self) -> LazyFrame:
        return self._grouped(_ext.LazyFrame.group_by(self._source, self._keys, ["count::size"]))

    # ---- transforms: one value per input row, in input order ----------------
    # The engine's LazyGroupBy::transform (dftu_lazyframe_group_transform):
    # the window kernel PARTITION BY the keys ORDER BY a row index the plan
    # prepends, then the sort back to input order. A null value stays null.

    def _transform(
        self, kind: str, n: int = 0, method: str = "average", ascending: bool = True
    ) -> LazyFrame:
        return self._plan._new(
            _ext.LazyFrame._group_transform(
                self._plan, self._keys, kind, int(n), method, bool(ascending)
            )
        )

    def median(self) -> LazyFrame:
        """The exact median of each numeric column per group (pandas
        ``GroupBy.median``), as :func:`group_quantile` plan steps."""
        return self.quantile(0.5, "midpoint")

    def quantile(self, q: float = 0.5, interpolation: str = "linear") -> LazyFrame:
        """The exact ``q`` quantile of each numeric column per group; the
        interpolation (``linear``, ``nearest``, ``lower``, ``higher`` or
        ``midpoint``) is linear by default (pandas ``GroupBy.quantile``)."""
        return group_quantile(
            self._plan, self._keys, self._value_columns(), float(q), interpolation
        )

    def ffill(self) -> LazyFrame:
        """:meth:`GroupBy.ffill` as a plan step; ``bfill`` likewise."""
        return self._transform("ffill")

    def bfill(self) -> LazyFrame:
        return self._transform("bfill")

    def rolling(self, window: int) -> GroupRolling:
        """:meth:`GroupBy.rolling` as plan steps: ``.sum() .mean() .min()
        .max()`` (the Series-kernel reductions need an eager group-by)."""

        return GroupRolling(self, int(window))

    def _take_rows(self, indices: Sequence[int]) -> LazyFrame:
        return self.take(indices)

    def take(self, indices: Sequence[int]) -> LazyFrame:
        """:meth:`GroupBy.take` as plan steps: the ``nth`` plans of each
        position, concatenated, deduplicated and sorted back to input order."""
        row = free_name("__dftu_group_row__", self._plan.columns)
        indexed = self._plan.with_row_index(row)
        picked = [LazyGroupBy(indexed, self._keys).nth(int(i)) for i in indices]
        if not picked:
            return self._plan.head(0)
        out = picked[0].concat(*picked[1:]) if len(picked) > 1 else picked[0]
        return out.unique(row).sort_by(row).select(*self._plan.columns)

    def sample(self, n: int, seed: int = 0, *, random_state: int | None = None) -> LazyFrame:
        """:meth:`GroupBy.sample` as plan steps: the ``n`` rows per group
        whose salted row hash (``mix64``) ranks lowest, in input order."""
        if random_state is not None:
            seed = random_state
        row, key = free_names(("__dftu_group_row__", "__dftu_hash__"), self._plan.columns)
        indexed = self._plan.with_row_index(row)
        hashed = indexed.with_column(key, (Col(row) + int(seed)).mix64())
        ordered = hashed.sort_by_multi(self._keys + [key])
        picked = LazyGroupBy(ordered, self._keys).head(int(n))
        return picked.sort_by(row).select(*self._plan.columns)

    def resample(self, rule: int | str, on: str | None = None, unit: str = "us") -> GroupResample:
        """:meth:`GroupBy.resample` as a plan: the Int64 time column (the
        index column or ``on``, in ``unit``) floored to its bucket joins the
        keys; each aggregate call is one ``group_by`` over keys + bucket,
        rows by key then time."""
        time = on if on is not None else single_index(self._plan.index_names(), "resample")
        self._plan._resolve("resample")(time)
        if time in self._keys:
            raise ValueError(f"resample: {time!r} is a group key")
        every = rule_to_units(rule, unit)
        bucket = ((Col(time) / every).floor() * every).cast("int64")
        grouped = LazyGroupBy(self._plan.with_column(time, bucket), self._keys + [time])
        return GroupResample(grouped, self._keys + [time])

    # -- the rest of the pandas GroupBy surface, as streaming compositions ----
    def _value_columns(self, agg: str = "sum") -> list[str]:
        return [s[1] for s in _ext.LazyFrame._reduce_specs(self._plan, agg, self._keys)]

    def pipe(
        self,
        func: Callable[Concatenate[LazyGroupBy, _P], _R],
        *args: _P.args,
        **kwargs: _P.kwargs,
    ) -> _R:
        return func(self, *args, **kwargs)

    def get_group(self, key: GroupKey) -> LazyFrame:
        """The rows of one group, by its key value (a tuple for several
        keys), in input order."""
        if not self._keys:
            raise ValueError("get_group: the group-by has no keys")
        return self._plan.set_index(self._keys).loc[key, :]

    def nunique(self) -> LazyFrame:
        """Distinct present values per group and non-key column, exact: a
        group-by over the keys plus the column, then a count per key."""
        out: LazyFrame | None = None
        for c in [n for n in self._plan.columns if n not in self._keys]:
            pairs = LazyGroupBy(self._plan.filter(col(c).is_not_null()), self._keys + [c]).size()
            counts = pairs.group_by(self._keys).agg(f"count::{c}")
            out = counts if out is None else out.join(counts, on=self._keys)
        if out is None:
            raise ValueError("nunique: no columns besides the keys")
        return out

    def sem(self) -> LazyFrame:
        """Standard error of the mean per group: ``std / sqrt(count)``."""
        cols = self._value_columns("std")
        counted = dict(zip(cols, free_names((f"__dftu_n_{c}__" for c in cols), self._plan.columns)))
        specs = [f"std:{c}:{c}" for c in cols] + [f"count_valid:{c}:{counted[c]}" for c in cols]
        out = self.agg(*specs)
        for c in cols:
            out = out.with_column(c, col(c) / col(counted[c]).cast("float64").sqrt())
        return out.select(*(self._keys + cols))

    def any(self) -> LazyFrame:
        """Per group and numeric column: whether any value is non-zero
        (``all`` likewise)."""
        return self._truth("max")

    def all(self) -> LazyFrame:
        return self._truth("min")

    def _truth(self, agg: str) -> LazyFrame:
        cols = self._value_columns("sum")
        plan = self._plan
        for c in cols:
            plan = plan.with_column(c, (col(c).cast("float64") != 0).cast("int64"))
        out = plan.group_by(self._keys).agg(*[f"{agg}:{c}:{c}" for c in cols])
        for c in cols:
            out = out.with_column(c, col(c) != 0)
        return out

    def idxmax(self) -> LazyFrame:
        """Per group and numeric column: the row position of the maximum
        (``idxmin`` likewise); the index label (as its string repr) when one
        index column is set."""
        return self._arg("argmax")

    def idxmin(self) -> LazyFrame:
        return self._arg("argmin")

    def _arg(self, op: str) -> LazyFrame:
        plan = self._plan
        label = free_name("__dftu_pos__", plan.columns)
        index = plan.index_names()
        if len(index) == 1:
            label = index[0]
        else:
            plan = plan.with_row_index(label)
        cols = self._value_columns("sum")
        out = plan.group_by(self._keys).agg(*[f"{op}:{label}:{c}:{c}" for c in cols])
        # The arg aggregates report the label's repr (a string); a row
        # position parses back to Int64 (a set index keeps its own type only
        # when it is numeric, which the collect-time cast decides).
        if len(index) != 1:
            for c in cols:
                out = out.with_column(c, col(c).cast("int64"))
        return out

    def ohlc(self) -> LazyFrame:
        """Per group and numeric column: ``<c>_open`` / ``_high`` / ``_low`` /
        ``_close`` (first, max, min, last)."""
        specs: list[str] = []
        for c in self._value_columns("sum"):
            specs += [
                f"first:{c}:{c}_open",
                f"max:{c}:{c}_high",
                f"min:{c}:{c}_low",
                f"last:{c}:{c}_close",
            ]
        return self.agg(*specs)

    def describe(self) -> LazyFrame:
        """Per group and numeric column: ``<c>_count`` / ``_mean`` / ``_std``
        / ``_min`` / ``_25%`` / ``_50%`` / ``_75%`` / ``_max`` (the quartiles
        exact, through :meth:`quantile`), keyed groups only."""
        if not self._keys:
            raise ValueError("describe: a plan needs group keys to join the quartiles")
        specs: list[str] = []
        cols = self._value_columns("sum")
        for c in cols:
            specs += [
                f"count_valid:{c}:{c}_count",
                f"mean:{c}:{c}_mean",
                f"std:{c}:{c}_std",
                f"min:{c}:{c}_min",
                f"max:{c}:{c}_max",
            ]
        out = self.agg(*specs)
        for q in (0.25, 0.5, 0.75):
            names = {c: f"{c}_{int(q * 100)}%" for c in cols}
            out = out.join(self.quantile(q).rename(names), on=self._keys)
        order = [*self._keys]
        for c in cols:
            order += [
                f"{c}_{s}" for s in ("count", "mean", "std", "min", "25%", "50%", "75%", "max")
            ]
        return out.select(*order)

    def value_counts(self, ascending: bool = False) -> LazyFrame:
        """Distinct rows of the non-key columns within each group with their
        count, most frequent first."""
        cols = [c for c in self._plan.columns if c not in self._keys]
        if "count" in self._keys or "count" in cols:
            raise ValueError("a column named 'count' clashes with the value_counts output column")
        plan = self._plan
        for c in cols:
            plan = plan.filter(col(c).is_not_null())
        out = LazyGroupBy(plan, self._keys + cols).agg(Agg("count", None, "count"))
        return out.sort_values(
            self._keys + ["count"], ascending=[True] * len(self._keys) + [ascending]
        )

    def transform(self, func: str) -> LazyFrame:
        """A group aggregate (``"mean"``, ``"sum"``, ...) broadcast back to
        every row of its group, one column per numeric non-key column, rows
        in input order (a join of the group result back on the keys)."""

        agg = PANDAS_AGG_NAMES.get(func, func)
        cols = self._value_columns(agg)
        row, *temps = free_names(
            ("__dftu_row__", *(f"__dftu_t_{c}__" for c in cols)), self._plan.columns
        )
        held = dict(zip(cols, temps))
        indexed = self._plan.with_row_index(row)
        grouped = indexed.group_by(self._keys, dropna=self._dropna).agg(
            *[f"{agg}:{c}:{held[c]}" for c in cols]
        )
        if not self._keys:
            raise ValueError("transform: the group-by has no keys; use reduce")
        # A null key is a group of its own when dropna is off, as in pandas.
        joined = indexed.join(grouped, on=self._keys, nulls_equal=True).sort_by(row)
        for c in cols:
            joined = joined.with_column(c, col(held[c]))
        return joined.select(*cols)

    # -- user functions, traced into the plan (no Python tier on a plan) -------
    def apply(self, func: Callable[[LazyFrame], object]) -> LazyFrame:
        """:meth:`GroupBy.apply` as plan steps: the function is traced once on
        a symbolic group; an aggregate or an expression over aggregates gives
        the keys + ``value`` plan, a row expression the ``value`` column per
        input row. A body the trace cannot follow is refused (a plan has no
        Python tier)."""

        traced = trace_group(func, self._plan.columns, "LazyGroupBy.apply")
        if traced is None:
            raise TypeError("apply: the group function could not be traced into the plan")
        if isinstance(traced, Agg):
            return self.agg(traced.alias("value"))
        assert isinstance(traced, Expr)
        if not has_agg_leaf(traced):
            return self._plan.with_column("value", traced).select("value")
        rewritten, aggs = split_aggs(traced, self._plan.columns)
        row_cols = [c for c in collect_columns(traced) if c in self._plan.columns]
        if not row_cols:
            refuse_value_key(self._keys)
            grouped = self.agg(*aggs)
            return grouped.with_column("value", rewritten).select(*(self._keys + ["value"]))
        if not self._keys:
            raise TypeError(
                "apply: a row expression over whole-plan aggregates needs keys on a plan"
            )
        row = free_name("__dftu_row__", [*self._plan.columns, *(a.out for a in aggs)])
        indexed = self._plan.with_row_index(row)
        grouped = LazyGroupBy(indexed, self._keys, dropna=self._dropna).agg(*aggs)
        joined = indexed.join(grouped, on=self._keys, nulls_equal=True).sort_by(row)
        return joined.with_column("value", rewritten).select("value")

    def filter(self, func: Callable[[LazyFrame], object]) -> LazyFrame:
        """:meth:`GroupBy.filter` as plan steps: the groups whose traced
        condition over aggregates holds, rows in input order."""

        traced = trace_group(func, self._plan.columns, "LazyGroupBy.filter")
        if traced is None:
            raise TypeError("filter: the group function could not be traced into the plan")
        if isinstance(traced, Agg):
            traced = AggLeaf(traced) != 0
        assert isinstance(traced, Expr)
        if not has_agg_leaf(traced) or [
            c for c in collect_columns(traced) if c in self._plan.columns
        ]:
            raise TypeError("filter: the group function must return a condition over aggregates")
        rewritten, aggs = split_aggs(traced, self._plan.columns)
        if not self._keys:
            raise TypeError("filter: the group-by has no keys; use LazyFrame.filter")
        keep = self.agg(*aggs).filter(rewritten).select(*self._keys)
        row = free_name("__dftu_row__", self._plan.columns)
        indexed = self._plan.with_row_index(row)
        schema = self._plan.columns
        return indexed.join(keep, on=self._keys, nulls_equal=True).sort_by(row).select(*schema)


class _WaitingGrouping:
    """The group-by, the rolling window or the resample of a plan that holds
    columns its data names: each method is a plan step that makes it on the
    frame the plan collects to, once it runs, and calls the method there, so a
    column, a dtype and an index are those the eager frame gives."""

    __slots__ = ("_plan", "_calls", "_names")

    def __init__(
        self,
        plan: LazyFrame,
        calls: tuple[tuple[str, tuple[object, ...], Mapping[str, object]], ...],
        names: Iterable[str],
    ) -> None:
        self._plan = plan
        self._calls = owned(calls[0][0], calls)
        self._names = frozenset(names)

    @property
    def keys(self) -> list[str]:
        """The key names of the eager group-by: a group-by, and a resample of
        one with its time column last. A rolling window and a resample of a
        plan have none."""
        root, args, _ = self._calls[0]
        names = _group_key_names(args[0]) if root == "group_by" else None
        if names is None or len(self._calls) > 2:
            raise AttributeError("keys")
        if len(self._calls) == 1:
            return names
        kind, window_args, window_kwargs = self._calls[1]
        if kind != "resample":
            raise AttributeError("keys")
        rule = window_args[0] if window_args else window_kwargs.get("rule")
        on = window_args[1] if len(window_args) > 1 else window_kwargs.get("on")
        time = [on] if on is not None else self._plan.index_names()
        if on is None and not time:
            time = getattr(self._plan, "_index_hint", None) or []
        # The group-by the eager frame makes refuses a rule it cannot read, a
        # time column that is not there, and one that is a key.
        listed = _ext.LazyFrame.schema(self._plan)
        if (
            len(time) != 1
            or type(time[0]) is not str
            or time[0] in names
            or (listed and time[0] not in listed)
            or not _is_rule(rule)
        ):
            raise AttributeError("keys")
        return [*names, time[0]]

    def __getattr__(self, name: str) -> Callable[..., object]:
        if name.startswith("_") or name not in self._names:
            raise AttributeError(name)
        root = self._calls[0][0]

        def call(*args: Any, **kwargs: Any) -> object:  # noqa: ANN401
            calls = (*self._calls, (name, args, kwargs))
            if root == "group_by" and name in _WINDOWS:
                return _WaitingGrouping(self._plan, calls, _WINDOWS[name]())
            return self._plan._later_frame(
                root + "." + name,
                _grouping_step,
                (calls,),
                names_of=_grouping_names if name in ("agg", "aggregate") else None,
            )

        return call


def _methods(*classes: type) -> frozenset[str]:
    """The public methods of ``classes``: the names of a plan that waits can
    call. A property such as ``keys`` is no method, and a stand-in that calls
    for it would hide the value the eager object gives."""
    return frozenset(
        n
        for cls in classes
        for n in dir(cls)
        if not n.startswith("_") and callable(getattr(cls, n))
    )


def _group_methods() -> frozenset[str]:
    return _methods(LazyGroupBy)


def _rolling_methods() -> frozenset[str]:
    return _methods(GroupRolling)


# The methods of a group-by that make an object to call a method of, and the
# methods of that object.
_WINDOWS = {"rolling": _rolling_methods, "resample": _group_methods}


def lazy(frame: DataFrame) -> LazyFrame:
    """Free-function form of :meth:`DataFrame.lazy`."""
    return frame.lazy()


def concat(plans: Sequence[LazyFrame | TraceViewer | DataFrame]) -> LazyFrame:
    """One plan that yields every row of each of ``plans`` in turn (UNION ALL).
    A frame joins as its plan and a trace viewer by its plan. All plans must
    share a schema; nothing runs until the result is collected or sunk, and the
    result streams each plan in turn."""
    items = list(plans)
    if not items:
        raise ValueError("concat() needs at least one plan")
    first, *rest = (
        p.lazy() if hasattr(p, "lazy") and not isinstance(p, LazyFrame) else p for p in items
    )
    return _as_plan(first).concat(*[_as_plan(p) for p in rest])


def scan_file(path: str, index_dir: str = "", format: str = "") -> LazyFrame:
    """A plan over the file at ``path``, read by the reader that claims it (the
    one with the highest probe score for the file): a plugin file format, or
    the built-in trace reader (``"jsonl"``) for gzip and JSON-lines files.

    ``format`` names the reader and nothing is probed; an unknown name raises
    ``DFTUtilsValueError`` listing the known ones.

    Nothing is read until :meth:`LazyFrame.collect`, which returns the error of
    a file no reader claims (``no format claims <path>``), of two readers that
    tie, or of the winning reader's own open failure. Use it to read a format
    a plugin added.

    ``index_dir`` is the index directory an :class:`Indexer` built for the file
    (``Indexer([path], index_dir=...)``); the scan skips the chunks that index
    proves hold no matching row. Empty means the index beside the file. A file
    with no index, or one that changed since it was indexed, is read whole.
    """
    return _ext.scan_file(path, index_dir, format)


_ALL_ROWS = (1 << 63) - 1

T = TypeVar("T")


class LazyResult(Generic[T]):
    """A lazy value that is not one frame: the plans it reads and the step
    that turns their frames into the value. :meth:`collect` runs it; pass it
    to :func:`collect_all` to run its plans with others', so plans over the
    same trace share one scan."""

    __slots__ = ("_plans", "_finish")

    def __init__(
        self,
        plans: Sequence[LazyFrame | TraceViewer],
        finish: Callable[[list[DataFrame]], T],
    ) -> None:
        self._plans = list(plans)
        self._finish = finish

    def collect(self) -> T:
        return collect_all([self])[0]

    def __repr__(self) -> str:
        return f"<{type(self).__name__} over {len(self._plans)} plan(s)>"


class LazyScalar(LazyResult[object]):
    """One value from a plan, such as ``tv["dur"].mean()``; :meth:`collect`
    returns the Python value (``None`` for a null)."""

    __slots__ = ()

    def __init__(self, plan: LazyFrame) -> None:
        super().__init__([plan], _first_value)


def _first_value(frames: list[DataFrame]) -> object:
    frame = frames[0]
    if frame.height == 0:
        return None
    return next(iter(frame.to_dict().values()))[0]


class BoundColumn(Col):
    """A column expression bound to the plan it came from, as ``lf["dur"]``.
    It is an ordinary column expression in a filter or a projection; its
    reductions run over that plan and return a :class:`LazyScalar`."""

    __slots__ = ("_frame",)

    def __init__(self, name: str, frame: LazyFrame) -> None:
        super().__init__(name)
        self._frame = frame

    def _scalar(self, agg: Agg) -> LazyScalar:
        return LazyScalar(self._frame.select(agg.alias("value")))

    def sum(self) -> LazyScalar:
        return self._scalar(Col(self.name).sum())

    def mean(self) -> LazyScalar:
        return self._scalar(Col(self.name).mean())

    def min(self) -> LazyScalar:
        return self._scalar(Col(self.name).min())

    def max(self) -> LazyScalar:
        return self._scalar(Col(self.name).max())

    def var(self) -> LazyScalar:
        return self._scalar(Col(self.name).var())

    def std(self) -> LazyScalar:
        return self._scalar(Col(self.name).std())

    def first(self) -> LazyScalar:
        return self._scalar(Col(self.name).first())

    def last(self) -> LazyScalar:
        return self._scalar(Col(self.name).last())

    def count(self) -> LazyScalar:
        return self._scalar(Agg("count_valid", Col(self.name)))


@overload
def collect_all(roots: Sequence[LazyFrame | TraceViewer]) -> list[DataFrame]: ...
@overload
def collect_all(roots: Sequence[LazyResult[T]]) -> list[T]: ...
@overload
def collect_all(
    roots: Sequence[LazyFrame | TraceViewer | LazyResult[T]],
) -> list[DataFrame | T]: ...
def collect_all(
    roots: Sequence[LazyFrame | TraceViewer | LazyResult[T]],
) -> list[DataFrame] | list[T] | list[DataFrame | T]:
    """Collect every root, one result per root in input order: a
    :class:`DataFrame` for a ``LazyFrame``, the value for a
    :class:`LazyResult`. Plans over the same trace base share one scan; any
    other plan collects as :meth:`LazyFrame.collect` would."""
    plans: list[LazyFrame | TraceViewer] = []
    for root in roots:
        plans.extend(root._plans if isinstance(root, LazyResult) else [root])
    runtime = next((p._runtime for p in plans if p._runtime is not None), None)
    native = [p.lazy() if isinstance(p, _ext.TraceViewer) else p for p in plans]
    frames = _ext.collect_all(native, runtime) if native else []
    out: list[DataFrame | T] = []
    at = 0
    for root in roots:
        if isinstance(root, LazyResult):
            n = len(root._plans)
            out.append(root._finish(frames[at : at + n]))
            at += n
        else:
            out.append(frames[at])
            at += 1
    return out


_install_aliases("LazyFrame", LazyFrame)
_install_aliases("LazyGroupBy", LazyGroupBy)
_ext._bind_types(LazyFrame=LazyFrame)
