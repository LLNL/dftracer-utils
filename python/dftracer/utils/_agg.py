# SPDX-License-Identifier: MIT
"""The aggregate builders: ``count()``, user-defined aggregates (``udaf``), the
pandas ``agg`` argument forms and the helpers that name and split the
aggregates of a ``select`` or a group-by. The :class:`~dftracer.utils.Agg`
class itself is in the expression module, because ``Expr`` builds it."""

from __future__ import annotations

import copy
from typing import (
    TYPE_CHECKING,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    NamedTuple,
    Protocol,
    Sequence,
    Tuple,
    Union,
)

from . import dftracer_utils_ext as _ext
from ._expr import (
    AGG_CODE,
    Agg,
    AggLeaf,
    Col,
    ColumnOpNode,
    Expr,
    Lit,
    Named,
    SelectItem,
    check_quantile,
    collect_columns,
    emit_ast,
    wrap,
)
from .errors import DFTUtilsValueError

# An aggregate as the engine reads it: (op, column, out, by, param, interp, form).
AggTuple = Tuple[str, str, str, str, float, int, int]

if TYPE_CHECKING:
    from ._dataframe import DataFrame
    from ._lazyframe import LazyFrame


class NamedAggLike(Protocol):
    """``pandas.NamedAgg``: a column and the name of its aggregate."""

    @property
    def column(self) -> str: ...
    @property
    def aggfunc(self) -> str: ...


#: A pandas ``agg`` argument: a name, an ``Agg``, an aliased expression over
#: aggregates, a list of them, or a dict from column to a name, an ``Agg`` or a
#: list of names. An ``Expr`` without ``.alias`` is refused when it runs.
AggForm = Union[
    str,
    Agg,
    Expr,
    Named,
    Sequence[Union[str, Agg, Expr, Named]],
    Mapping[str, Union[str, Agg, Sequence[str]]],
]
#: A keyword ``agg(out=...)``: ``("column", name)``, ``NamedAgg``, an ``Agg``
#: or an expression over aggregates.
AggKeyword = Union[Agg, Expr, Named, Tuple[str, str], NamedAggLike]


def select_aggs(items: Sequence[SelectItem]) -> list[Agg]:
    """The aggregates of a ``select(col("a").sum(), ...)``, named as polars
    names them: an unaliased aggregate of a bare column is output under that
    column's name; two outputs under one name are refused."""
    out: list[Agg] = []
    seen: set[str] = set()
    for item in items:
        if not isinstance(item, Agg):
            raise TypeError("select: mix of aggregates and columns")
        if item._out is None and isinstance(item.value, Col):
            item = item.alias(item.value.name)
        if item.out in seen:
            raise ValueError(f"select: two outputs named {item.out!r}; use .alias(name)")
        seen.add(item.out)
        out.append(item)
    return out


def free_name(base: str, taken: Collection[str]) -> str:
    """``base``, or ``base`` with ``_`` appended until no name in ``taken`` holds it."""
    while base in taken:
        base += "_"
    return base


def free_names(bases: Iterable[str], taken: Collection[str]) -> list[str]:
    """One free name for each of ``bases`` (see :func:`free_name`), apart from
    ``taken`` and from each other."""
    used = set(taken)
    out = []
    for base in bases:
        out.append(free_name(base, used))
        used.add(out[-1])
    return out


def split_aggs(expr: Expr, taken: Collection[str] = ()) -> tuple[Expr, list[Agg]]:
    """The expression with every aggregate leaf replaced by a column
    reference ``__dftu_agg_<i>__`` that is not in ``taken``, and the
    aggregates so aliased, in order."""
    aggs: list[Agg] = []
    n = 0

    def rewrite(e: Expr) -> Expr:
        nonlocal n
        if isinstance(e, AggLeaf):
            while f"__dftu_agg_{n}__" in taken:
                n += 1  # a user output or key holds that name
            aggs.append(e.agg.alias(f"__dftu_agg_{n}__"))
            n += 1
            return Col(aggs[-1].out)
        if isinstance(e, Col) or isinstance(e, Lit):
            return e
        node = copy.copy(e)
        for key, value in list(vars(node).items()):
            if isinstance(value, Expr):
                setattr(node, key, rewrite(value))
        if isinstance(node, ColumnOpNode) and node.spec.column2 is not None:
            spec = copy.copy(node.spec)
            spec.column2 = rewrite(node.spec.column2)
            node.spec = spec
        return node

    return rewrite(expr), aggs


def _operands(expr: Expr) -> Iterator[Expr]:
    yield from (v for v in vars(expr).values() if isinstance(v, Expr))
    if isinstance(expr, ColumnOpNode) and expr.spec.column2 is not None:
        yield expr.spec.column2


def has_agg_leaf(expr: Expr) -> bool:
    return isinstance(expr, AggLeaf) or any(has_agg_leaf(e) for e in _operands(expr))


# The column ops that give one value from one row, so they mean the same over
# the aggregated frame as inside each group.
_ROWWISE_COLUMN_OPS = frozenset(
    f"dftu.series.{op}{form}" for op in ("pow", "floordiv", "mod") for form in ("", "_scalar")
) | {f"dftu.series.{op}_or_zero{form}" for op in ("floordiv", "mod") for form in ("", "_scalar")}


def _check_computed(name: str, expr: Expr) -> None:
    if not has_agg_leaf(expr):
        raise TypeError(f"agg: {name!r} has no aggregate")
    outside = collect_columns(expr)
    if outside:
        raise TypeError(f"agg: {name!r} reads the column {outside[0]!r} outside an aggregate")
    pending = [expr]
    while pending:
        node = pending.pop()
        if isinstance(node, ColumnOpNode) and node.spec.op not in _ROWWISE_COLUMN_OPS:
            raise TypeError(
                f"agg: {name!r}: {node.spec.op} is not taken over aggregates; "
                "apply it to the aggregated frame"
            )
        pending.extend(_operands(node))


class Computed(NamedTuple):
    """An ``agg`` output computed from aggregates: ``expr`` reads the columns
    ``hidden``, which the group-by makes first."""

    name: str
    expr: Expr
    hidden: Sequence[str]


def lower_computed(
    flat: Sequence[str | Agg | Named], keys: Sequence[str] = ()
) -> tuple[list[str | Agg], list[Computed]]:
    """``flat`` with each aliased expression over aggregates replaced, in
    place, by its aggregates under hidden names that no key or output holds,
    and what to compute from them."""
    specs: list[str | Agg] = []
    computed: list[Computed] = []
    taken = set(keys)
    outs = [item.name if isinstance(item, Named) else to_agg(item).out for item in flat]
    for out in outs:
        if "\0" in out:
            raise ValueError(f"agg: the output name {out!r} holds a NUL character")
    taken.update(outs)
    for item in flat:
        if not isinstance(item, Named):
            specs.append(item)
            continue
        _check_computed(item.name, item.expr)
        expr, aggs = split_aggs(item.expr, taken)
        taken.update(a.out for a in aggs)
        specs.extend(aggs)
        computed.append(Computed(item.name, expr, [a.out for a in aggs]))
    return specs, computed


def check_unique_outputs(aggs: Iterable[Agg], keys: Collection[str] = ()) -> None:
    """Refuse two aggregates under one output name, or one under a key's name,
    which the group-by would otherwise give as one column or two of the same name."""
    seen: set[str] = set()
    for a in aggs:
        if a.out in keys:
            raise DFTUtilsValueError(
                f"agg: the output name {a.out!r} is a group key; give the aggregate another name"
            )
        if a.out in seen:
            raise ValueError(f"agg: two outputs named {a.out!r}; use .alias(name)")
        seen.add(a.out)


def computed_order(columns: Sequence[str], computed: Sequence[Computed]) -> list[str]:
    """The result columns: the grouped ``columns`` with each computed name in
    place of its hidden aggregates; two outputs under one name are refused."""
    first = {c.hidden[0]: c.name for c in computed}
    hidden = {h for c in computed for h in c.hidden}
    order = [first.get(c, c) for c in columns if c in first or c not in hidden]
    seen: set[str] = set()
    for name in order:
        if name in seen:
            raise ValueError(f"agg: two outputs named {name!r}; use .alias(name)")
        seen.add(name)
    return order


class Udaf:
    """A registered user-defined aggregate, called over expressions inside
    ``group_by(...).agg``: ``udaf["p50"](col("dur"))`` is the :class:`Agg` that
    runs ``p50`` per group. The engine looks the name up when the group-by runs,
    so the plugin that registered it must still be loaded then."""

    __slots__ = ("_name", "_handle", "_min_args", "_max_args", "_flags")

    def __init__(
        self, name: str, handle: _ext._UdafHandle, min_args: int, max_args: int, flags: int
    ) -> None:
        self._name = name
        self._handle = handle
        self._min_args = min_args
        self._max_args = max_args
        self._flags = flags

    @property
    def name(self) -> str:
        return self._name

    @property
    def min_args(self) -> int:
        return self._min_args

    @property
    def max_args(self) -> int:
        return self._max_args

    @property
    def flags(self) -> int:
        """The ``DFTU_AGG_*`` flag bits the UDAF registered with."""
        return self._flags

    def __call__(self, *args: Expr) -> Agg:
        if not self._min_args <= len(args) <= self._max_args:
            want = (
                str(self._min_args)
                if self._min_args == self._max_args
                else f"{self._min_args} to {self._max_args}"
            )
            raise TypeError(f"udaf {self._name!r} takes {want} arguments, got {len(args)}")
        return UdafAgg(self._name, self._handle, tuple(wrap(a) for a in args))

    def __repr__(self) -> str:
        return f"Udaf({self._name!r})"


class _UdafRegistry(Mapping[str, Udaf]):
    """The registered user-defined aggregates by name, read only:
    ``udaf[name]``, ``udaf.get(name)``, ``name in udaf``, iteration and ``len``.
    An unknown name raises ``KeyError`` here, not when an aggregate runs."""

    def __getitem__(self, name: str) -> Udaf:
        if not isinstance(name, str):
            raise KeyError(name)
        try:
            handle, min_args, max_args, flags = _ext.udaf_lookup(name)
        except LookupError:
            raise KeyError(name) from None
        return Udaf(name, handle, min_args, max_args, flags)

    def __iter__(self) -> Iterator[str]:
        return iter(_ext.udaf_names())

    def __len__(self) -> int:
        return len(_ext.udaf_names())

    def __repr__(self) -> str:
        return f"udaf({list(self)!r})"


udaf: Mapping[str, Udaf] = _UdafRegistry()


class UdafAgg(Agg):
    """A call of a registered UDAF over ``args``; the group-by finds the UDAF
    again by ``name``."""

    def __init__(
        self,
        name: str,
        handle: _ext._UdafHandle,
        args: tuple[Expr, ...],
        out: str | None = None,
    ) -> None:
        super().__init__("udaf", args[0] if args else None, out)
        self.name = name
        self.handle = handle
        self.args = args

    def alias(self, name: str) -> Agg:
        return UdafAgg(self.name, self.handle, self.args, name)

    @property
    def out(self) -> str:
        if self._out is not None:
            return self._out
        if self.args and isinstance(self.args[0], Col):
            return f"{self.name}_{self.args[0].name}"
        return self.name

    def _spec(self, names: list[str]) -> tuple[object, ...]:
        asts: list[list[tuple[object, ...]]] = []
        for arg in self.args:
            ast: list[tuple[object, ...]] = []
            emit_ast(arg, names.index, ast)
            asts.append(ast)
        return (
            AGG_CODE["udaf"],
            asts[0] if asts else None,
            self.out,
            0.0,
            None,
            (self.name, asts[1:]),
        )


def count() -> Agg:
    """The group row count (``count()`` -> column ``count``)."""
    return Agg("count", None)


def to_agg(spec: str | Agg) -> Agg:
    if isinstance(spec, Agg):
        return spec
    if isinstance(spec, str):
        return _agg_from_string(spec)
    raise TypeError(f"agg spec must be an Agg or string, got {type(spec).__name__}")


_INTERPOLATION_NAMES = ("linear", "nearest", "lower", "higher", "midpoint")


def _agg_from_string(spec: str) -> Agg:
    """``op[:column[:out[:by[:param[:interp[:form]]]]]]``. The engine reads a
    spec of 4 or more fields, so both give the same output name and numbers;
    a shorter one may name an op only Python knows, such as ``NUNIQUE_OP``."""
    if "\0" in spec:
        raise ValueError(f"agg spec {spec!r} holds a NUL character")
    parts = spec.split(":")
    if len(parts) == 1:
        return Agg(spec, None, spec)  # e.g. "count"
    if len(parts) <= 3:
        op, name = parts[0], parts[1]
        out = parts[2] if len(parts) == 3 else f"{op}_{name}"
        # Only a row count may leave its column empty, as the engine reads it.
        return Agg(op, None if op == "count" and not name else Col(name), out)
    op, column, out, by, param, interp, form = _ext._agg_spec(spec)
    return Agg(
        op,
        None if column is None or (op == "count" and not column) else Col(column),
        out,
        param,
        None if by is None else Col(by),
        _INTERPOLATION_NAMES[interp],
        bool(form),
    )


# The pandas aliases for the engine's one-column aggregates, as ``agg("x")``,
# ``agg(["x", ...])``, ``agg({"col": "x"})`` and ``agg(out=("col", "x"))``
# name them. ``median`` is the engine's exact quantile at 0.5. ``nunique`` has
# no exact engine aggregate (``distinct`` is a sketch), so it lowers to
# NUNIQUE_OP, which the eager group-by counts exactly and a plan refuses.
PANDAS_AGG_NAMES = {
    "count": "count_valid",
    "size": "count",
    "skew": "skew_unbiased",
    "kurt": "kurt_unbiased",
}

NUNIQUE_OP = "__dftu_nunique__"

# The engine aggregate whose eligible columns a pandas name broadcasts over.
_ELIGIBLE_AS = {"median": "mean", "nunique": "count_valid"}


def _agg_op_name(name: str) -> str:
    if name == "quantile":
        raise ValueError(
            "agg('quantile'): a quantile needs its level; spell it "
            "col(...).quantile(q, 'linear'), or use the group-by method .quantile(q)"
        )
    return _ELIGIBLE_AS.get(name) or PANDAS_AGG_NAMES.get(name, name)


def _named_agg(column: str, name: str, out: str) -> Agg:
    """``(column, name)`` as an :class:`Agg` under ``out``, pandas dict / tuple
    style: ``name`` is an engine aggregate or one of its pandas aliases."""
    if name == "median":
        return Agg("quantile", Col(column), out, param=0.5, interpolation="midpoint")
    if name == "nunique":
        return Agg(NUNIQUE_OP, Col(column), out)
    op = _agg_op_name(name)
    if op == "count":
        return Agg("count", None, out)
    return Agg(op, Col(column), out)


def reduce_tuples(frame: DataFrame | LazyFrame, agg: str, keys: Sequence[str]) -> list[AggTuple]:
    """The group-by spec tuples of the engine aggregate ``agg`` over the
    non-key columns of ``frame``, a frame or a plan."""
    if isinstance(frame, _ext.LazyFrame):
        return _ext.LazyFrame._reduce_specs(frame, agg, list(keys))
    return _ext.DataFrame._reduce_specs(frame, agg, list(keys))


def reduce_specs(frame: DataFrame | LazyFrame, agg: str, keys: Sequence[str]) -> list[Agg]:
    """:func:`reduce_tuples` as ``Agg`` objects."""
    return [Agg(op, Col(column), out) for op, column, out, *_ in reduce_tuples(frame, agg, keys)]


def agg_tuple(a: Agg) -> AggTuple | None:
    """``a`` as the engine's spec tuple ``(op, column, out, by, param, interp,
    form)``, or None when it reads an expression or is a UDAF."""
    if isinstance(a, UdafAgg) or not isinstance(a, Agg):
        return None
    if a.value is None and a.op != "count":
        return None
    names = []
    for v in (a.value, a.by):
        if v is None:
            names.append("")
        elif type(v) is Col:
            names.append(v.name)
        else:
            return None
    code = check_quantile(a.param, a.interpolation) if a.op == "quantile" else 0
    return (a.op, names[0], a.out, names[1], float(a.param or 0.0), code, int(a.numpy_form))


def flatten_agg_specs(
    frame: DataFrame | LazyFrame,
    keys: Sequence[str],
    specs: Sequence[AggForm],
    named: Mapping[str, AggKeyword],
) -> list[str | Agg | Named]:
    """The flat ``Agg``, ``"op:column"`` and aliased-expression specs of the
    positional and keyword arguments of an ``agg`` call; at least one is
    required."""
    flat: list[str | Agg | Named] = []
    for spec in specs:
        if isinstance(spec, (Agg, Named)) or (isinstance(spec, str) and ":" in spec):
            flat.append(spec)
        else:
            flat.extend(agg_specs_from_pandas_forms(frame, keys, spec, {}))
    if named:
        flat.extend(agg_specs_from_pandas_forms(frame, keys, None, named))
    if not flat:
        raise TypeError("agg() needs at least one aggregate")
    return flat


def _require_alias(item: object) -> None:
    if isinstance(item, Expr) and has_agg_leaf(item):
        raise TypeError("agg: an expression over aggregates needs .alias(name)")


def agg_specs_from_pandas_forms(
    frame: DataFrame | LazyFrame,
    keys: Sequence[str],
    func: AggForm | None,
    named: Mapping[str, AggKeyword],
) -> list[str | Agg | Named]:
    """Lower the pandas ``agg`` argument forms to engine specs, flat names.
    ``frame`` is a DataFrame or LazyFrame;
    only its ``reduce_specs`` is used.

    - a string: broadcast over every eligible non-key column, each under its
      own name (``agg("sum")``);
    - a list of strings: every (column, name) pair as ``<column>_<name>``;
    - a dict ``{column: name | [names]}`` as ``<column>_<name>`` (a single
      name keeps the column's own name, as pandas does);
    - keywords ``out=("column", name)`` (also ``pd.NamedAgg``);
    - :class:`Agg` expressions, aliased expressions over aggregates and
      ``"op:column"`` strings pass through.
    """
    if func is None and not named:
        raise TypeError("agg() needs at least one aggregate")
    specs: list[str | Agg | Named] = []
    if isinstance(func, str):
        if func in _ELIGIBLE_AS:
            for spec in reduce_tuples(frame, _agg_op_name(func), keys):
                column = spec[1]
                specs.append(_named_agg(column, func, column))
        else:
            specs.extend(reduce_specs(frame, _agg_op_name(func), keys))
    elif isinstance(func, (Agg, Named)):
        specs.append(func)
    elif isinstance(func, dict):
        for column, names in func.items():
            if isinstance(names, (str, Agg)):
                if isinstance(names, Agg):
                    specs.append(names)
                else:
                    specs.append(_named_agg(column, names, column))
            else:
                for name in names:
                    specs.append(_named_agg(column, name, f"{column}_{name}"))
    elif isinstance(func, (list, tuple)):
        for item in func:
            if isinstance(item, (Agg, Named)) or (isinstance(item, str) and ":" in item):
                specs.append(item)
                continue
            _require_alias(item)
            if not isinstance(item, str):
                raise TypeError(f"agg() list items must be names or Agg, got {type(item).__name__}")
            for spec in reduce_tuples(frame, _agg_op_name(item), keys):
                column = spec[1]
                specs.append(_named_agg(column, item, f"{column}_{item}"))
    elif func is not None:
        _require_alias(func)
        raise TypeError(f"agg() takes a name, a list, a dict or an Agg, got {type(func).__name__}")
    for out, named_spec in named.items():
        if isinstance(named_spec, Agg):
            specs.append(named_spec.alias(out))
        elif isinstance(named_spec, Expr):
            specs.append(Named(out, named_spec))
        elif isinstance(named_spec, Named):
            specs.append(Named(out, named_spec.expr))
        elif (
            isinstance(named_spec, tuple)
            and len(named_spec) == 2
            and isinstance(named_spec[1], str)
        ):
            specs.append(_named_agg(str(named_spec[0]), named_spec[1], out))
        elif hasattr(named_spec, "column") and hasattr(named_spec, "aggfunc"):
            specs.append(_named_agg(str(named_spec.column), str(named_spec.aggfunc), out))
        else:
            raise TypeError(f"agg() keyword {out!r} must be (column, name) or an Agg")
    return specs
