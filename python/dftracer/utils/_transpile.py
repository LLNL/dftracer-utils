# SPDX-License-Identifier: MIT
"""Compile a small Python function into a columnar ``Expr``, control flow
included.

The trace tier of ``apply`` runs a function once with a symbolic column, so
it cannot see a Python ``if``. This tier reads the function's source instead
and lowers the AST: ``x if c else y`` and ``if`` / ``elif`` / ``else`` with
``return`` in every arm become a per-row select, ``and`` / ``or`` / ``not``
become the mask operators, ``min`` / ``max`` / ``abs`` / ``int`` / ``float``
and the one-argument ``math`` functions (``sqrt``, ``log1p``, ``sin``, ...)
map to the engine kernels, which give NaN or an infinity outside the domain as
numpy, and a string method on a value maps to the string kernels. Locals
assigned once are inlined; closure and global scalars are constants.

Anything outside that subset raises :class:`DFTUtilsTranspileError` with the exact
construct, so the caller can fall back and say why.
"""

from __future__ import annotations

import ast
import builtins
import enum
import io
import itertools
import keyword
import math
import operator
import sys
import textwrap
import tokenize
import types
import unicodedata
from typing import (
    Any,
    Callable,
    Collection,
    Dict,
    Iterable,
    Iterator,
    Literal,
    Mapping,
    NamedTuple,
    Sequence,
    TypeVar,
    Union,
    cast,
)

from ._convert import missing as is_missing_value
from ._enums import DType, numpy_result_type
from ._eval import ARITH_SYMBOL, COMPARE_NAME, ENGINE_ARITH_SYMBOL
from ._expr import Cast, Expr, Lit, Select, col, lit
from ._series import Series
from .errors import DFTUtilsTranspileError


def _missing(method: str) -> ast.expr:
    raise DFTUtilsTranspileError(f".{method} needs an argument")


# The all-null float64 column `DataFrame.eval` adds to the frame for `where` and `mask`
# without a replacement (the expression language has no null literal).
NULL_COLUMN = "__eval_null__"

# Arithmetic that a constant subtree folds with Python's rules, as pandas eval does.
_FOLD: dict[type, Callable[[Any, Any], Any]] = {
    ast.Add: operator.add,
    ast.Sub: operator.sub,
    ast.Mult: operator.mul,
    ast.Div: operator.truediv,
    ast.FloorDiv: operator.floordiv,
    ast.Mod: operator.mod,
    ast.Pow: operator.pow,
}
_FLIP = {"lt": "gt", "le": "ge", "gt": "lt", "ge": "le", "eq": "eq", "ne": "ne"}
_MATH = {
    **{
        name: name
        for name in (
            "sqrt cbrt log log1p log10 exp expm1 floor ceil trunc"
            " sin cos tan sinh cosh tanh erf erfc degrees radians"
        ).split()
    },
    **{f"a{name}": f"arc{name}" for name in ("sin", "cos", "tan", "sinh", "cosh", "tanh")},
}
_MATH_TESTS = {"isnan": "is_nan", "isinf": "is_infinite", "isfinite": "is_finite"}
# The pandas Series methods that give one value and the arguments each takes. In
# eval text each runs as an engine reduction of the frame, and its value is a
# constant of the line.
_AGGREGATES: dict[str, tuple[str, ...]] = {
    **{name: () for name in "sum mean median count min max prod nunique any all".split()},
    "std": ("ddof",),
    "var": ("ddof",),
    "quantile": ("q",),
}
# The pandas Series methods that read the rows in order and give a column.
_ORDER_METHODS: dict[str, tuple[str, ...]] = {
    "rank": ("method", "ascending"),
    "cumsum": (),
    "cumprod": (),
    "cummax": (),
    "cummin": (),
    "diff": ("periods",),
    "shift": ("periods",),
}
# pandas takes another argument first in these, so ours go by keyword only.
_KEYWORD_ONLY = frozenset({"std", "var", "rank"})
_NULL_TESTS = {"isna": True, "isnull": True, "notna": False, "notnull": False}  # True: is missing
_STR_MAP = {
    "lower": "lower",
    "upper": "upper",
    "strip": "strip",
    "lstrip": "lstrip",
    "rstrip": "rstrip",
}


def source_node(func: Callable[..., object]) -> ast.AST:
    """The ``FunctionDef`` or ``Lambda`` node of ``func``'s own source."""
    try:
        import inspect

        src = textwrap.dedent(inspect.getsource(func))
    except (OSError, TypeError) as e:
        raise DFTUtilsTranspileError(f"no source available ({e})") from None
    try:
        tree = ast.parse(src)
    except SyntaxError:
        # A lambda inside a larger expression: the line does not parse alone.
        # Wrap so the lambda's own text is what we look at.
        try:
            tree = ast.parse("(" + src.strip() + ")")
        except SyntaxError as e:
            raise DFTUtilsTranspileError(f"source does not parse alone ({e.msg})") from None
    code = getattr(func, "__code__", None)
    if code is None:
        raise DFTUtilsTranspileError("not a plain Python function")
    argnames = list(code.co_varnames[: code.co_argcount])
    fname = str(getattr(func, "__name__", "<lambda>"))
    if fname != "<lambda>":
        for node in ast.walk(tree):
            if isinstance(node, ast.FunctionDef) and node.name == fname:
                return node
        raise DFTUtilsTranspileError(f"function {fname!r} not found in its source")
    lambdas = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Lambda) and [a.arg for a in node.args.args] == argnames
    ]
    if len(lambdas) != 1:
        raise DFTUtilsTranspileError(
            "several lambdas with the same arguments share this line; put the function on its own line"
        )
    return lambdas[0]


_MAX_INLINE_DEPTH = 8


# An integer type, an int constant that takes the other side's type, or none.
_IntType = Union[DType, Literal["weak"], None]

# The methods whose result keeps the integer type of the value and of their
# fill or bound arguments, as pandas keeps it on a nullable integer column.
_INT_METHODS = frozenset({"fillna", "abs", "clip", "where", "mask", "round"})


def _int_join(a: _IntType, b: _IntType) -> _IntType:
    """The integer type numpy gives two integer types, None for a float."""
    if a is None or b is None:
        return None
    if isinstance(a, str):
        return b
    if isinstance(b, str):
        return a
    out = numpy_result_type(a, b) or a
    return out if out.is_integer else None


class _Lowering:
    """Lowers one function. ``columns`` makes its single argument a row; else
    ``bound`` maps each parameter name to the expression standing for it (the
    top-level value, or a caller's argument when inlining a callee)."""

    def __init__(
        self,
        func: Callable[..., object] | None,
        node: ast.AST,
        columns: Sequence[str] | None,
        bound: dict[str, Expr] | None = None,
        depth: int = 0,
        int_inputs: dict[str, bool] | None = None,
        bound_int: dict[str, bool] | None = None,
        consts: dict[str, Any] | None = None,
        kinds: dict[str, str] | None = None,
        shown: dict[str, str] | None = None,
        wide_text: Sequence[str] = (),
        unsigned: Sequence[str] = (),
        int_types: dict[str, DType] | None = None,
        masked_ints: Sequence[str] = (),
        any_row: Callable[[Expr], bool] | None = None,
        null_cols: Sequence[str] = (),
        nullable_cols: Sequence[str] = (),
        nan_cols: Sequence[str] = (),
        numpy_cols: Sequence[str] = (),
        str_cols: Sequence[str] = (),
        evaluate: Callable[[Expr], Series] | None = None,
        has_values: bool = True,
    ) -> None:
        self.func = func
        # The value of an expression on the eval frame, which an aggregate reduces.
        self.evaluate = evaluate
        self.reduced: dict[int, int | float | str | None] = {}
        # Whether the text may hold an aggregate, an order method or a value of
        # `math`; without one, no node needs a test for them.
        self.has_values = has_values
        # The ids of the nodes that are or hold an aggregate.
        self.aggregates: set[int] = set()
        if func is None and has_values:
            _note_aggregates(node, self.aggregates)
        # Columns pandas holds as a numpy number dtype, so an integer has no
        # null and a zero divisor makes inf or NaN. A column of a frame made
        # elsewhere is in no set: it keeps the plain integer rules.
        self.numpy_cols = frozenset(numpy_cols)
        # Text columns of the ``str`` dtype: a test of a missing text is False.
        self.str_cols = frozenset(str_cols)
        # Columns pandas holds with an NA (a nullable dtype), and numpy float
        # columns that hold a NaN: a comparison reads the first as NA and the
        # second as False.
        self.nullable_cols = frozenset(nullable_cols)
        self.nan_cols = frozenset(nan_cols)
        # Columns an earlier line made with a null in a numpy integer column,
        # which pandas holds as float64 with a NaN.
        self.null_cols = frozenset(null_cols)
        self.null_calls: dict[int, bool] = {}
        # Whether a Bool expression holds on a row of the eval frame: pandas
        # keeps a numpy integer column whose `where` replaces no row.
        self.any_row = any_row
        self.wide_text = frozenset(wide_text)
        self.unsigned = frozenset(unsigned)
        # Integer columns that hold a null, as only a pandas nullable one can.
        self.masked_ints = frozenset(masked_ints)
        # (Bool expression, error): the caller raises the error when the
        # expression holds on a row of the frame, before it applies the line.
        self.checks: list[tuple[Expr, Exception]] = []
        # The type of each integer input; an input missing here is Int64.
        self.int_types: dict[str, DType] = dict(int_types or {})
        # A source string is pandas eval text and follows pandas on nullable dtypes;
        # a Python function keeps Python's meaning (`"a" in s` is a substring test).
        self.pandas = func is None
        self.kinds: dict[str, str] = dict(kinds or {})
        self.shown: dict[str, str] = dict(shown or {})
        self.node = node
        self.uses_null = False
        self.columns = list(columns) if columns is not None else None
        self.depth = depth
        self.int_inputs: dict[str, bool] = dict(int_inputs or {})
        self.bound_int: dict[str, bool] = dict(bound_int or {})
        self.local_int: dict[str, _IntType] = {}
        args = node.args.args if isinstance(node, (ast.FunctionDef, ast.Lambda)) else []
        names = [a.arg for a in args]
        if columns is not None:
            if len(names) != 1:
                raise DFTUtilsTranspileError("a row function takes exactly one argument")
            self.row_param: str | None = names[0]
            self.bound: dict[str, Expr] = {}
        else:
            self.row_param = None
            if bound is None:
                if len(names) != 1:
                    raise DFTUtilsTranspileError("the function must take exactly one argument")
                bound = {names[0]: col("__x0__")}
                self.bound_int = {names[0]: self.int_inputs.get("__x0__", False)}
            if list(bound) != names:
                raise DFTUtilsTranspileError(
                    f"{getattr(func, '__name__', 'function')} takes {len(names)} argument(s), got {len(bound)}"
                )
            self.bound = dict(bound)
        self.locals: dict[str, Expr] = {}
        self.whole_line = False  # a whole eval line, not a call argument
        if func is None:  # a source string (transpile_expr): only the names it is given
            self.consts: dict[str, Any] = _Consts(consts or {})
        else:
            import inspect

            cv = inspect.getclosurevars(func)
            self.consts = {**cv.globals, **cv.nonlocals}

    # -- entry -----------------------------------------------------------------
    def lower(self) -> Expr:
        if isinstance(self.node, ast.Lambda):
            first = self.columns[0] if self.whole_line and self.columns else None
            flag = self.bool_value(self.node.body) if first is not None else None
            if first is not None and flag is not None:
                # pandas gives one bool; a frame takes it as a column.
                return _constant_mask(self.column(first), flag)
            return self.expr(self.node.body)
        if not isinstance(self.node, ast.FunctionDef):
            raise DFTUtilsTranspileError("not a function")
        body = [s for s in self.node.body if not _is_docstring(s)]
        out = self.block(body)
        if out is None:
            raise DFTUtilsTranspileError("the function has a path with no return")
        return out

    # -- statements ------------------------------------------------------------
    def block(self, stmts: list[ast.stmt]) -> Expr | None:
        """The value a statement list returns, or None if it falls through."""
        for i, s in enumerate(stmts):
            if isinstance(s, ast.Return):
                if s.value is None:
                    raise DFTUtilsTranspileError("a bare return has no value")
                return self.expr(s.value)
            if isinstance(s, ast.Assign):
                if len(s.targets) != 1 or not isinstance(s.targets[0], ast.Name):
                    raise DFTUtilsTranspileError("only `name = value` assignments")
                self.local_int[s.targets[0].id] = self.int_type(s.value)
                self.locals[s.targets[0].id] = self.expr(s.value)
                continue
            if isinstance(s, ast.If):
                cond = self.expr(s.test)
                saved = dict(self.locals)
                then = self.block(s.body)
                self.locals = dict(saved)
                rest = stmts[i + 1 :]
                otherwise = self.block(s.orelse + rest) if s.orelse else self.block(rest)
                self.locals = saved
                if then is None or otherwise is None:
                    raise DFTUtilsTranspileError("every branch of an `if` must return")
                return Select(cond, then, otherwise)
            if isinstance(s, ast.Pass):
                continue
            raise DFTUtilsTranspileError(f"statement {type(s).__name__} has no engine form")
        return None

    # -- expressions -----------------------------------------------------------
    def expr(self, n: ast.expr) -> Expr:
        made = self.call_value(n) if self.has_values else None
        if made is not None:
            return self.made_expr(n, made)
        if isinstance(n, ast.Constant):
            if isinstance(n.value, bool) or not isinstance(n.value, (int, float)):
                raise DFTUtilsTranspileError(f"constant {n.value!r} is not a number")
            return lit(n.value)
        if isinstance(n, ast.Name):
            return self.name(n.id)
        if isinstance(n, ast.Subscript):
            return self.field(n.value, n.slice)
        if isinstance(n, ast.Attribute):
            if isinstance(n.value, ast.Name) and n.value.id == self.row_param:
                return self.column(n.attr)
            if n.attr == "str":
                raise self.bare_str_accessor(n.value)
            raise DFTUtilsTranspileError(f"attribute .{n.attr} is not a row field")
        if isinstance(n, ast.BinOp):
            v = self.constant(n)
            return lit(_int64(v)) if v is not None else self.binop(n)
        if isinstance(n, ast.UnaryOp):
            v = self.constant(n)
            if v is not None:
                return lit(_int64(v))
            if (
                isinstance(n.op, ast.USub)
                and self.pandas
                and self.kind(n.operand) == "bool"
                and self.bool_value(n.operand) is None
            ):
                return ~self.expr(n.operand)  # pandas reads - of a Bool as not
            if isinstance(n.op, ast.USub):
                inner = self.scalar_or_expr(n.operand)
                if isinstance(inner, Expr):
                    t = self.int_type(n.operand)
                    unsigned = (
                        isinstance(t, DType) and t.int_range is not None and t.int_range[0] == 0
                    )
                    if self.pandas and unsigned:
                        # An unsigned type holds no -1; 0 - v wraps as numpy's -v does.
                        return 0 - inner
                    return inner * -1
                return lit(-cast("int | float", inner))
            if isinstance(n.op, ast.UAdd):
                if self.kind(n.operand) == "text":
                    raise DFTUtilsTranspileError("unary + has no meaning for text")
                inner = self.scalar_or_expr(n.operand)
                return inner if isinstance(inner, Expr) else lit(inner)
            if isinstance(n.op, (ast.Not, ast.Invert)) and self.kind(n.operand) == "num":
                return self.int_invert(n.operand, isinstance(n.op, ast.Not))
            if isinstance(n.op, (ast.Not, ast.Invert)):  # the mask negation
                return ~self.expr(n.operand)
            raise DFTUtilsTranspileError(f"unary {type(n.op).__name__} has no engine form")
        if isinstance(n, ast.BoolOp):
            return self.bool_op(n)
        if isinstance(n, ast.Compare):
            if self.has_values and self.missing(n) is _Missing.NA:
                return self._bool_null()
            return self.compare(n)
        if isinstance(n, ast.IfExp):
            return Select(self.expr(n.test), self.expr(n.body), self.expr(n.orelse))
        if isinstance(n, ast.Call):
            return self.call(n)
        raise DFTUtilsTranspileError(f"expression {type(n).__name__} has no engine form")

    def bool_op(self, n: ast.BoolOp) -> Expr:
        """``and`` / ``or`` with three-valued logic: ``x and True`` is ``x``,
        ``x and False`` is false on every row, as pandas on a ``boolean`` column. A
        number or text value next to a constant raises, as pandas raises. A test
        that is a NaN in pandas counts as False, and as the first of two it makes
        the row False for ``or`` too."""
        is_and = isinstance(n.op, ast.And)
        flags = [self.bool_value(v) for v in n.values]
        if any(f is None and self.constant(v) is not None for v, f in zip(n.values, flags)):
            raise DFTUtilsTranspileError(
                f"{'and' if is_and else 'or'} with a constant takes only Bool values"
            )
        parts = [self.bool_part(v) for v, flag in zip(n.values, flags) if flag is None]
        if not parts:
            raise DFTUtilsTranspileError(f"{'and' if is_and else 'or'} of two constants")
        if any(f is not None for f in flags) and any(
            self.kind(v) in ("num", "text") for v, f in zip(n.values, flags) if f is None
        ):
            raise DFTUtilsTranspileError(
                f"{'and' if is_and else 'or'} with a constant takes only Bool values"
            )
        out = parts[0]
        for i, p in enumerate(parts[1:]):
            out = (out & p) if is_and else (out | p)
            if i == 0 and not is_and and flags[:2] == [None, None]:
                first, second = n.values[:2]
                if self.nan_part(first) and not self.na_value(second):
                    out = out & self.expr(first).is_not_null()
        # The other flag leaves the answer as it is.
        if (not is_and) in flags:
            return _constant_mask(out, not is_and)
        return out

    def bool_part(self, n: ast.expr) -> Expr:
        """One side of ``and`` / ``or``."""
        part = self.expr(n)
        return part.fill_null(False) if self.nan_part(n) else part

    def nan_part(self, n: ast.expr) -> bool:
        """Whether a null of one side of ``and`` / ``or`` is a NaN in pandas. A
        comparison or an inner ``and`` has none left."""
        return self.pandas and not isinstance(n, (ast.Compare, ast.BoolOp)) and self.nan_value(n)

    def binop(self, n: ast.BinOp) -> Expr:
        out = self.arith(n)
        # pandas keeps a float result of its nullable integers masked, so a
        # NaN there (0 // 0, 0 / 0, inf - inf) reads as NA.
        if self.pandas and not self.is_int(n) and self.reads_int_column(n):
            return out.fill_nan(None)
        return out

    def reads_int_column(self, n: ast.expr) -> bool:
        """Whether a subtree reads an integer input column, which pandas
        holds as a nullable integer."""
        for sub in self.row_nodes(n):
            if isinstance(sub, ast.Name) and sub.id not in self.locals:
                if self.bound_int.get(sub.id, False):
                    return True
            elif isinstance(sub, ast.Name):
                if self.local_int.get(sub.id) is not None:
                    return True
            elif isinstance(sub, (ast.Subscript, ast.Attribute)):
                name = self.field_name(sub)
                if name is not None and self.int_inputs.get(name, False):
                    return True
        return False

    def arith(self, n: ast.BinOp) -> Expr:
        for side in (n.left, n.right):
            if isinstance(side, ast.Attribute) and side.attr == "str":
                if self.kind(side.value) == "text":
                    raise TypeError(
                        f"unsupported operand type(s) for {ARITH_SYMBOL.get(type(n.op), type(n.op).__name__)}: "
                        "the .str accessor is no value"
                    )
        if isinstance(n.op, ast.Add) and "text" in (self.kind(n.left), self.kind(n.right)):
            return self.text_join(n.left, n.right)
        left = cast("Expr | int | float", self.scalar_or_expr(n.left))
        right = cast("Expr | int | float", self.scalar_or_expr(n.right))
        if not isinstance(left, Expr) and not isinstance(right, Expr):
            raise DFTUtilsTranspileError("arithmetic on two constants")
        op = ENGINE_ARITH_SYMBOL.get(type(n.op))
        if op is not None:
            return cast(
                "Expr",
                {
                    "+": operator.add,
                    "-": operator.sub,
                    "*": operator.mul,
                    "/": operator.truediv,
                }[op](left, right),
            )
        if (
            self.pandas
            and isinstance(n.op, (ast.FloorDiv, ast.Mod))
            and self.numpy_made(n)
            and self.null_call(n)
        ):
            return self.zero_divisor(n, left, right)
        if (
            self.pandas
            and isinstance(n.op, (ast.FloorDiv, ast.Mod))
            and isinstance(left, Expr)
            and isinstance(right, int)
            and right == 0
            and self.is_int(n.left)
        ):
            return left * 0  # pandas gives 0 for a nullable integer // 0 or % 0
        if (
            self.pandas
            and isinstance(n.op, (ast.FloorDiv, ast.Mod))
            and isinstance(left, Expr)
            and isinstance(right, Expr)
            and self.numpy_made(n.left)
            and self.numpy_int(n.left)
            and self.nullable_made(n.right)
            and self.is_int(n.right)
            and (self.any_row is None or self.any_row(_cmp(right, "eq", 0).fill_null(False)))
        ):
            # A numpy integer by a nullable one with a zero row is Float64 in
            # pandas, inf (NA for a %) on that row, as with two numpy ones.
            return self.zero_divisor(n, left, right)
        if (
            self.pandas
            and isinstance(n.op, (ast.FloorDiv, ast.Mod))
            and isinstance(left, Expr)
            and isinstance(right, Expr)
            and self.is_int(n.left)
            and self.is_int(n.right)
        ):
            # pandas' nullable integers give 0 by a zero row.
            name = "floordiv_or_zero" if isinstance(n.op, ast.FloorDiv) else "mod_or_zero"
            return left._series_arith(name, right)
        if (
            self.pandas
            and isinstance(n.op, (ast.FloorDiv, ast.Mod))
            and isinstance(left, int)
            and isinstance(right, Expr)
            and self.is_int(n.right)
        ):
            # pandas gives the integer type when no divisor row is 0, else
            # Float64 with inf or NA. The engine fixes the type before it reads
            # a row, so this is always the integer type, NA by a zero divisor.
            name = "floordiv" if isinstance(n.op, ast.FloorDiv) else "mod"
            out = right._series_arith(name, left, True)
            # A zero divisor row makes a NaN, so pandas holds a float64.
            return out.cast("float64") if self.null_call(n) else out
        if isinstance(n.op, (ast.FloorDiv, ast.Mod)):
            # The engine floors as Python does: toward -inf, 1.0 // 0.1 is 9.0.
            # A zero divisor is null here, which the callers above refine.
            name = "floordiv" if isinstance(n.op, ast.FloorDiv) else "mod"
            if isinstance(left, Expr):
                return left._series_arith(name, right)
            return cast("Expr", right)._series_arith(name, left, True)
        if isinstance(n.op, ast.Pow) and self.pandas:
            return self.power(n, left, right)
        if isinstance(n.op, ast.Pow):
            if not isinstance(left, Expr):
                raise DFTUtilsTranspileError("a constant base has no engine form")
            if isinstance(right, float) and right == 0.5:
                return left.sqrt()
            if isinstance(right, int) and not isinstance(right, bool) and 0 <= right <= 8:
                if right == 0:
                    return left * 0 + 1
                out = left
                for _ in range(right - 1):
                    out = out * left
                return out
            raise DFTUtilsTranspileError("** needs a constant exponent in 0..8 or 0.5")
        raise DFTUtilsTranspileError(f"operator {type(n.op).__name__} has no engine form")

    def power(self, n: ast.BinOp, left: Expr | int | float, right: Expr | int | float) -> Expr:
        """``left ** right`` in eval text. As in pandas, ``x ** 0`` and ``1 ** x``
        are 1 where ``x`` is null too, and an integer to a negative integer
        power raises."""
        if "bool" in (self.kind(n.left), self.kind(n.right)):
            raise TypeError("unsupported operand type(s) for **: a Bool column")
        if isinstance(left, Expr) and isinstance(right, float) and right == 0.5:
            return left.sqrt()
        if isinstance(left, Expr) and isinstance(right, int) and 1 <= right <= 8:
            out = left
            for _ in range(right - 1):
                out = out * left
            return out
        rows = left if isinstance(left, Expr) else cast(Expr, right)
        whole = self.int_type(n)
        if whole is not None and not (isinstance(right, int) and right >= 0):
            negative = (
                _cmp(right, "lt", 0).fill_null(False)
                if isinstance(right, Expr)
                else _constant_mask(rows, True)
            )
            self.checks.append(
                (negative, ValueError("Integers to negative integer powers are not allowed."))
            )
        out = (
            left._series_arith("pow", right)
            if isinstance(left, Expr)
            else rows._series_arith("pow", left, True)
        )
        one = lit(1 if whole is not None else 1.0)
        if whole == DType.UINT64:
            one = self._null().cast("uint64").fillna(1)
        for side, value in ((right, 0), (left, 1)):
            if isinstance(side, Expr):
                out = Select(_cmp(side, "eq", value).fill_null(False), one, out)
            elif side == value:
                out = Select(_constant_mask(rows, True), one, out)
        return out

    def bare_str_accessor(self, owner: ast.expr) -> Exception:
        """The error for ``.str`` with no method after it: pandas' AttributeError
        when ``owner`` holds no text."""
        kind = self.kind(owner)
        if kind in ("num", "bool"):
            held = "boolean" if kind == "bool" else "integer" if self.is_int(owner) else "floating"
            return AttributeError(f"Can only use .str accessor with string values, not {held}")
        return DFTUtilsTranspileError(".str needs a method after it, such as .str.len()")

    def text_join(self, left: ast.expr, right: ast.expr) -> Expr:
        """``a + b`` on text joins the two; a null on either side gives null."""
        if self.kind(left) != "text" or self.kind(right) != "text":
            raise DFTUtilsTranspileError("+ joins text only with text")
        if self.constant(left) is not None and self.constant(right) is not None:
            raise DFTUtilsTranspileError("+ on two constants")
        head = self.constant(left)
        tail = self.constant(right)
        start = lit(head) if isinstance(head, str) else self.expr(left)
        return start.str.cat(tail if isinstance(tail, str) else self.expr(right))

    def is_int(self, n: ast.expr) -> bool:
        """Whether a subtree is integer-valued: an int constant, an integer
        input column, an integer local, `int(...)`, or `+ - * // %` on those,
        unless numpy turns its integers into a float, as an Int64 and a UInt64."""
        return self.int_type(n) is not None

    def int_type(self, n: ast.expr) -> _IntType:
        """The integer type of a subtree as numpy promotes it, ``"weak"`` for an
        int constant, which takes the type of the other side (NEP 50), or None
        when it is not an integer."""
        v = self.constant(n)
        if v is not None:
            return "weak" if isinstance(v, int) else None
        if isinstance(n, (ast.Call, ast.BinOp)) and self.null_call(n):
            return None
        if isinstance(n, ast.Name):
            if n.id in self.locals:
                return self.local_int.get(n.id)
            if not self.bound_int.get(n.id, False):
                return None
            return self.int_types.get("__x0__", DType.INT64)
        if isinstance(n, (ast.Subscript, ast.Attribute)):
            name = self.field_name(n)
            if name is None or not self.int_inputs.get(name, False):
                return None
            return self.int_types.get(name, DType.INT64)
        if isinstance(n, ast.BinOp) and not isinstance(n.op, ast.Div):
            if isinstance(n.op, ast.Pow) and not self.pandas:
                return None
            return _int_join(self.int_type(n.left), self.int_type(n.right))
        if isinstance(n, ast.UnaryOp) and isinstance(n.op, (ast.USub, ast.UAdd)):
            return self.int_type(n.operand)
        if isinstance(n, ast.IfExp):
            return _int_join(self.int_type(n.body), self.int_type(n.orelse))
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name):
            if n.func.id in ("int", "len"):
                return DType.INT64
            if n.func.id in ("abs", "min", "max"):
                out: _IntType = "weak"
                for a in n.args:
                    out = _int_join(out, self.int_type(a))
                return out
        if self.has_values and self.pandas and (_is_aggregate(n) or _is_order(n)):
            return self.made_int_type(cast(ast.Call, n))
        if (
            isinstance(n, ast.Call)
            and isinstance(n.func, ast.Attribute)
            and n.func.attr in _INT_METHODS
        ):
            owner = n.func.value
            kept = self.int_type(owner)
            if n.func.attr == "round":
                return kept
            if self.keeps_every_row(n, kept):
                return kept
            # The condition of `where` and `mask` is no value of the result.
            first = 1 if n.func.attr in ("where", "mask") else 0
            given = [*n.args[first:], *(k.value for k in n.keywords if k.arg != "cond")]
            # A nullable column keeps its type for a number or an integer
            # value, or raises when a row cannot hold it.
            nullable = self.int_owner(owner) is not None
            for a in given:
                if nullable and (
                    self.raw_number(a) is not None
                    or self.bool_value(a) is not None
                    or isinstance(self.int_type(a), DType)
                    or self.kind(a) == "num"
                ):
                    continue
                whole = self.whole_fill(owner, a) is not None
                kept = _int_join(kept, "weak" if whole else self.int_type(a))
            return kept
        return None

    def keeps_every_row(self, n: ast.Call, kept: _IntType) -> bool:
        """Whether the ``where``, ``mask`` or ``fillna`` call ``n``, on a numpy
        integer column or expression, replaces no row of the frame: pandas then
        keeps the owner as it is, whatever type its other value has."""
        func = cast(ast.Attribute, n.func)
        if not self.pandas or self.any_row is None or not isinstance(kept, DType):
            return False
        if kept.int_range is None or self.int_owner(func.value) is not None:
            return False
        before = len(self.checks)
        try:
            if func.attr == "fillna":
                replaced = self.expr(func.value).is_null()
            else:
                cond = _argument(n, "cond", 0)
                if cond is None:
                    return False
                test = self.expr(cond)
                replaced = test.fill_null(True) if func.attr == "mask" else (~test).fill_null(True)
            return not self.any_row(replaced)
        except (DFTUtilsTranspileError, TypeError):
            return False
        finally:
            del self.checks[before:]

    def whole_fill(self, owner: ast.expr, value: ast.expr) -> int | None:
        """A whole float constant that fills, bounds or replaces an integer
        value, as the int pandas casts it to; else None."""
        if not self.pandas or not isinstance(self.int_type(owner), DType):
            return None
        v = self.constant(value)
        if isinstance(v, float) and v.is_integer() and -(2**63) <= v < 2**63:
            return int(v)
        return None

    def raw_number(self, n: ast.expr) -> int | float | None:
        """The value of a constant number subtree, of any size; None for any
        other subtree."""
        v = self.constant(n)
        if isinstance(v, (int, float)):
            return v
        if isinstance(n, ast.UnaryOp) and isinstance(n.op, (ast.USub, ast.UAdd)):
            w = self.raw_number(n.operand)
            return None if w is None else (-w if isinstance(n.op, ast.USub) else w)
        if isinstance(n, ast.BinOp) and type(n.op) in _FOLD:
            a, b = self.raw_number(n.left), self.raw_number(n.right)
            if a is None or b is None:
                return None
            try:
                out = _FOLD[type(n.op)](a, b)
            except (OverflowError, ZeroDivisionError):
                return None
            return out if isinstance(out, (int, float)) else None
        return None

    def int_owner(self, owner: ast.expr) -> DType | None:
        """The integer type of ``owner`` in eval text when it reads a column
        that holds a null, so pandas holds it as a nullable type; else None, as
        pandas widens a numpy integer column instead."""
        t = self.int_type(owner)
        if not self.pandas or not isinstance(t, DType) or t.int_range is None:
            return None
        if not self.reads_masked(owner):
            return None
        return t

    def reads_masked(self, n: ast.AST) -> bool:
        """Whether ``n`` reads a column that holds a null, other than as the
        value of a ``fillna``: that fills a row of its receiver and so leaves
        the receiver's type."""
        if (
            isinstance(n, ast.Call)
            and isinstance(n.func, ast.Attribute)
            and n.func.attr == "fillna"
        ):
            return self.reads_masked(n.func.value)
        if self.has_values and _is_aggregate(n):
            return False
        if isinstance(n, ast.expr) and self.field_name(n) in self.masked_ints:
            return True
        return any(self.reads_masked(c) for c in ast.iter_child_nodes(n))

    def int_fill(self, t: DType, value: ast.expr, how: str) -> int | None:
        """A constant that ``fillna`` (``how``) or ``where``, ``mask`` and
        ``clip`` put into a column of integer type ``t``, as the int pandas
        puts there; a value the type cannot hold raises pandas' error, and
        None is a value that is not a number constant."""
        name = t.name.lower()
        dtype = name.capitalize().replace("Ui", "UI")
        flag = self.bool_value(value)
        if flag is not None:
            raise TypeError(f"Invalid value '{flag}' for dtype '{dtype}'")
        v = self.raw_number(value)
        if v is None or (isinstance(v, float) and math.isnan(v)):
            return None
        if isinstance(v, float):
            if not v.is_integer():
                raise TypeError(f"Invalid value '{v}' for dtype '{dtype}'")
            v = int(v)
        lo, hi = cast("tuple[int, int]", t.int_range)
        if how == "fillna":
            if lo == 0 and v < 0:
                raise OverflowError(f"can't convert negative value to npy_{name}")
            least, most, c = -(2**63), 2**63 - 1, "C long"
            if lo == 0:
                most, c = 2**64 - 1, "C unsigned long"
            elif sys.version_info >= (3, 13) and name != "int64":
                # The pandas wheels read a C int here from Python 3.13 on.
                c = "C int"
                least, most = -(2**31), 2**31 - 1
                # A larger type is read from the digits of 30 bits up to two.
                if name == "int32":
                    least, most = 1 - 2**60, 2**60 - 1
            if not least <= v <= most:
                raise OverflowError(f"Python int too large to convert to {c}")
            if not lo <= v <= hi:
                raise OverflowError(f"value too large to convert to npy_{name}")
            return v
        if not -(2**63) <= v < 2**63 and not (hi == 2**64 - 1 and 0 <= v <= hi):
            raise OverflowError("Python int too large to convert to C long")
        if not lo <= v <= hi:
            raise OverflowError(f"Python integer {v} out of bounds for {name}")
        return v

    def held_fill(self, t: DType, value: ast.expr, how: str) -> tuple[int | None, Exception | None]:
        """``int_fill``, with the error it raises returned instead: pandas
        raises it only when the value replaces a row, so the caller puts the
        rows it replaces in ``checks``."""
        try:
            return self.int_fill(t, value, how), None
        except (TypeError, OverflowError) as e:
            return None, e

    def other_int_fill(
        self, owner: ast.expr, other: ast.expr, cond: Expr, method: str
    ) -> Expr | None:
        """``other`` cast to the type of ``owner`` for ``where`` or ``mask``
        when one is UInt64 and the other a signed integer, which share no
        integer type, or when ``owner`` holds a null and cannot hold every value
        of ``other``: pandas keeps the owner's type and raises when a row it
        replaces does not fit, so the check goes to ``checks``. None for any
        other pair. A float ``other`` is cast by ``float_into_int``. A column
        or expression ``other`` that replaces no row of the frame changes
        nothing, as in pandas: the result is ``owner`` as it is."""
        owner_t = self.int_type(owner)
        if (
            self.pandas
            and self.any_row is not None
            and isinstance(owner_t, DType)
            and owner_t.int_range is not None
            and self.raw_number(other) is None
            and self.bool_value(other) is None
            and self.kind(other) == "num"
        ):
            idle = cond.fill_null(True) if method == "mask" else (~cond).fill_null(True)
            if not self.any_row(idle):
                return self.expr(owner)
        floats = self.float_into_int(owner, other, cond, method)
        if floats is None:
            floats = self.plain_float_arm(owner, other)
        if floats is not None:
            return floats
        t, ot = self.int_type(owner), self.int_type(other)
        if not self.pandas or not isinstance(t, DType) or not isinstance(ot, DType):
            return None
        if t.int_range is None or ot.int_range is None:
            return None
        (t_lo, t_hi), (o_lo, o_hi) = t.int_range, ot.int_range
        signs = (t_hi == 2**64 - 1 and o_lo < 0) or (t_lo < 0 and o_hi == 2**64 - 1)
        if signs and self.int_owner(owner) is None and self.any_row is not None:
            # A numpy column and an integer column that share no integer type
            # meet as floats, as pandas widens them, and nothing raises. An
            # unsigned column keeps its type when no value of the other
            # column is negative.
            value = self.expr(other)
            if t_lo < 0 or self.any_row(_cmp(value, "lt", 0).fill_null(False)):
                return value.cast("float64")
            return Cast(int(t), value)
        inside = t_lo <= o_lo and o_hi <= t_hi
        if not signs and (inside or self.int_owner(owner) is None):
            return None
        value = self.expr(other)
        low = _cmp(value, "ge", t_lo) if o_lo < t_lo else None
        high = _cmp(value, "le", t_hi) if o_hi > t_hi else None
        fits = high if low is None else low if high is None else low & high
        assert fits is not None
        replaced = cond.fill_null(True) if method == "mask" else (~cond).fill_null(True)
        self.checks.append(
            (
                replaced & ~fits.fill_null(True),
                TypeError(
                    f"cannot safely cast non-equivalent {ot.name.lower()} to {t.name.lower()}"
                ),
            )
        )
        return Cast(int(t), value)

    def float_into_int(
        self, owner: ast.expr, other: ast.expr, cond: Expr, method: str
    ) -> Expr | None:
        """``other``, a float column or expression, cast to the type of
        ``owner``, a column of a nullable integer type, for ``where``, ``mask``
        and ``fillna`` (a ``mask`` of its nulls): pandas keeps the integer type,
        writes a NaN as a null, and raises only when a row it replaces holds a
        value the type cannot hold: +inf an OverflowError, a fraction or a
        value past the range a TypeError. None for any other pair."""
        t = self.int_owner(owner)
        if (
            t is None
            or t.int_range is None
            or self.raw_number(other) is not None
            or self.bool_value(other) is not None
            or self.int_type(other) is not None
            or self.kind(other) != "num"
        ):
            return None
        lo, hi = t.int_range
        value = self.expr(other)
        replaced = cond.fill_null(True) if method == "mask" else (~cond).fill_null(True)
        # A float past the range has no exact cast, so the bounds are the
        # exact powers of two at the ends.
        fits = (
            _cmp(value, "eq", value.floor())
            & _cmp(value, "ge", float(lo))
            & _cmp(value, "lt", float(hi + 1))
        )
        written = replaced & value.is_not_null() & ~value.is_nan()
        # pandas names the dtype of the value for where and says object for the others.
        kind = "float64" if method == "where" else "object"
        self.checks.append(
            (
                written & value.is_infinite() & _cmp(value, "gt", 0.0),
                OverflowError("cannot convert float infinity to integer"),
            )
        )
        self.checks.append(
            (
                written & ~fits.fill_null(False),
                TypeError(f"cannot safely cast non-equivalent {kind} to {t.name.lower()}"),
            )
        )
        return Cast(int(t), value.where(fits, self._null().cast("float64")))

    def zero_divisor(
        self, n: ast.BinOp, left: Expr | int | float, right: Expr | int | float
    ) -> Expr:
        """``//`` or ``%`` of numpy integers with a zero divisor row, as pandas
        gives it: float64, where that row is inf (NaN for 0 // 0) or NaN, and
        every other row is the exact integer result. The engine floors a float
        as pandas does, and a float % 0 is null, the NaN; ``//`` joins the
        float rows of the zero divisors to the integer rest."""
        floor = isinstance(n.op, ast.FloorDiv)
        name = "floordiv" if floor else "mod"
        if isinstance(left, Expr):
            whole = left._series_arith(name, right).cast("float64")
            if isinstance(right, Expr):
                zero = _cmp(right, "eq", 0)
                divisor: Expr | float = right.cast("float64")
            else:
                zero, divisor = None, float(right)
            if not floor:
                return whole
            made = left.cast("float64")._series_arith(name, divisor)
            return made if zero is None else made.where(zero, whole)
        assert isinstance(right, Expr)
        whole = right._series_arith(name, left, True).cast("float64")
        if not floor:
            return whole
        made = right.cast("float64")._series_arith(name, float(left), True)
        return made.where(_cmp(right, "eq", 0), whole)

    def null_call(self, n: ast.AST) -> bool:
        """Whether ``n`` makes a null in a numpy column: a ``shift`` or ``diff``, a
        ``where`` or ``mask`` with no other value (or a missing one) that
        replaces a row of the frame, or a ``%`` or ``//`` of a constant by a numpy integer column
        with a zero row. Pandas holds such a result as float64 with a NaN, so
        it is float64 here, in every later step. A frame that cannot be read
        counts as a row."""
        if not self.pandas:
            return False
        key = id(n)
        if key in self.null_calls:
            return self.null_calls[key]
        self.null_calls[key] = False
        before = len(self.checks)
        try:
            made = self.makes_null_here(n)
        except (DFTUtilsTranspileError, TypeError):
            made = False
        finally:
            del self.checks[before:]
        self.null_calls[key] = made
        return made

    def makes_null_here(self, n: ast.AST) -> bool:
        if self.has_values and _is_order(n):
            call = cast(ast.Call, n)
            func = cast(ast.Attribute, call.func)
            return (
                func.attr in ("shift", "diff")
                and self.numpy_made(func.value)
                and self.kind(func.value) == "num"
                and (func.attr == "diff" or self.periods(call) != 0)
            )
        if (
            isinstance(n, ast.Call)
            and isinstance(n.func, ast.Attribute)
            and n.func.attr in ("where", "mask")
        ):
            other = _argument(n, "other", 1)
            cond = _argument(n, "cond", 0)
            if cond is None or not (other is None or self.missing(other) is not None):
                return False
            held = self.int_type(n.func.value)
            if (
                not isinstance(held, DType)
                or self.int_owner(n.func.value) is not None
                or not self.numpy_made(n.func.value)
            ):
                return False
            if self.any_row is None:
                return True
            test = self.expr(cond)
            replaced = test.fill_null(True) if n.func.attr == "mask" else (~test).fill_null(True)
            return self.any_row(replaced)
        if (
            isinstance(n, ast.BinOp)
            and isinstance(n.op, (ast.FloorDiv, ast.Mod))
            and isinstance(self.constant(n.left), int)
            and isinstance(self.int_type(n.right), DType)
            and self.int_owner(n.right) is None
        ):
            if self.any_row is None:
                return True
            return self.any_row(_cmp(self.expr(n.right), "eq", 0).fill_null(False))
        if isinstance(n, ast.BinOp) and isinstance(n.op, (ast.FloorDiv, ast.Mod)):
            # Two numpy integers with a zero divisor row: pandas holds float64,
            # inf or NaN on that row. A constant zero divisor is always one.
            if not self.numpy_made(n) or not self.numpy_int(n.left):
                return False
            zero = self.constant(n.right)
            if type(zero) is int and zero == 0:
                return True
            if not self.numpy_int(n.right):
                return False
            if self.any_row is None:
                return True
            return self.any_row(_cmp(self.expr(n.right), "eq", 0).fill_null(False))
        return False

    @staticmethod
    def null_nodes(owner: ast.AST, *, splits: bool = True) -> Iterator[ast.AST]:
        """The nodes of ``owner`` whose null can reach its value: a call of
        ``isna`` or ``notna`` is never null and an aggregate skips the nulls, so
        what is inside them stays out. Without ``splits`` a text that is split
        stays out too."""
        todo = [owner]
        while todo:
            n = todo.pop()
            if (
                isinstance(n, ast.Call)
                and isinstance(n.func, ast.Attribute)
                and (n.func.attr in _NULL_TESTS or _is_aggregate(n))
            ):
                continue
            if not splits and isinstance(n, ast.Attribute) and n.attr in _SPLITS:
                continue
            yield n
            if (
                isinstance(n, ast.Call)
                and isinstance(n.func, ast.Attribute)
                and n.func.attr in ("where", "mask")
            ):
                # The condition makes no value of the result.
                todo.append(n.func.value)
                other = _argument(n, "other", 1)
                if other is not None:
                    todo.append(other)
                continue
            todo.extend(ast.iter_child_nodes(n))

    def makes_null(self, owner: ast.AST) -> bool:
        """Whether ``owner`` holds a call or an operator for which
        :meth:`null_call` is true."""
        return any(self.null_call(n) for n in self.null_nodes(owner))

    def reads_null(self, owner: ast.AST) -> bool:
        """Whether ``owner`` makes a null in a numpy integer column or reads a
        column an earlier line made with one."""
        if self.makes_null(owner):
            return True
        return any(
            isinstance(n, ast.expr) and self.field_name(n) in self.null_cols
            for n in self.null_nodes(owner)
        )

    def reads_column_of(
        self, owner: ast.AST, names: frozenset[str], *, splits: bool = True
    ) -> bool:
        """Whether ``owner`` reads a column of ``names``, outside an ``isna``
        or ``notna`` call, and without ``splits`` outside a split too."""
        return any(
            isinstance(n, ast.expr) and self.field_name(n) in names
            for n in self.null_nodes(owner, splits=splits)
        )

    def value_reads(self, owner: ast.AST) -> dict[str, bool]:
        """The columns whose null can reach the value of ``owner``, with whether
        one read of it is outside a split."""

        def names(*, splits: bool) -> set[str]:
            return {
                name
                for n in self.null_nodes(owner, splits=splits)
                if isinstance(n, ast.expr) and (name := self.field_name(n)) is not None
            }

        whole = names(splits=False)
        return {name: name in whole for name in sorted(names(splits=True))}

    def reads_only(self, owner: ast.AST, names: frozenset[str]) -> bool:
        """Whether ``owner`` reads a column, and each one is of ``names``."""
        read = {
            self.field_name(n)
            for n in self.row_nodes(owner)
            if isinstance(n, ast.expr) and self.field_name(n) is not None
        }
        return bool(read) and read <= names

    def text_test(self, owner: ast.AST, found: Expr) -> Expr:
        """``found``, a test of the text ``owner``, as pandas gives it for a
        missing text: False for the ``str`` dtype. A part of a split text is
        ``object`` text for each dtype."""
        split = any(isinstance(n, ast.Attribute) and n.attr in _SPLITS for n in ast.walk(owner))
        if split or not self.reads_only(owner, self.str_cols):
            return found
        return found.fill_null(False)

    def numpy_made(self, owner: ast.AST) -> bool:
        """Whether every column ``owner`` reads is one pandas holds as a numpy
        number dtype."""
        return self.reads_only(owner, self.numpy_cols)

    def nullable_made(self, owner: ast.AST) -> bool:
        """Whether every column ``owner`` reads is one pandas holds as a
        nullable dtype."""
        return self.reads_only(owner, self.nullable_cols)

    def na_value(self, owner: ast.AST) -> bool:
        """Whether a null of ``owner`` is an NA in pandas: it reads a nullable
        column, other than as a part of a split text."""
        return self.reads_column_of(owner, self.nullable_cols | self.masked_ints, splits=False)

    def nan_value(self, owner: ast.AST) -> bool:
        """Whether a null of ``owner`` is a NaN in pandas: it makes one in a
        numpy integer column, reads one made so, or reads a numpy float column
        that holds one or ``str`` or ``object`` text, and reads no nullable
        column, as that makes an NA. A part of a split text has a NaN for each
        kind of text."""
        if self.na_value(owner):
            return False
        return self.reads_null(owner) or self.reads_column_of(
            owner, self.nan_cols | self.nullable_cols
        )

    def numpy_int(self, owner: ast.expr) -> bool:
        """Whether ``owner`` is a numpy integer column or expression: an
        integer type that pandas holds with no null."""
        t = self.int_type(owner)
        return (
            self.pandas
            and isinstance(t, DType)
            and t.int_range is not None
            and self.int_owner(owner) is None
        )

    def plain_float_arm(self, owner: ast.expr, other: ast.expr) -> Expr | None:
        """``other``, a float column or expression, cast to the integer type of
        ``owner``, a numpy column, for ``where`` and ``mask``: pandas keeps the
        integer type when every value of ``other`` is a whole number the type
        holds, and widens to float64 when one is not, a NaN included. The
        decision reads the frame. None for any other pair, so the engine
        widens."""
        if (
            not self.numpy_int(owner)
            or self.any_row is None
            or self.raw_number(other) is not None
            or self.bool_value(other) is not None
            or self.int_type(other) is not None
            or self.kind(other) != "num"
        ):
            return None
        t = cast(DType, self.int_type(owner))
        lo, hi = cast("tuple[int, int]", t.int_range)
        value = self.expr(other)
        # A float past the range has no exact cast, so the bounds are the
        # exact powers of two at the ends.
        fits = (
            _cmp(value, "eq", value.floor())
            & _cmp(value, "ge", float(lo))
            & _cmp(value, "lt", float(hi + 1))
        )
        if self.any_row(~fits.fill_null(False)):
            return None
        return Cast(int(t), value)

    def clip_test(self, target: Expr, code: str, b: int | float, t_lo: int) -> Expr:
        """The rows of integer column ``target`` that ``clip`` bound ``b``
        replaces (``code`` "lt" for the lower one, "gt" for the upper one); a
        negative bound on an unsigned column is past every value."""
        if t_lo == 0 and b < 0:
            return _constant_mask(target, code == "gt") & target.is_not_null()
        return _cmp(target, code, self.int_lit(b) if isinstance(b, int) else b)

    def holds(self, owner: ast.expr, value: ast.expr) -> bool | None:
        """Whether the numpy integer column ``owner`` (no null) holds the
        number constant ``value`` as it is; None when ``owner`` is no such
        column or ``value`` no such constant."""
        t = self.int_type(owner)
        if not self.pandas or not isinstance(t, DType) or t.int_range is None:
            return None
        if self.int_owner(owner) is not None or self.bool_value(value) is not None:
            return None
        v = self.raw_number(value)
        if v is None or (isinstance(v, float) and not v.is_integer()):
            return None if v is None else False
        lo, hi = t.int_range
        return lo <= v <= hi

    def kept_if_none(self, target: Expr, replaced: Expr) -> bool:
        """Whether no row of the eval frame has ``replaced``: pandas then keeps
        a numpy integer column a value would widen."""
        return self.any_row is not None and not self.any_row(replaced.fill_null(False))

    def int_lit(self, v: int) -> Expr:
        """``v`` as a literal; a UInt64 value past int64 is a filled UInt64
        null, as an int literal holds int64 only."""
        return self._null().cast("uint64").fillna(v) if v >= 2**63 else lit(v)

    def int_clip_bounds(
        self, target: Expr, t: DType, lower: ast.expr | None, upper: ast.expr | None
    ) -> tuple[int | None, int | None]:
        """The ``clip`` bounds of ``target``, a column of integer type ``t``; a
        bound past the type's range replaces none and is dropped, as pandas then
        keeps the column. A bound the type cannot hold is dropped too, and the
        rows it would replace go to ``checks`` with pandas' error."""
        raw: list[int | float | None] = []
        for node, what in ((lower, "clip lower"), (upper, "clip upper")):
            if node is None or self.missing(node) is not None:
                raw.append(None)
                continue
            flag = self.bool_value(node)
            v = int(flag) if flag is not None else self.raw_number(node)
            if v is None:
                raise DFTUtilsTranspileError(f"{what} needs a number")
            raw.append(None if isinstance(v, float) and math.isnan(v) else v)
        nodes = [lower, upper]
        lo_v, hi_v = raw
        if lo_v is not None and hi_v is not None and lo_v > hi_v:
            raw.reverse()
            nodes.reverse()
        lo, hi = cast("tuple[int, int]", t.int_range)
        out: list[int | None] = []
        for v, node, low in zip(raw, nodes, (True, False)):
            # Only a bound that some value of the type passes replaces one.
            if v is None or (v <= lo if low else v >= hi):
                out.append(None)
                continue
            whole, error = self.held_fill(t, cast(ast.expr, node), "clip")
            if error is not None:
                # A bound past int64 that some value passes is past every
                # value, so it replaces every row with one.
                replaced = (
                    target.notna()
                    if isinstance(v, int) and not -(2**63) <= v < 2**63
                    else _cmp(target, "lt" if low else "gt", v).fill_null(False)
                )
                self.checks.append((replaced, error))
            out.append(whole)
        return out[0], out[1]

    def field_name(self, n: ast.expr) -> str | None:
        if isinstance(n, ast.Attribute):
            if isinstance(n.value, ast.Name) and n.value.id == self.row_param:
                return n.attr
            return None
        if isinstance(n, ast.Subscript):
            if isinstance(n.value, ast.Name) and n.value.id == self.row_param:
                sl = n.slice
                k = sl.value if isinstance(sl, ast.Constant) else None
                return k if isinstance(k, str) else None
        return None

    def scalar_or_expr(self, n: ast.expr) -> Expr | int | float | str:
        """A Python number for a constant subtree, else an Expr."""
        v = self.constant(n)
        if v is not None:
            if isinstance(n, ast.Call) and isinstance(v, int):
                return self.int_lit(v) if v >= 2**63 and _is_aggregate(n) else _int64(v)
            return _int64(v) if isinstance(n, (ast.BinOp, ast.UnaryOp)) else v
        return self.expr(n)

    def constant(self, n: ast.expr) -> int | float | str | None:
        if (
            isinstance(n, ast.Constant)
            and isinstance(n.value, (int, float, str))
            and not isinstance(n.value, bool)
        ):
            return n.value
        if isinstance(n, ast.Name) and n.id in self.consts and n.id not in self.locals:
            v = self.consts[n.id]
            if isinstance(v, (int, float, str)) and not isinstance(v, bool):
                return v
        made = self.call_value(n) if self.has_values else None
        if made is not None:
            return None if isinstance(made, (bool, _Missing)) else made
        if isinstance(n, ast.UnaryOp) and isinstance(n.op, (ast.USub, ast.UAdd)):
            flag = self.bool_value(n.operand)
            if flag is not None and self.pandas and self.reads_aggregate(n.operand):
                raise TypeError("the numpy boolean negative, the `-` operator, is not supported")
            v = int(flag) if flag is not None else self.constant(n.operand)
            if isinstance(v, (int, float)):
                return -v if isinstance(n.op, ast.USub) else v
        if isinstance(n, ast.BinOp) and type(n.op) in _FOLD:
            a = self.constant(n.left)
            b = self.constant(n.right) if isinstance(a, (int, float)) else None
            if self.has_values and self.reads_aggregate(n) and isinstance(b, (int, float)):
                return _numpy_fold(type(n.op), cast("int | float", a), b)
            try:
                return _fold(_FOLD[type(n.op)], a, b)
            except ZeroDivisionError:
                if self.pandas:
                    raise
                return None  # a Python function may never run this branch
        if isinstance(n, ast.UnaryOp) and isinstance(n.op, ast.Invert):
            flag = self.bool_value(n.operand)
            if flag is not None and self.pandas and self.reads_aggregate(n.operand):
                return None  # a NumPy bool, whose ~ is the logical not of bool_value
            if flag is not None and any(isinstance(m, ast.Name) for m in ast.walk(n.operand)):
                # Python gives ~True as -2 and NumPy as False; a variable's type is lost here.
                raise DFTUtilsTranspileError("~ of a Bool variable has no single answer")
            v = int(flag) if flag is not None else self.constant(n.operand)
            if isinstance(v, int):
                return ~v
            self.refuse_float_invert(v)
        if self.pandas and isinstance(n, ast.UnaryOp) and isinstance(n.op, ast.Not):
            # pandas reads `not` as `~`; a Bool stays a logical not (see bool_value).
            v = self.constant(n.operand) if self.bool_value(n.operand) is None else None
            if isinstance(v, int):
                return ~v
            self.refuse_float_invert(v)
        return None

    def int_invert(self, operand: ast.expr, is_not: bool) -> Expr:
        """``~v`` of a signed integer value; pandas reads ``not`` as ``~`` too."""
        if is_not and not self.pandas:
            raise DFTUtilsTranspileError("not of a number has no engine form")
        names = [self.field_name(m) for m in ast.walk(operand) if isinstance(m, ast.expr)]
        if any(name in self.unsigned for name in names if name is not None):
            raise DFTUtilsTranspileError("~ of an unsigned column has no engine form")
        if not self.is_int(operand):
            raise TypeError("ufunc 'invert' not supported for the input types")
        # -1 - v is ~v and never overflows a signed 64-bit value.
        return -1 - self.expr(operand)

    def refuse_float_invert(self, value: object) -> None:
        """Raise pandas' ``TypeError`` for ``~`` or ``not`` of a float in eval text."""
        if self.pandas and isinstance(value, float):
            raise TypeError("bad operand type for unary ~: 'float'")

    def name(self, ident: str) -> Expr:
        if ident == self.row_param:
            raise DFTUtilsTranspileError(
                "a row is not a value; index it with row['column'] or row.column"
            )
        if ident in self.locals:
            return self.locals[ident]
        if ident in self.bound:
            return self.bound[ident]
        if ident in self.consts:
            v = self.consts[ident]
            if isinstance(v, (int, float)) and not isinstance(v, bool):
                return lit(v)
            shown = self.shown.get(ident, ident)
            if isinstance(v, _Opaque):
                raise DFTUtilsTranspileError(
                    f"{shown!r} is {v.what}, which only a function call takes"
                )
            raise DFTUtilsTranspileError(f"{shown!r} is a {type(v).__name__}, not a number")
        raise DFTUtilsTranspileError(f"unknown name {ident!r}")

    def field(self, value: ast.expr, key: ast.expr) -> Expr:
        if not (isinstance(value, ast.Name) and value.id == self.row_param):
            if isinstance(value, ast.Call):
                self.expr(value)  # an unsupported call is the thing to name
            raise DFTUtilsTranspileError("only the row argument can be indexed")
        k = key.value if isinstance(key, ast.Constant) else None
        if not isinstance(k, str):
            raise DFTUtilsTranspileError("row[...] needs a literal column name")
        return self.column(k)

    def column(self, name: str) -> Expr:
        if self.columns is None:
            raise DFTUtilsTranspileError("a value has no fields to index")
        if name not in self.columns:
            raise KeyError(f"no column named {name!r}")
        # The expression kernels take String, not LargeString.
        return col(name).cast("string") if name in self.wide_text else col(name)

    def compare(self, n: ast.Compare) -> Expr:
        pairs = list(zip([n.left, *n.comparators[:-1]], n.ops, n.comparators))
        out: Expr | None = None
        for left, op, right in pairs:
            link = self.aggregate_link(left, op, right)
            if link is not None:
                part = link
            elif isinstance(op, (ast.In, ast.NotIn)):
                part = self.membership(left, right, negate=isinstance(op, ast.NotIn))
            elif isinstance(op, (ast.Is, ast.IsNot)):
                part = self.null_test(left, right, negate=isinstance(op, ast.IsNot))
            else:
                code = COMPARE_NAME.get(type(op))
                if code is None:
                    raise DFTUtilsTranspileError(
                        f"comparison {type(op).__name__} has no engine form"
                    )
                part = self.comparison(left, code, right)
                # A NaN compares False (True for !=) in pandas, but not to an
                # NA; a null an earlier step made in a numpy integer column, or
                # one of a numpy float or a text column, is that NaN. A pair with a
                # nullable column gives NA.
                if (
                    self.pandas
                    and (self.nan_value(left) or self.nan_value(right))
                    and not self.na_value(left)
                    and not self.na_value(right)
                ):
                    part = part.fill_null(code == "ne")
            out = part if out is None else (out & part)
        assert out is not None
        return out

    def aggregate_link(self, left: ast.expr, op: ast.cmpop, right: ast.expr) -> Expr | None:
        """One comparison of a line that holds an aggregate and no column, as a
        column of its answer; None for any other."""
        if not (self.pandas and (self.reads_aggregate(left) or self.reads_aggregate(right))):
            return None
        flag = self.constant_compare(left, op, right)
        if flag is not None and self.columns:
            return _constant_mask(self.column(self.columns[0]), flag)
        if not (self.is_constant(left) and self.is_constant(right)):
            return None
        gone = _Missing.NA in (self.missing(left), self.missing(right))
        return self._bool_null() if gone else None

    def bool_value(self, n: ast.expr) -> bool | None:
        """The value of a ``True`` / ``False`` literal or of a bool variable."""
        flag = _bool_constant(n)
        if flag is None and isinstance(n, ast.Name) and n.id not in self.locals:
            v = self.consts.get(n.id)
            flag = v if isinstance(v, bool) else None
        if flag is None and self.has_values and isinstance(n, ast.Call):
            made = self.call_value(n)
            flag = made if isinstance(made, bool) else None
        if (
            flag is None
            and isinstance(n, ast.Compare)
            and len(n.ops) == 1
            and isinstance(n.ops[0], (ast.In, ast.NotIn))
        ):
            found = self.constant_membership(n.left, n.comparators[0])
            if found is not None:
                flag = found != isinstance(n.ops[0], ast.NotIn)
        if (
            flag is None
            and isinstance(n, ast.Compare)
            and (len(n.ops) == 1 or (self.pandas and self.reads_aggregate(n)))
        ):
            lefts = [n.left, *n.comparators[:-1]]
            links = [
                self.constant_compare(a, op, b) for a, op, b in zip(lefts, n.ops, n.comparators)
            ]
            flag = None if None in links else all(links)
        if (
            flag is None
            and isinstance(n, ast.UnaryOp)
            and (
                isinstance(n.op, ast.Not)
                or (
                    isinstance(n.op, ast.Invert) and self.pandas and self.reads_aggregate(n.operand)
                )
            )
        ):
            inner = self.bool_value(n.operand)
            flag = None if inner is None else not inner
        if flag is None and isinstance(n, ast.BoolOp):
            if (
                self.pandas
                and self.reads_aggregate(n)
                and all(self.is_constant(v) for v in n.values)
            ):
                raise DFTUtilsTranspileError("and / or of single values only has no engine form")
            flags = [self.bool_value(v) for v in n.values]
            if None not in flags:
                flag = all(flags) if isinstance(n.op, ast.And) else any(flags)
        return flag

    def constant_compare(self, left: ast.expr, op: ast.cmpop, right: ast.expr) -> bool | None:
        """``left op right`` for two number or Bool constants or an order of two
        strings, else None. pandas eval reads ``==`` and ``!=`` of strings as a
        membership test, so those fold only with an aggregate."""
        code = COMPARE_NAME.get(type(op))
        if code is None:
            return None
        sides = []
        for side in (left, right):
            flag = self.bool_value(side)
            sides.append(flag if flag is not None else self.constant(side))
        a, b = sides
        if a is None or b is None or isinstance(a, str) != isinstance(b, str):
            return None
        self.refuse_numpy(left, right)
        if isinstance(a, str) and code in ("eq", "ne") and self.pandas:
            if not (self.reads_aggregate(left) or self.reads_aggregate(right)):
                return None
        return bool(getattr(operator, code)(a, b))

    def constant_membership(self, left: ast.expr, right: ast.expr) -> bool | None:
        """``left in right`` for a constant ``left``, else None. A number or a
        Bool is in a list when it equals a member that is not missing. A string
        is in nothing in eval text, as pandas eval (it compares one-item lists),
        and is a substring test in a Python function."""
        flag = self.bool_value(left)
        value = flag if flag is not None else self.constant(left)
        if value is None:
            return None
        raw = dict.get(self.consts, right.id) if isinstance(right, ast.Name) else None
        if isinstance(raw, _Unread) and left in raw.found:
            return raw.found[left]
        unread = isinstance(raw, _Unread) and not isinstance(value, str)
        if unread:
            # Python's `in` of the iterator itself, as pandas runs it: its own
            # __contains__, or a read only up to the first match. An iterator an
            # earlier line read is used up, as in pandas.
            name = cast(ast.Name, right).id
            uses = [
                n
                for n in ast.walk(self.node)
                if isinstance(n, ast.Name) and isinstance(dict.get(self.consts, n.id), _Unread)
            ]
            taken = any(isinstance(v, _Unread) and v.taken for v in dict.values(self.consts))
            if len(uses) > 1 or taken:
                # Iterators can share a source (an alias, a map over another), and each
                # use reads on from the last, in an order the lowering does not keep.
                raise DFTUtilsTranspileError(
                    f"`in` {self.shown.get(name, name)} with another iterator use has no single answer"
                )
            self.refuse_numpy(left)
        else:
            if isinstance(value, str):
                text = self.constant(right)
                if self.pandas and (isinstance(text, str) or self.is_list(right)):
                    # pandas compares a list and a string by `==` and an array row by
                    # row, so no one answer holds.
                    raise DFTUtilsTranspileError(
                        "a string constant `in` a constant has no engine form"
                    )
                return value in text if isinstance(text, str) else None
            if not self.is_list(right):
                return None
            self.refuse_numpy(left, right)
        if isinstance(value, float) and math.isnan(value):
            # Python's `in` finds the same NaN object by identity, lost here.
            raise DFTUtilsTranspileError("NaN `in` a constant has no single answer")
        if unread:
            held: Any = _Held([], cast(_Unread, raw).items)
        else:
            held = self.consts[right.id] if isinstance(right, ast.Name) else None
        if isinstance(held, (_Held, Mapping)):
            # Python's `in` of the container itself, as pandas eval runs it.
            original = getattr(held, "original", None)
            dtype: Any = getattr(original, "dtype", None)
            dtype = getattr(dtype, "subtype", dtype)  # a SparseArray's values
            variable = any(isinstance(n, ast.Name) for n in ast.walk(left))
            if (
                variable
                and not isinstance(held, _Indexed)  # a Series' `in` reads its index
                and getattr(dtype, "kind", "") == "f"
                and getattr(dtype, "itemsize", 8) < 8
            ):
                # NumPy rounds a NumPy scalar by its own type, which is lost here.
                raise DFTUtilsTranspileError(f"`in` a {dtype} array has no single answer")
            container = held.original if isinstance(held, _Held) else held
            maker = type(container).__module__.split(".")[0]
            if variable and maker not in ("builtins", "numpy", "pandas"):
                # A user type's own `in` may read the variable's type, also lost.
                raise DFTUtilsTranspileError(
                    f"`in` a {type(container).__name__} of a variable has no single answer"
                )
            flat = container.ravel() if maker == "numpy" and hasattr(container, "ravel") else ()
            if any(type(v).__name__ == "NAType" for v in flat):
                # NumPy compares every element and pd.NA has no truth value (older
                # NumPy only warns and answers False).
                raise DFTUtilsTranspileError("`in` a NumPy array with pd.NA has no answer")
            try:
                found = bool(value in container)
                if unread:  # the lowering asks again, and the iterator moved on
                    cast(_Unread, raw).found[left] = found
                return found
            except (TypeError, ValueError) as error:
                shown = self.shown.get(cast(ast.Name, right).id, "a constant")
                raise DFTUtilsTranspileError(f"`in` {shown} has no answer: {error}") from error
        if (
            not self.pandas
            and isinstance(right, ast.Name)
            and not isinstance(self.consts[right.id], (list, tuple, set, frozenset))
        ):
            return None  # Python's `in` on another collection, such as a Series, differs
        for m in self.members(right, "`in`"):
            if m is _Missing.NA:
                # Python's `in` asks pd.NA == value, which has no truth value.
                raise DFTUtilsTranspileError("`in` a constant reached pd.NA before a match")
            if isinstance(m, (_Narrow, _Whole)):
                # NumPy compares the member in its own type, lost here.
                raise DFTUtilsTranspileError(
                    f"`in` a list with a {m.dtype} member has no engine form"
                )
            if not isinstance(m, _Missing) and m == value:
                return True
        return False

    def refuse_numpy(self, *nodes: ast.expr) -> None:
        """Raise when a constant in ``nodes`` is a NumPy integer or a NumPy float
        narrower than float64, whose compare NumPy runs in its own types."""
        for node in nodes:
            for n in ast.walk(node):
                if not isinstance(n, ast.Name) or n.id in self.locals:
                    continue
                v = self.consts.get(n.id)
                if isinstance(v, (_Narrow, _Whole)):
                    raise DFTUtilsTranspileError(
                        f"a compare of a {v.dtype} constant has no engine form"
                    )

    def is_none(self, n: ast.expr) -> bool:
        """Whether ``n`` is ``None`` or a variable that holds it."""
        if isinstance(n, ast.Constant):
            return n.value is None
        return (
            isinstance(n, ast.Name)
            and n.id in self.consts
            and n.id not in self.locals
            and self.consts[n.id] is None
        )

    def is_list(self, n: ast.expr) -> bool:
        """Whether ``n`` is a literal list, tuple or set or a variable that holds
        a collection that is not text."""
        if isinstance(n, (ast.List, ast.Tuple, ast.Set)):
            return True
        if not (isinstance(n, ast.Name) and n.id in self.consts and n.id not in self.locals):
            return False
        given = self.consts[n.id]
        return isinstance(given, Iterable) and not isinstance(given, (str, bytes, bytearray))

    def kind(self, n: ast.expr) -> str | None:
        """``"num"``, ``"text"`` or ``"bool"`` when the value type of a subtree is
        known (from the column types the caller gave), else None."""
        if self.bool_value(n) is not None:
            return "bool"
        v = self.constant(n)
        if v is not None:
            return "text" if isinstance(v, str) else "num"
        name = self.field_name(n)
        if name is not None:
            return self.kinds.get(name)
        if isinstance(n, ast.Compare):
            return "bool"
        if isinstance(n, ast.BoolOp):
            return "bool" if _same([self.kind(v) for v in n.values]) == "bool" else None
        if isinstance(n, ast.UnaryOp):
            inner = self.kind(n.operand)
            if isinstance(n.op, (ast.Not, ast.Invert)) or (self.pandas and inner == "bool"):
                return inner if inner == "bool" else None
            return inner if inner == "num" else None
        if isinstance(n, ast.BinOp):
            sides = [self.kind(n.left), self.kind(n.right)]
            if sides == ["text", "text"] and isinstance(n.op, ast.Add):
                return "text"
            joined = _joined(sides)
            if joined == "bool" and isinstance(n.op, (ast.Add, ast.Mult)):
                return "bool"  # the engine adds and multiplies Bools as or and and
            return "num" if joined == "num" else None
        if isinstance(n, ast.IfExp):
            return _same([self.kind(n.body), self.kind(n.orelse)])
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name):
            args = [self.kind(a) for a in n.args]
            if n.func.id in ("int", "float", "len"):
                return "num"
            if n.func.id in ("abs", "round"):
                return _same(args)
            if n.func.id in ("min", "max"):
                return _joined(args)
            return None
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute):
            attr, target = n.func.attr, n.func.value
            if isinstance(target, ast.Name) and self.consts.get(target.id) is math:
                return "bool" if attr in _MATH_TESTS else "num"
            if self.pandas and attr in ("min", "max", "cummin", "cummax", "shift", "diff"):
                return self.kind(target)
            if self.pandas and (attr in _AGGREGATES or attr in _ORDER_METHODS):
                return "num"
            if attr in _BOOL_METHODS:
                return "bool"
            if attr == _STR_PART or attr in _STR_MAP or attr == "replace":
                return "text"
            if attr in ("abs", "round", "clip"):
                return "num" if self.kind(target) == "num" else None
            if attr in ("fillna", "where", "mask"):
                # The kind holds only when the replacement has the same kind or is absent.
                inner = self.kind(target)
                arm = _argument(n, *(("value", 0) if attr == "fillna" else ("other", 1)))
                if arm is None or self.missing(arm) is not None:
                    return inner
                return inner if self.kind(arm) == inner else None
        return None

    def comparison(self, left: ast.expr, code: str, right: ast.expr) -> Expr:
        """One comparison. Two numbers, two strings or two Bools of known type
        compare as they are; other pairs (a type the caller did not give, or a
        timestamp) compare as ``(a - b) op 0``, which the engine orders for every
        type it subtracts. A null on either side gives null. ``True`` and
        ``False`` test a Bool value and are 1 and 0 against a number. In a
        Python function a null text value gives true for ``!=`` and false for
        the others; in eval text only ``==`` and ``!=`` with a string constant
        do, as pandas eval on a ``string`` column."""
        if self.pandas:
            special = self.pandas_comparison(left, code, right)
            if special is not None:
                return special
        left_flag, right_flag = self.bool_value(left), self.bool_value(right)
        if left_flag is not None or right_flag is not None:
            flag = left_flag if left_flag is not None else right_flag
            other = right if left_flag is not None else left
            other_kind = self.kind(other)
            if self.constant(other) is not None or self.bool_value(other) is not None:
                raise DFTUtilsTranspileError("comparison of two constants")
            if other_kind == "bool" and code in ("eq", "ne"):
                value = self.expr(other)
                return value if flag == (code == "eq") else ~value
            if other_kind == "num":
                code = code if right_flag is not None else _FLIP[code]
                return _cmp(self.expr(other), code, int(cast("bool", flag)))
            raise DFTUtilsTranspileError(
                "True and False compare with a Bool or a number of known type"
            )
        lv, rv = self.scalar_or_expr(left), self.scalar_or_expr(right)
        if not isinstance(lv, Expr) and not isinstance(rv, Expr):
            raise DFTUtilsTranspileError("comparison of two constants")
        out: Expr
        if isinstance(lv, Expr) and isinstance(rv, Expr):
            out = self.compare_values(lv, code, rv, self.kind(left), self.kind(right))
        else:
            if not isinstance(lv, Expr):
                lv, rv, code = rv, lv, _FLIP[code]
            assert isinstance(lv, Expr)
            out = _cmp(lv, code, rv)
        if "text" in (self.kind(left), self.kind(right)):
            with_string = isinstance(self.constant(left), str) or isinstance(
                self.constant(right), str
            )
            if not self.pandas or (with_string and code in ("eq", "ne")):
                out = out.fill_null(code == "ne")
        return out

    def pandas_comparison(self, left: ast.expr, code: str, right: ast.expr) -> Expr | None:
        """The pandas eval answer on nullable dtypes where the general rules give
        another: a missing constant, a text value against a value of another
        kind, and a Bool against a number or a Bool constant. None for every
        other pair."""
        if self.is_constant(left) and self.is_constant(right):
            raise DFTUtilsTranspileError("comparison of two constants")
        gap_left, gap_right = self.missing(left), self.missing(right)
        if gap_left is not None or gap_right is not None:
            gap = gap_left if gap_left is not None else gap_right
            value = right if gap_left is not None else left
            v = self.expr(value)
            if self.kind(value) == "text" or gap is _Missing.NA:
                return self._bool_null()
            if code in ("eq", "ne"):
                return self._known(v, code == "ne", [v])
            if gap is _Missing.NAN:
                return self._known(v, False, [v])
            raise DFTUtilsTranspileError("None compares with == and != only")
        left_kind, right_kind = self.kind(left), self.kind(right)
        kinds = (left_kind, right_kind)
        if (
            left_kind is not None
            and right_kind is not None
            and (left_kind == "text") != (right_kind == "text")
        ):
            if code not in ("eq", "ne"):
                other_kind = left_kind if right_kind == "text" else right_kind
                raise DFTUtilsTranspileError(
                    f"text has no order against a {_KIND_NAME[other_kind]}"
                )
            strings = [n for n in (left, right) if isinstance(self.constant(n), str)]
            if strings:
                other = right if strings[0] is left else left
                return _constant_mask(self.expr(other), code == "ne")
            values = [self.expr(n) for n in (left, right) if not self.is_constant(n)]
            return self._known(values[0], code == "ne", values)
        if set(kinds) == {"bool", "num"} or (
            kinds == ("bool", "bool") and code not in ("eq", "ne")
        ):
            sides = [n for n in (left, right) if self.is_constant(n)]
            if len(sides) == 1:
                number = sides[0]
                truth = self.bool_value(number)
                bound = self.constant(number) if truth is None else int(truth)
                if isinstance(bound, (int, float)):
                    flag = left if number is right else right
                    code = code if number is right else _FLIP[code]
                    return _cmp(self.expr(flag).cast("float64"), code, bound)
        return None

    def is_constant(self, n: ast.expr) -> bool:
        """Whether ``n`` is a number, string, Bool or missing constant or variable."""
        return (
            self.constant(n) is not None
            or self.bool_value(n) is not None
            or self.missing(n) is not None
        )

    def missing(self, n: ast.expr) -> _Missing | None:
        """Which missing value ``n`` stands for: the constant ``None`` or a variable
        that holds a null; None when it is not one."""
        if isinstance(n, ast.Constant):
            return _Missing.NONE if n.value is None else None
        if isinstance(n, ast.Name) and n.id in self.consts and n.id not in self.locals:
            return _missing_kind(self.consts[n.id])
        if not self.has_values:
            return None
        made = self.call_value(n)
        if made is None and self.reads_aggregate(n):
            made = self.missing_result(n)
        if isinstance(made, float) and math.isnan(made):
            return _Missing.NAN
        return made if isinstance(made, _Missing) else None

    def missing_result(self, n: ast.expr) -> int | float | str | _Missing | None:
        """``pd.NA`` for an operator on constants of which one is an aggregate
        with no value, else the number it gives, if any."""
        if isinstance(n, ast.BinOp):
            sides = [n.left, n.right]
        elif isinstance(n, ast.UnaryOp):
            sides = [n.operand]
        elif isinstance(n, ast.Compare) and len(n.ops) == 1:
            sides = [n.left, n.comparators[0]]
        else:
            return None
        gaps = [self.missing(side) for side in sides]
        if _Missing.NA not in gaps:
            return self.constant(n)
        known = all(
            gap is not None or self.constant(side) is not None or self.bool_value(side) is not None
            for gap, side in zip(gaps, sides)
        )
        return _Missing.NA if known else None

    def reads_aggregate(self, n: ast.AST) -> bool:
        return id(n) in self.aggregates

    def row_nodes(self, n: ast.AST) -> Iterator[ast.AST]:
        """``ast.walk`` without what is inside an aggregate, whose columns give
        no row of the result."""
        if not self.reads_aggregate(n):
            return ast.walk(n)
        if _is_aggregate(n):
            return iter(())
        inner = (self.row_nodes(child) for child in ast.iter_child_nodes(n))
        return itertools.chain([n], *inner)

    def is_math(self, n: ast.expr) -> bool:
        """Whether ``n`` names the ``math`` module."""
        return (
            isinstance(n, ast.Name)
            and n.id != self.row_param
            and n.id not in self.locals
            and n.id not in self.bound
            and self.consts.get(n.id) is math
        )

    def call_value(self, n: ast.expr) -> int | float | str | _Missing | None:
        """The one value of a ``math`` constant, of a ``math`` call on constants
        or, in eval text, of an aggregate (``pd.NA`` when it has none); None for
        any other node."""
        if not self.has_values or not isinstance(n, (ast.Call, ast.Attribute)):
            return None
        if isinstance(n, ast.Attribute) and self.is_math(n.value):
            v = getattr(math, n.attr, None)
            return v if isinstance(v, float) else None
        if not isinstance(n, ast.Call) or not isinstance(n.func, ast.Attribute):
            return None
        if self.is_math(n.func.value):
            return self.math_value(n, n.func.attr)
        if not self.pandas or not _is_aggregate(n):
            return None
        key = id(n)
        if key not in self.reduced:
            self.reduced[key] = self.aggregate(n)
        value = self.reduced[key]
        return _Missing.NA if value is None else value

    def math_value(self, n: ast.Call, name: str) -> int | float | _Missing | None:
        """``math.name(...)`` of constants as Python gives it, else None."""
        func = None if name.startswith("_") or n.keywords else getattr(math, name, None)
        if not callable(func) or not n.args:
            return None
        args: list[object] = []
        for a in n.args:
            if self.missing(a) is _Missing.NA and self.reads_aggregate(a):
                return _Missing.NA
            flag = self.bool_value(a)
            v = flag if flag is not None else self.constant(a)
            if v is None:
                return None
            args.append(v)
        try:
            out = func(*args)
        except (ValueError, ArithmeticError, TypeError):
            if self.pandas:
                raise
            return None  # a Python function may never run this branch
        return out if isinstance(out, (int, float)) else None

    def aggregate(self, n: ast.Call) -> int | float | str | None:
        """The reduction the aggregate call ``n`` names, over the present values
        of its owner on the eval frame, None when it has no value. A NaN is a
        missing value, as pandas skips it."""
        func = cast(ast.Attribute, n.func)
        name = func.attr
        given = self.keywords(name, n, _AGGREGATES[name])
        if self.evaluate is None:
            raise DFTUtilsTranspileError(f".{name} needs the rows of a frame")
        owner = self.expr(func.value)
        if isinstance(owner, Lit):
            raise DFTUtilsTranspileError(f".{name} of a constant has no engine form")
        column = self.evaluate(owner)
        dtype = column.dtype
        number = dtype.is_numeric or dtype == DType.BOOL
        takes = (
            name in ("count", "nunique")
            or (number and not (name == "quantile" and dtype == DType.BOOL))
            or (dtype.is_text and name in ("min", "max"))
        )
        if not takes:
            raise TypeError(f".{name} does not take a {dtype.name} column")
        if dtype.is_float:
            column = column.fill_nan(None)
        elif dtype == DType.BOOL and name in ("std", "var", "prod"):
            column = column.cast(DType.INT64)  # the engine has no Bool form of these
        value: int | float | str | None
        if name in ("any", "all"):
            test = column if dtype == DType.BOOL else column.ne(0)
            value = test.any() if name == "any" else not (~test).any()
        elif name in ("std", "var"):
            ddof = self.whole(given.get("ddof"), 1, f"{name} ddof")
            value = column.std(ddof) if name == "std" else column.var(ddof)
            value = None if value is None or math.isnan(value) else value
        elif name == "mean" and dtype in (DType.INT64, DType.UINT64):
            from ._dataframe import DataFrame

            # Series.mean adds in 64 bits, which wraps; the frame's mean is exact.
            value = cast("float | None", DataFrame.from_dict({"v": column}).mean()["v"][0])
        elif name == "quantile":
            q = self.constant(given["q"]) if "q" in given else 0.5
            if not isinstance(q, (int, float)):
                raise DFTUtilsTranspileError("quantile needs one number")
            value = column.quantile(q)
            # pandas keeps a whole result an integer when the column holds a null.
            if (
                dtype.is_integer
                and value is not None
                and value == int(value)
                and column.null_count
                and not self.numpy_made(func.value)
            ):
                value = int(value)
        else:
            value = cast("Callable[[], int | float | str | None]", getattr(column, name))()
            if dtype == DType.BOOL and name in ("min", "max") and value is not None:
                value = bool(value)
        if value is None and self.numpy_made(func.value):
            return math.nan
        return value

    def order(self, target: Expr, method: str, n: ast.Call) -> Expr:
        """``rank``, ``shift``, ``diff`` or a running op, as pandas gives it: a
        numpy integer column becomes float64 where a row has no value, a
        nullable one keeps its type."""
        owner = cast(ast.Attribute, n.func).value
        given = self.keywords(method, n, _ORDER_METHODS[method])
        kind = self.kind(owner)
        if method == "rank":
            how = self.constant(given["method"]) if "method" in given else "average"
            ways = ("average", "min", "max", "first", "dense")
            if not isinstance(how, str) or how not in ways:
                raise DFTUtilsTranspileError(f"rank method {how!r} has no engine form")
            up = self._flag(given.get("ascending"), True, "rank ascending")
            out = target.rank(how, descending=not up)
            return out if self.int_type(n) is None else out.cast("uint64")
        if method in ("shift", "diff"):
            periods = self.periods(n)
            t = self.int_type(owner) if self.null_call(n) else None
            narrow = method == "diff" and t in (DType.INT8, DType.INT16)
            if narrow:
                target = Cast(int(DType.FLOAT32), target)  # pandas subtracts these with no wrap
            before = target.shift(periods)
            if method == "shift":
                out = before
            elif kind == "bool":
                out = _cmp(target, "ne", before)
            else:
                out = target - before
            return out if t is None or narrow else Cast(int(DType.FLOAT64), out)
        if kind == "bool" and method in ("cumsum", "cumprod"):
            target = target.cast("int64")
        elif kind == "num" and not self.is_int(owner):
            target = target.fill_nan(None)  # pandas skips a NaN
        return cast("Callable[[], Expr]", getattr(target, method))()

    def periods(self, n: ast.Call) -> int:
        given = self.keywords(cast(ast.Attribute, n.func).attr, n, ("periods",))
        return self.whole(given.get("periods"), 1, "periods")

    def whole(self, node: ast.expr | None, default: int, what: str) -> int:
        v = default if node is None else self.constant(node)
        if not isinstance(v, int):
            raise DFTUtilsTranspileError(f"{what} needs a whole number")
        return v

    def keywords(self, method: str, n: ast.Call, params: Sequence[str]) -> dict[str, ast.expr]:
        if n.args and method in _KEYWORD_ONLY:
            raise DFTUtilsTranspileError(f".{method} takes its arguments by keyword")
        return self._bind(method, n, params)

    def made_int_type(self, n: ast.Call) -> _IntType:
        """The integer type of an order method's column, or of a ``min`` or
        ``max`` with no value; None when it is not an integer."""
        func = cast(ast.Attribute, n.func)
        if func.attr == "rank":
            average = _argument(n, "method", 1)
            default = average is None or self.constant(average) == "average"
            return None if default or self.numpy_made(func.value) else DType.UINT64
        held = self.int_type(func.value)
        if func.attr not in ("cumsum", "cumprod"):
            return held if func.attr in _ORDER_METHODS or func.attr in ("min", "max") else None
        if self.kind(func.value) == "bool":
            return DType.INT64
        if not isinstance(held, DType) or held.int_range is None:
            return held
        return DType.UINT64 if held.int_range[0] == 0 else DType.INT64

    def made_expr(self, n: ast.expr, value: int | float | str | _Missing) -> Expr:
        """The value of ``call_value`` as an expression; a missing one is a null
        of the type the aggregate gives."""
        if isinstance(value, bool):
            if not self.columns:
                raise DFTUtilsTranspileError(f"constant {value!r} is not a number")
            return _constant_mask(self.column(self.columns[0]), value)
        if isinstance(value, _Missing):
            kind = self.kind(n)
            if kind == "bool":
                return self._bool_null()
            if kind == "text":
                return self._null().cast("string")
            t = self.int_type(n)
            return Cast(int(t), self._null()) if isinstance(t, DType) else self._null()
        if isinstance(value, int):
            return self.int_lit(value) if _is_aggregate(n) else lit(_int64(value))
        if isinstance(value, str):
            return self._null().cast("string").fillna(value)
        return lit(value)

    def one_value(self) -> _OneValue | None:
        """The value of a line that an aggregate or ``math`` makes one constant,
        as pandas gives a scalar for it; None for any other line."""
        body = cast(ast.Lambda, self.node).body
        if not any(
            isinstance(m, ast.expr) and self.call_value(m) is not None for m in ast.walk(body)
        ):
            return None
        flag = self.bool_value(body)
        value = flag if flag is not None else self.constant(body)
        if value is not None:
            return _OneValue(_int64(value, top=2**64))
        return _OneValue(None) if self.missing(body) is not None else None

    def _known(self, like: Expr, flag: bool, values: list[Expr]) -> Expr:
        """``flag`` on each row where every one of ``values`` is set, else null."""
        known = values[0].is_not_null()
        for v in values[1:]:
            known = known & v.is_not_null()
        return Select(known, _constant_mask(like, flag), self._bool_null())

    def _bool_null(self) -> Expr:
        return _cmp(self._null(), "eq", 0)

    @staticmethod
    def compare_values(lv: Expr, code: str, rv: Expr, left: str | None, right: str | None) -> Expr:
        if left is not None and left == right:
            return _cmp(lv, code, rv)
        # A Bool is 0 or 1 against a number; a difference could overflow at the
        # Int64 and UInt64 limits.
        if "bool" in (left, right) and "text" not in (left, right):
            if left == "bool":
                return _cmp(lv.cast("int64"), code, rv)
            return _cmp(lv, code, rv.cast("int64"))
        # a < b  <=>  (a - b) < 0
        return _cmp(lv - rv, code, 0)

    def inline(self, callee: Callable[..., object], args: list[ast.expr]) -> Expr:
        """A call to another plain Python function: lower its body with each
        parameter bound to the argument expression (or constant)."""
        if self.depth >= _MAX_INLINE_DEPTH:
            raise DFTUtilsTranspileError("calls nest too deep (recursion?)")
        node = source_node(callee)
        params = (
            [a.arg for a in node.args.args]
            if isinstance(node, (ast.FunctionDef, ast.Lambda))
            else []
        )
        if len(params) != len(args):
            raise DFTUtilsTranspileError(
                f"{getattr(callee, '__name__', 'function')} takes {len(params)} argument(s), called with {len(args)}"
            )
        bound: dict[str, Expr] = {}
        ints: dict[str, bool] = {}
        for p, a in zip(params, args):
            v = self.scalar_or_expr(a)
            bound[p] = v if isinstance(v, Expr) else lit(v)
            ints[p] = self.is_int(a)
        return _Lowering(callee, node, None, bound, self.depth + 1, None, ints).lower()

    def null_test(self, left: ast.expr, right: ast.expr, negate: bool) -> Expr:
        """``x is None`` / ``x is not None``: the null mask of ``x``."""
        none_left = isinstance(left, ast.Constant) and left.value is None
        none_right = isinstance(right, ast.Constant) and right.value is None
        if none_left == none_right:
            raise DFTUtilsTranspileError("`is` compares a value with None only")
        value = self.scalar_or_expr(right if none_left else left)
        if not isinstance(value, Expr):
            raise DFTUtilsTranspileError("`is None` needs a value on the other side")
        return value.is_not_null() if negate else value.is_null()

    def membership(self, left: ast.expr, right: ast.expr, negate: bool) -> Expr:
        if self.constant_membership(left, right) is not None:
            raise DFTUtilsTranspileError("`in` of two constants")
        lv = self.scalar_or_expr(left)
        if isinstance(lv, str) and self.pandas:
            # pandas eval reads `"v" in s` as `s.isin(["v"])`.
            found = self.member_test(self.expr(right), self.kind(right), [lv])
            return ~found if negate else found
        if isinstance(lv, str):
            # "sub" in value: a substring test
            return ~self.expr(right).contains(lv) if negate else self.expr(right).contains(lv)
        if not isinstance(lv, Expr):
            if self.pandas and self.field_name(right) is not None:
                raise TypeError("a number `in` a column: pandas tests the index labels")
            raise DFTUtilsTranspileError("`in` needs a value on the left")
        if self.pandas and isinstance(self.constant(right), str):
            if isinstance(left, (ast.BinOp, ast.UnaryOp, ast.BoolOp, ast.Compare)):
                # pandas passes an operator's result to isin with the string.
                self.refuse_scalar_isin(".isin", self.constant(right))
            # pandas eval reads `s in @v` with a string `v` as `s.isin([v])`.
            members: list[_Member] = [cast(str, self.constant(right))]
        else:
            members = self.members(right, "`in`")
        found = self.member_test(lv, self.kind(left), members)
        return ~found if negate else found

    def member_test(self, value: Expr, kind: str | None, members: list[_Member]) -> Expr:
        """``value`` is one of ``members``, as pandas ``isin``. A missing member
        matches the null rows; in eval text a number or Bool value is matched
        only by ``pd.NA``, as pandas on nullable dtypes. A value of another
        family than ``value``'s known kind (a number for text) matches nothing."""
        gaps = [v for v in members if isinstance(v, _Missing)]
        given = [v for v in members if not isinstance(v, _Missing)]
        if not self.pandas:
            # In a Python function a NaN is a value to match, not a null.
            given += [math.nan for g in gaps if g is _Missing.NAN]
            wants_null = any(g is not _Missing.NAN for g in gaps)
        elif kind in ("num", "bool"):
            wants_null = _Missing.NA in gaps
        else:
            wants_null = bool(gaps)
        if kind in ("text", "num", "bool"):
            text = kind == "text"
            given = [v for v in given if isinstance(v, str) == text]
        found = value.is_in(given)
        return found | value.is_null() if wants_null else found

    def members(self, node: ast.expr, what: str) -> list[_Member]:
        """The constants of a literal list, tuple or set, or of a list
        variable; a missing value is the :class:`_Missing` it stands for."""
        values: list[object] = []
        if isinstance(node, (ast.List, ast.Tuple, ast.Set)):
            for e in node.elts:
                gap = self.missing(e)
                if gap is not None:
                    values.append(gap)
                    continue
                flag = self.bool_value(e)
                if flag is not None:
                    values.append(flag)
                    continue
                v = self.constant(e)
                if v is None:
                    v = self.scalar_of_constants(e)
                if v is None:
                    raise DFTUtilsTranspileError(f"{what} needs a list of constants")
                values.append(_int64(v, top=2**64))  # is_in takes uint64 values too
        elif isinstance(node, ast.Name) and node.id in self.consts:
            given = self.consts[node.id]
            if isinstance(given, (str, bytes, bytearray)) or not isinstance(given, Iterable):
                self.refuse_scalar_isin(what, given)
                shown = self.shown.get(node.id, node.id)
                raise DFTUtilsTranspileError(
                    f"{what} needs a list, but {shown} is a {type(given).__name__}"
                )
            for v in given:
                gap = _missing_kind(v)
                values.append(_int64(v, top=2**64) if gap is None else gap)
            pandas_held = isinstance(given, _Held) and type(given.original).__module__.startswith(
                "pandas"
            )
            if pandas_held and any(isinstance(v, _Missing) for v in values):
                # pandas isin matches a null row by pd.NA in a pandas container
                # by the dtypes of both sides, which the engine does not keep.
                raise DFTUtilsTranspileError(f"{what} a pandas container with a missing value")
        else:
            flag = self.bool_value(node)
            value = flag if flag is not None else self.constant(node)
            if value is None and not isinstance(node, ast.Constant):
                value = self.scalar_of_constants(node)
            if value is not None or isinstance(node, ast.Constant):  # None is a scalar too
                self.refuse_scalar_isin(what, value)
            raise DFTUtilsTranspileError(f"{what} needs a literal list or a list variable")
        if any(not isinstance(v, (_Missing, str, int, float)) for v in values):
            raise DFTUtilsTranspileError(f"{what} needs a list of constants")
        return cast("list[_Member]", values)

    def scalar_of_constants(self, node: ast.expr) -> int | float | str | None:
        """The value of operators on constants, such as ``1 + 1`` or ``@v + "c"``."""
        if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
            a, b = self.scalar_of_constants(node.left), self.scalar_of_constants(node.right)
            if isinstance(a, str) and isinstance(b, str):
                return a + b
        return self.constant(node)

    def refuse_scalar_isin(self, what: str, value: object) -> None:
        """Raise pandas' ``TypeError`` for ``.isin`` of one scalar in eval text."""
        if self.pandas and what == ".isin":
            raise TypeError(
                "only list-like objects are allowed to be passed to isin(),"
                f" you passed a `{type(value).__name__}`"
            )

    def bool_flag(self, value: ast.expr, owner: ast.expr, method: str) -> bool | None:
        """The ``True`` / ``False`` that ``value`` fills a Bool column with, None for a
        value that is not a constant; a Bool constant on another column, or a
        number constant on a Bool column, raises, as pandas does."""
        flag = self.bool_value(value)
        owner_kind = self.kind(owner)
        # A Python function (apply) gives no column kinds; eval text gives every one.
        if flag is not None and owner_kind != "bool" and (self.pandas or owner_kind is not None):
            raise DFTUtilsTranspileError(f".{method} with True or False needs a Bool column")
        if flag is None and owner_kind == "bool" and self.kind(value) == "num":
            raise DFTUtilsTranspileError(f".{method} of a Bool column needs True or False")
        return flag

    def typed_null(self, owner: ast.expr) -> Expr:
        """A null of the column type of ``owner``, for a replacement that is missing."""
        owner_kind = self.kind(owner)
        if owner_kind == "bool":
            return self._bool_null()
        if owner_kind == "text":
            return self._null().cast("string")
        if self.field_name(owner) in self.unsigned:
            # An Int64 null beside a UInt64 column has no common type.
            return self._null().cast("uint64")
        return self._null().cast("int64") if self.is_int(owner) else self._null()

    def _bind(self, method: str, n: ast.Call, params: Sequence[str]) -> dict[str, ast.expr]:
        """The positional and keyword arguments of a method call by parameter
        name; an unknown or repeated one raises, naming it."""
        if len(n.args) > len(params):
            raise DFTUtilsTranspileError(f".{method} takes at most {len(params)} argument(s)")
        got: dict[str, ast.expr] = dict(zip(params, n.args))
        for k in n.keywords:
            if k.arg is None or k.arg not in params:
                raise DFTUtilsTranspileError(f"keyword {k.arg!r} has no engine form for .{method}")
            if k.arg in got:
                raise DFTUtilsTranspileError(f".{method} got {k.arg!r} twice")
            got[k.arg] = k.value
        return got

    def _flag(self, node: ast.expr | None, default: bool, what: str) -> bool:
        if node is None:
            return default
        flag = self.bool_value(node)
        if flag is None:
            raise DFTUtilsTranspileError(f"{what} needs True or False")
        return flag

    def _bound(self, node: ast.expr | None, what: str, in_range: bool = True) -> int | float | None:
        """A number, or None for an absent bound (omitted or the literal None);
        an int past the integer range raises unless ``in_range`` is False."""
        if node is None or self.missing(node) is not None:
            return None
        v = self.constant(node)
        if not isinstance(v, (int, float)):
            raise DFTUtilsTranspileError(f"{what} needs a number")
        return _int64(v) if in_range else v

    def _null(self) -> Expr:
        self.uses_null = True
        return col(NULL_COLUMN)

    def split_part(self, split: ast.expr, index: ast.expr) -> Expr:
        """``x.str.split(sep).str[i]``: part ``i`` of the split, null past the end.
        Only this form lowers a split, so a list never reaches other code. On
        text, ``x.str[i]`` is character ``i``, null past the end."""
        if not (
            isinstance(split, ast.Call)
            and isinstance(split.func, ast.Attribute)
            and split.func.attr in _SPLITS
        ):
            at = self.constant(index)
            if self.kind(split) != "text" or not isinstance(at, int):
                raise DFTUtilsTranspileError(
                    ".str[i] takes a whole number on text or a part of a split"
                )
            return self.expr(split).str.get(at)
        method = split.func.attr
        args = self._bind(method, split, ("pat", "n"))
        pat = self.constant(args.get("pat") or _missing(method))
        # pandas takes None for no limit and a bool as 0 or 1.
        limit = args.get("n")
        flag = None if limit is None else self.bool_value(limit)
        if limit is None or self.is_none(limit):
            most: object = -1
        else:
            most = int(flag) if flag is not None else self.constant(limit)
        if not isinstance(most, int):
            raise DFTUtilsTranspileError(f"{method} n= needs a whole number")
        if not isinstance(pat, str) or not pat:
            raise DFTUtilsTranspileError(f"{method} needs a literal, non-empty separator")
        # pandas reads a longer split separator as a regex.
        if method == "split" and len(pat) > 1 and most < -1:
            # pandas splits a longer separator by a regex, which reads n < -1 as no split.
            raise DFTUtilsTranspileError(
                f"split n={most} with a longer separator has no engine form"
            )
        if method == "split" and len(pat) > 1 and any(c in _REGEX_CHARS for c in pat):
            raise DFTUtilsTranspileError("split needs a separator with no regex character")
        at = self.constant(index)
        if not isinstance(at, int):
            raise DFTUtilsTranspileError(".str[i] needs a literal whole number")
        value = self.expr(split.func.value)
        parts = value.rsplit(pat, n=most) if method == "rsplit" else value.split(pat, n=most)
        return parts.get(at)

    def method(self, target: Expr, method: str, n: ast.Call) -> Expr | None:
        """The pandas methods with an engine form beyond the string and null
        tests; None when ``method`` is not one of them."""
        if self.pandas and method in _ORDER_METHODS:
            return self.order(target, method, n)
        if method == "abs":
            self._bind(method, n, ())
            return target.abs()
        if method == "isin":
            values = self._bind(method, n, ("values",)).get("values") or _missing("isin")
            owner = cast(ast.Attribute, n.func).value
            return self.member_test(target, self.kind(owner), self.members(values, ".isin"))
        if method == "fillna":
            arg = self._bind(method, n, ("value",)).get("value") or _missing("fillna")
            if self.missing(arg) is not None:
                return target
            # A numpy integer column read directly holds no null, so no row is
            # filled and pandas returns the column as it is, in its own type.
            # Any other owner can make a null (`5 % z`, a `where`), so it is
            # filled as a column would be.
            fill_owner = cast(ast.Attribute, n.func).value
            if self.field_name(fill_owner) is not None and self.numpy_int(fill_owner):
                return target
            t = self.int_owner(cast(ast.Attribute, n.func).value)
            whole, error = self.held_fill(t, arg, method) if t is not None else (None, None)
            if error is not None:
                self.checks.append((target.isna(), error))
                return target
            flag = self.bool_flag(arg, cast(ast.Attribute, n.func).value, method)
            if flag is not None:
                return Select(target.isna(), _constant_mask(target, flag), target)
            v = self.scalar_or_expr(arg) if whole is None else whole
            if isinstance(v, Expr):
                # A column that fills a column of an integer type it cannot
                # share is cast to it, as the value of a where is.
                owner = cast(ast.Attribute, n.func).value
                held = self.other_int_fill(owner, arg, target.isna(), "mask")
                return Select(target.isna(), v if held is None else held, target)
            return target.fillna(cast("int | float", v))
        if method == "clip":
            a = self._bind(method, n, ("lower", "upper"))
            t = self.int_owner(cast(ast.Attribute, n.func).value)
            if t is not None:
                lo_i, hi_i = self.int_clip_bounds(target, t, a.get("lower"), a.get("upper"))
                out = target
                if lo_i is not None:
                    b = self.int_lit(lo_i)
                    out = Select(_cmp(target, "lt", b), b, out)
                if hi_i is not None:
                    b = self.int_lit(hi_i)
                    out = Select(_cmp(target, "gt", b), b, out)
                return out
            owner_t = self.int_type(cast(ast.Attribute, n.func).value)
            int_range = owner_t.int_range if self.pandas and isinstance(owner_t, DType) else None
            lo, hi = (
                self._bound(a.get("lower"), "clip lower", int_range is None),
                self._bound(a.get("upper"), "clip upper", int_range is None),
            )
            # pandas swaps bounds given the wrong way round and a NaN bound
            # clips nothing.
            lo, hi = (None if b is not None and b != b else b for b in (lo, hi))
            # A whole float bound counts as an int, as pandas keeps an integer
            # column then; -0.0 keeps its sign.
            lo, hi = (
                int(b)
                if isinstance(b, float)
                and b.is_integer()
                and -(2**63) <= b < 2**63
                and (b != 0 or math.copysign(1.0, b) > 0)
                else b
                for b in (lo, hi)
            )
            if lo is not None and hi is not None and lo > hi:
                lo, hi = hi, lo
            # A bound no value of an integer column passes replaces none, and
            # pandas keeps the column's type.
            if int_range is not None:
                t_lo, t_hi = int_range
                lo = None if lo is not None and lo <= t_lo else lo
                hi = None if hi is not None and hi >= t_hi else hi
                top = 2**64 if t_hi == 2**64 - 1 else 2**63
                lo, hi = (_int64(b, top) if b is not None else None for b in (lo, hi))
                bound = [
                    b
                    for b in (lo, hi)
                    if b is not None and not (isinstance(b, int) and t_lo <= b <= t_hi)
                ]
                if bound:
                    # A bound the type cannot hold widens the column only when
                    # it replaces a row, as pandas does.
                    replaced = _constant_mask(target, False)
                    for edge, code in ((lo, "lt"), (hi, "gt")):
                        if edge is not None:
                            replaced = replaced | self.clip_test(target, code, edge, t_lo)
                    if self.kept_if_none(target, replaced):
                        return target
                    if t_lo == 0 and any(b < 0 for b in bound):
                        # UInt64 and a negative value meet as floats.
                        target = target.cast("float64")
                        lo, hi = (float(b) if b is not None else None for b in (lo, hi))
            # Selects, not the polars clip, so a bound past an integer column
            # widens it; the lower one first, so a negative bound makes an
            # unsigned column signed before a large upper one widens it.
            out = target
            if lo is not None:
                b_lo = self.int_lit(lo) if isinstance(lo, int) else lit(lo)
                out = Select(_cmp(target, "lt", b_lo), b_lo, out)
            if hi is not None:
                b_hi = self.int_lit(hi) if isinstance(hi, int) else lit(hi)
                out = Select(_cmp(target, "gt", b_hi), b_hi, out)
            return out
        if method == "round":
            digits = (
                self._bound(self._bind(method, n, ("decimals",)).get("decimals"), "round decimals")
                or 0
            )
            if not isinstance(digits, int) or digits < 0:
                raise DFTUtilsTranspileError("round takes a whole number of decimals, zero or more")
            if digits == 0:
                return target.round()
            scale = 10**digits
            return cast("Expr", (target * scale).round() / scale)
        if method in ("where", "mask"):
            a = self._bind(method, n, ("cond", "other"))
            if "cond" not in a:
                raise DFTUtilsTranspileError(f".{method} needs a condition")
            cond = self.expr(a["cond"])
            owner = cast(ast.Attribute, n.func).value
            other = a.get("other")
            other_e: Expr | int | float
            if other is None or self.missing(other) is not None:
                other_e = self.typed_null(owner)
            else:
                t = self.int_owner(owner)
                replaced = cond.fill_null(True) if method == "mask" else (~cond).fill_null(True)
                if self.holds(owner, other) is False:
                    # A value a numpy column cannot hold widens it only when it
                    # replaces a row, as pandas does.
                    if self.kept_if_none(target, replaced):
                        return target
                    v_raw = self.raw_number(other)
                    owner_t = self.int_type(owner)
                    if (
                        isinstance(owner_t, DType)
                        and owner_t.int_range is not None
                        and owner_t.int_range[0] == 0
                        and v_raw is not None
                        and v_raw < 0
                    ):
                        # UInt64 and a negative value meet as floats.
                        f = target.cast("float64")
                        if method == "where":
                            return f.where(cond, float(v_raw))
                        return f.mask(cond.fill_null(True), float(v_raw))
                whole, error = self.held_fill(t, other, method) if t is not None else (None, None)
                flag = self.bool_flag(other, owner, method) if error is None else None
                held = self.other_int_fill(owner, other, cond, method) if error is None else None
                if error is not None:
                    # No row changes unless the check raises.
                    self.checks.append((replaced, error))
                    other_e = target
                elif flag is not None:
                    other_e = _constant_mask(target, flag)
                elif held is not None:
                    other_e = held
                else:
                    v = self.scalar_or_expr(other) if whole is None else self.int_lit(whole)
                    if isinstance(v, int) and v >= 2**63 and self.holds(owner, other):
                        v = self.int_lit(v)
                    other_e = lit(v) if isinstance(v, str) else v
            if method == "where":
                out = target.where(cond, other_e)
            else:
                # pandas replaces a row whose mask condition is NA; a
                # comparison with a NaN is False, so it holds no null.
                out = target.mask(cond.fill_null(True), other_e)
            # A null in a numpy integer column makes it float64 in pandas.
            return out.cast("float64") if self.null_call(n) else out
        return None

    def call(self, n: ast.Call) -> Expr:
        f = n.func
        if n.keywords and (
            isinstance(f, ast.Name)
            or (
                isinstance(f, ast.Attribute)
                and isinstance(f.value, ast.Name)
                and self.consts.get(f.value.id) is math
            )
        ):
            raise DFTUtilsTranspileError("keyword arguments have no engine form")
        if isinstance(f, ast.Name):
            name = f.id
            args = n.args
            if name == "abs" and len(args) == 1:
                return self.expr(args[0]).abs()
            if name in ("min", "max") and len(args) >= 2:
                vals = [self.scalar_or_expr(a) for a in args]
                if not any(isinstance(v, Expr) for v in vals):
                    raise DFTUtilsTranspileError(f"{name} of constants only")
                kinds = [self.kind(a) for a in args]
                if _joined(kinds) == "num" and "bool" in kinds:
                    # A Bool is 1 or 0 here, in the integer type a UInt64 column needs.
                    wide = any(
                        self.field_name(x) in self.unsigned
                        for a in args
                        for x in ast.walk(a)
                        if isinstance(x, ast.expr)
                    )
                    vals = [
                        v.cast("uint64" if wide else "int64")
                        if k == "bool" and isinstance(v, Expr)
                        else v
                        for v, k in zip(vals, kinds)
                    ]
                    kinds = ["num" if k == "bool" else k for k in kinds]
                out = vals[0] if isinstance(vals[0], Expr) else lit(vals[0])
                for i, v in enumerate(vals[1:], 1):
                    ve = v if isinstance(v, Expr) else lit(v)
                    code = "lt" if name == "min" else "gt"
                    cond = self.compare_values(out, code, ve, _joined(kinds[:i]), kinds[i])
                    out = Select(cond, out, ve)
                return out
            if name == "int" and len(args) == 1:
                return self.expr(args[0]).cast("int64")
            if name == "float" and len(args) == 1:
                return self.expr(args[0]).cast("float64")
            if name == "len" and len(args) == 1:
                return self.expr(args[0]).len_chars()
            if name == "round" and len(args) == 1:
                return self.expr(args[0]).round()
            callee = self.consts.get(name)
            if self.func is not None and callable(callee) and hasattr(callee, "__code__"):
                return self.inline(callee, args)
            raise DFTUtilsTranspileError(
                f"call to {self.shown.get(name, name)!r} has no engine form"
            )
        if isinstance(f, ast.Attribute):
            if isinstance(f.value, ast.Name) and self.consts.get(f.value.id) is math:
                op = _MATH.get(f.attr) or _MATH_TESTS.get(f.attr)
                if (op is None and f.attr != "fabs") or len(n.args) != 1:
                    raise DFTUtilsTranspileError(f"math.{f.attr} has no engine form")
                value = self.expr(n.args[0])
                if isinstance(value, Lit):
                    raise DFTUtilsTranspileError(f"math.{f.attr} of this constant has no value")
                if op is None:
                    return value.cast("float64").abs()
                return cast("Expr", getattr(value, op)())
            if f.attr == _STR_PART and self.func is None and len(n.args) == 1:
                return self.split_part(f.value, n.args[0])
            if f.attr == _STR_PART:
                raise DFTUtilsTranspileError(f"method .{_STR_PART} has no engine form")
            target = self.expr(f.value)
            method = f.attr
            if self.pandas and isinstance(target, Lit):
                raise DFTUtilsTranspileError(f".{method} of a constant has no engine form")
            if method in _STR_MAP and not n.args:
                return cast("Expr", getattr(target, _STR_MAP[method])())
            if method in ("startswith", "endswith") and len(n.args) == 1:
                pat = self.constant(n.args[0])
                if not isinstance(pat, str):
                    raise DFTUtilsTranspileError(f"{method} needs a literal string")
                found = target.starts_with(pat) if method == "startswith" else target.ends_with(pat)
                return self.text_test(f.value, found)
            if method == "replace" and len(n.args) == 2:
                old, new = self.constant(n.args[0]), self.constant(n.args[1])
                if not isinstance(old, str) or not isinstance(new, str):
                    raise DFTUtilsTranspileError("replace needs two literal strings")
                return target.replace_all(old, new)
            if method == "contains":  # pandas str.contains: a regex search unless regex=False
                a = self._bind(method, n, ("pat", "case", "flags", "na", "regex"))
                for unsupported in ("flags", "na"):
                    if unsupported in a:
                        raise DFTUtilsTranspileError(f"contains {unsupported}= has no engine form")
                pat = self.constant(a["pat"]) if "pat" in a else None
                if not isinstance(pat, str):
                    raise DFTUtilsTranspileError("contains needs a literal string")
                case = self._flag(a.get("case"), True, "contains case")
                if self._flag(a.get("regex"), True, "contains regex"):
                    return self.text_test(f.value, target.regex(pat if case else "(?i)" + pat))
                return self.text_test(f.value, target.contains(pat, case=case))
            if method in _NULL_TESTS and not n.args and not n.keywords:
                return target.isna() if _NULL_TESTS[method] else target.notna()
            lowered = self.method(target, method, n)
            if lowered is not None:
                return lowered
            raise DFTUtilsTranspileError(f"method .{method} has no engine form")
        raise DFTUtilsTranspileError("call target has no engine form")


class _Missing(enum.Enum):
    """The missing values pandas eval tells apart: ``pd.NA`` is null under
    every operator, a NaN is unequal and unordered and ``None`` is unequal."""

    NONE = "none"
    NAN = "nan"
    NA = "na"


_Member = Union[str, int, float, bool, _Missing]


class _OneValue(NamedTuple):
    """The scalar a whole line gives, None for a missing one."""

    value: int | float | str | None


def _is_method(n: ast.AST, names: Collection[str]) -> bool:
    """Whether ``n`` calls a method of ``names`` on a value; a call on a bare
    name is one of a module or a variable."""
    return (
        isinstance(n, ast.Call)
        and isinstance(n.func, ast.Attribute)
        and n.func.attr in names
        and not isinstance(n.func.value, ast.Name)
    )


def _is_aggregate(n: ast.AST) -> bool:
    if not _is_method(n, _AGGREGATES):
        return False
    call = cast(ast.Call, n)
    # `x.str.count(pat)` arrives here as `x.count(pat)`.
    return not (cast(ast.Attribute, call.func).attr == "count" and call.args)


def _is_order(n: ast.AST) -> bool:
    return _is_method(n, _ORDER_METHODS)


def _note_aggregates(n: ast.AST, found: set[int]) -> bool:
    """Adds to ``found`` the id of each node of ``n`` that is or holds an
    aggregate call."""
    held = [_note_aggregates(child, found) for child in ast.iter_child_nodes(n)]
    if not any(held) and not _is_aggregate(n):
        return False
    found.add(id(n))
    return True


def _numpy_fold(op: type, a: int | float, b: int | float) -> int | float | None:
    """``a op b`` of two NumPy scalars, as an aggregate is one in pandas: a zero
    divisor gives inf or NaN, or 0 for an integer ``//`` and ``%``."""
    whole = isinstance(a, int) and isinstance(b, int)
    if op is ast.Pow and whole and b < 0:
        raise ValueError("Integers to negative integer powers are not allowed.")
    if b == 0 and op in (ast.Div, ast.FloorDiv, ast.Mod):
        if whole and op is not ast.Div:
            return 0
        if op is ast.Mod or a == 0 or math.isnan(a):
            return math.nan
        return math.copysign(math.inf, a) * math.copysign(1.0, b)
    if op is ast.Div:
        return float(a) / float(b)
    try:
        v = _FOLD[op](a, b)
    except (ZeroDivisionError, OverflowError):  # a float power past the range
        return -math.inf if a < 0 and b % 2 == 1 else math.inf
    return math.nan if isinstance(v, complex) else _fold(_FOLD[op], a, b)


def _fold(
    op: Callable[[Any, Any], Any], a: int | float | str | None, b: int | float | str | None
) -> int | float | None:
    """``a op b`` for two numbers, None when it has no int64 or float answer.
    A zero divisor raises ``ZeroDivisionError``, as pandas eval does."""
    if not isinstance(a, (int, float)) or not isinstance(b, (int, float)):
        return None
    try:
        v = op(a, b)
    except OverflowError:
        return None
    # A step may pass int64, as 2**63 does in -2**63; _int64 checks the end value.
    if isinstance(v, int) and -(2**64) <= v <= 2**64:
        return v
    return v if isinstance(v, float) else None


_V = TypeVar("_V")


def _int64(v: _V, top: int = 2**63) -> _V:
    """``v``, refused when a folded integer is below int64 or not below ``top``."""
    if isinstance(v, int) and not -(2**63) <= v < top:
        raise DFTUtilsTranspileError(f"the constant {v} is out of the integer range")
    return v


def fold_constant(node: ast.expr, values: Mapping[str, object]) -> int | float | bool | None:
    """The number that eval text ``node`` of constants and number ``values``
    gives, as pandas computes it before a call (``2 * 3``, ``-@n``, ``not 1``),
    else None."""
    if isinstance(node, ast.Constant):
        given = node.value
        return given if isinstance(given, (int, float)) else None
    if isinstance(node, ast.Name):
        held = values.get(node.id)
        item = getattr(held, "item", None)
        if getattr(held, "shape", None) == () and callable(item):
            held = item()  # a NumPy scalar as its Python number; an array stays
        return held if isinstance(held, (int, float)) else None
    if isinstance(node, ast.UnaryOp):
        v = fold_constant(node.operand, values)
        if v is None:
            return None
        if isinstance(node.op, ast.USub):
            return -v
        if isinstance(node.op, ast.UAdd):
            return +v
        if isinstance(v, bool):
            return None  # pandas gives ~True (-2) here; the caller refuses a Bool
        if isinstance(v, int):
            return ~v  # pandas reads `not` as `~`
        return None
    if isinstance(node, ast.BinOp) and type(node.op) in _FOLD:
        a = fold_constant(node.left, values)
        b = fold_constant(node.right, values) if a is not None else None
        if isinstance(a, bool) or isinstance(b, bool):
            return None
        return _fold(_FOLD[type(node.op)], a, b)
    return None


_KIND_NAME = {"num": "number", "bool": "Bool", "text": "text"}


def _missing_kind(value: object) -> _Missing | None:
    if not is_missing_value(value):
        return None
    if (
        isinstance(value, float)
        or type(value).__module__ == "numpy"
        and getattr(getattr(value, "dtype", None), "kind", None) == "f"
    ):
        return _Missing.NAN
    return _Missing.NA if type(value).__name__ == "NAType" else _Missing.NONE


def _argument(n: ast.Call, name: str, position: int) -> ast.expr | None:
    """The argument ``name`` of a call, by keyword or at ``position``."""
    for k in n.keywords:
        if k.arg == name:
            return k.value
    return n.args[position] if len(n.args) > position else None


def _constant_mask(like: Expr, flag: bool) -> Expr:
    """``flag`` on every row of ``like``, never null."""
    return (like.is_null() | like.is_not_null()) if flag else (like.is_null() & like.is_not_null())


def _cmp(e: Expr, code: str, value: Expr | int | float | str) -> Expr:
    return {"lt": e.__lt__, "le": e.__le__, "gt": e.__gt__, "ge": e.__ge__, "eq": e.eq, "ne": e.ne}[
        code
    ](value)


def _joined(kinds: list[str | None]) -> str | None:
    """The kind of a value made from values of ``kinds``: a number when Bools
    meet numbers (they are 1 and 0), else the one kind of all, else None."""
    if "num" in kinds and set(kinds) <= {"num", "bool"}:
        return "num"
    return _same(kinds)


def _same(kinds: list[str | None]) -> str | None:
    """The one kind of all ``kinds``, else None."""
    return kinds[0] if kinds and all(k == kinds[0] for k in kinds) else None


def _bool_constant(n: ast.expr) -> bool | None:
    if isinstance(n, ast.Constant) and isinstance(n.value, bool):
        return n.value
    return None


_SPLITS = ("split", "rsplit")
_REGEX_CHARS = frozenset(".^$*+?{}[]\\|()")
# Methods with a Bool result, so `x.isna() == False` is a Bool test.
_BOOL_METHODS = frozenset(
    {"isna", "isnull", "notna", "notnull", "isin", "startswith", "endswith", "contains"}
)
# The method `x.str[i]` becomes, so the lowering sees which call it indexes.
_STR_PART = "__str_part__"


def _is_docstring(s: ast.stmt) -> bool:
    return (
        isinstance(s, ast.Expr)
        and isinstance(s.value, ast.Constant)
        and isinstance(s.value.value, str)
    )


def transpile(
    func: Callable[..., object],
    columns: Sequence[str] | None = None,
    int_inputs: dict[str, bool] | None = None,
) -> Expr:
    """``func`` as an ``Expr``. With ``columns`` the one argument is a row and
    its fields are those columns; without, it is a value, ``col("__x0__")``.
    ``int_inputs`` says which inputs (column names, or ``"__x0__"``) hold
    integers, so ``//`` and ``%`` come back as Int64 the way Python does.
    Raises :class:`DFTUtilsTranspileError` naming the first unsupported construct, and
    ``KeyError`` for a field that is not a column."""
    return _Lowering(func, source_node(func), columns, None, 0, int_inputs).lower()


_ROW = "__row__"


class _Columns(ast.NodeTransformer):
    """Bare column names in an expression become the row fields the lowering reads;
    the names of ``@`` variables stay names."""

    def __init__(self, columns: Sequence[str], variables: Sequence[str] = ()) -> None:
        self.columns = set(columns)
        self.variables = set(variables)
        self.has_values = False  # see _Lowering

    def visit_Name(self, node: ast.Name) -> ast.AST:
        if node.id in self.variables:
            return node
        if node.id not in self.columns:
            raise KeyError(f"no column named {node.id!r}")
        key = ast.Constant(value=node.id)
        field = ast.Subscript(value=ast.Name(id=_ROW, ctx=ast.Load()), slice=key, ctx=ast.Load())
        return ast.copy_location(field, node)

    def visit_Call(self, node: ast.Call) -> ast.AST:
        # A callee that is a bare name (abs, min, int, ...) is no column: the lowering
        # maps it or names it as unsupported.
        if not isinstance(node.func, ast.Name):
            node.func = self.visit(node.func)
        node.args = [self.visit(a) for a in node.args]
        node.keywords = [self.visit(k) for k in node.keywords]
        return node

    def visit_Subscript(self, node: ast.Subscript) -> ast.AST:
        if isinstance(node.value, ast.Attribute) and node.value.attr == "str":
            # Built here with one argument; user text cannot name it (visit_Attribute).
            part = ast.Call(
                func=ast.Attribute(
                    value=self.visit(node.value.value), attr=_STR_PART, ctx=ast.Load()
                ),
                args=[node.slice],
                keywords=[],
            )
            return ast.copy_location(part, node)
        return self.generic_visit(node)

    def visit_Attribute(self, node: ast.Attribute) -> ast.AST:
        if node.attr == _STR_PART:
            raise DFTUtilsTranspileError(f"attribute .{_STR_PART} is not a row field")
        owner = node.value
        if (
            node.attr in _AGGREGATES
            or node.attr in _ORDER_METHODS
            or (isinstance(owner, ast.Name) and owner.id not in self.columns)
        ):
            self.has_values = True
        if isinstance(node.value, ast.Name) and node.value.id == "math":  # math.sqrt(...)
            return node
        if isinstance(node.value, ast.Attribute) and node.value.attr == "str":
            # pandas' accessor: `x.str.contains(...)` is `x.contains(...)`. A bare
            # `x.str` stays for the lowering to refuse.
            node.value = self.visit(node.value.value)
            return node
        node.value = self.visit(node.value)
        return node


def _tokens(source: str) -> list[tokenize.TokenInfo]:
    try:
        return list(tokenize.generate_tokens(io.StringIO(source).readline))
    except tokenize.TokenError as e:
        raise SyntaxError(str(e.args[0])) from None


class _Narrow(float):
    """A NumPy float scalar narrower than float64, as a Python float that keeps
    its type name, since NumPy compares it with a Python float in its own type."""

    def __new__(cls, value: float, dtype: str) -> _Narrow:
        out = super().__new__(cls, value)
        out.dtype = dtype
        return out

    dtype: str


class _Whole(int):
    """A NumPy integer scalar as a Python int that keeps its type name, since
    NumPy compares it with a Python float in float64, not exactly."""

    def __new__(cls, value: int, dtype: str) -> _Whole:
        out = super().__new__(cls, value)
        out.dtype = dtype
        return out

    dtype: str


def _scalar(value: object) -> object:
    """A NumPy scalar as the Python value it holds; anything else as it is."""
    if isinstance(value, (bool, int, float, str)):
        return value
    _refuse_masked(value)
    item = getattr(value, "item", None)
    if not (callable(item) and getattr(value, "shape", None) == ()):
        return value
    if type(value).__name__ == "ndarray" and type(value).__module__ == "numpy":
        # A 0-d array as its NumPy scalar, which keeps NumPy's compare rules.
        value = cast(Any, value)[()]
        _refuse_masked(value)
        item = getattr(value, "item", None)
        if isinstance(value, (bool, int, float, str)) or not (
            callable(item) and getattr(value, "shape", None) == ()
        ):
            return value  # a Python object from an object array, such as a Decimal
    dtype: Any = getattr(value, "dtype", None)
    kind = getattr(dtype, "kind", "")
    if kind == "f" and getattr(dtype, "itemsize", 8) < 8:
        return _Narrow(item(), str(dtype))
    if kind in ("i", "u"):
        return _Whole(item(), str(dtype))
    return item()


class _Held(list):  # type: ignore[type-arg]
    """The values of a container that is not a list or a tuple, with the
    container, whose own ``in`` (an index lookup, a hash, a NumPy compare)
    differs from a list's."""

    def __init__(self, values: Iterable[object], original: object) -> None:
        super().__init__(values)
        self.original: Any = original


class _Indexed(_Held):
    """The values of a pandas Series, whose ``in`` looks up its index."""


def _refuse_masked(value: object) -> None:
    """Raise for a NumPy masked array or the masked constant, whose masked items
    pandas reads by their data and NumPy by the mask."""
    if type(value).__module__.startswith("numpy.ma"):
        raise DFTUtilsTranspileError("a NumPy masked array has no engine form")


class _Unread:
    """An iterator variable left unread, so a function call gets it as given; the
    engine reads it once, on its first use, into the list form."""

    def __init__(self, items: Iterator[object]) -> None:
        self.items = items
        self.read: object = None
        self.found: dict[ast.expr, bool] = {}  # each `in` of a constant, by its left node
        self.taken = False  # a function call got it, before the lowering ran

    def value(self) -> object:
        if self.read is None:
            listed = list(self.items)
            self.read = _Held([_scalar(v) for v in listed], listed)
        return self.read


class _Consts(Dict[str, object]):
    """The lowering's constants, which read an :class:`_Unread` iterator on use."""

    def __getitem__(self, key: str) -> object:
        v = super().__getitem__(key)
        return v.value() if isinstance(v, _Unread) else v

    def get(self, key: str, default: object = None) -> object:  # ty: ignore[incompatible-method-override]
        return self[key] if key in self else default


class _Opaque:
    """A variable only a function call can take, as given; the engine refuses it."""

    def __init__(self, what: str) -> None:
        self.what = what


def _plain(value: object) -> object:
    """A variable as the lowering reads it: a Python number, string or bool, or a
    list of them. A NumPy scalar or array, a Series and a pandas Index become one."""
    if isinstance(value, (bool, int, float, str, bytes, bytearray, Mapping)):
        return value
    _refuse_masked(value)
    if type(value).__name__ == "Series" and type(value).__module__.startswith("pandas"):
        return _Indexed(cast(Any, value).to_list(), value)
    if isinstance(value, (list, tuple)):
        listed = [_scalar(v) for v in value]
        return listed if type(value) in (list, tuple) else _Held(listed, value)
    if isinstance(value, Iterator):
        return _Unread(value)  # read on first engine use, as pandas reads it
    if getattr(value, "shape", None) == ():
        out = _scalar(value)  # a NumPy scalar or 0-d array
        if out is not value and isinstance(out, Iterable) and not isinstance(out, (str, bytes)):
            # Its `in` and compares run on the boxed array, not on the container.
            return _Opaque("a 0-d array that holds a container")
        return out
    for to_list in ("tolist", "to_list"):
        fn = getattr(value, to_list, None)
        if callable(fn):
            listed = fn()
            return _Held(listed, value) if isinstance(listed, list) else listed
    if isinstance(value, (set, frozenset)):
        return _Held([_scalar(v) for v in value], value)
    if isinstance(value, Iterable) and hasattr(type(value), "__contains__"):
        # Its own `in` may differ from a list's, such as a UserList subclass.
        return _Held([_scalar(v) for v in value], value)
    if isinstance(value, Iterable):
        return [_scalar(v) for v in value]
    return _scalar(value)


def has_at(source: str) -> bool:
    """Whether ``source`` has an ``@`` outside its string literals and comments."""
    if "@" not in source:
        return False
    return any(t.type == tokenize.OP and t.string == "@" for t in _tokens(source))


def resolve_at(
    source: str, local_dict: Mapping[str, Any], global_dict: Mapping[str, Any]
) -> tuple[str, dict[str, Any], dict[str, str]]:
    """``source`` with each ``@name`` made a plain name, the value of each such
    name and its ``@name`` spelling for messages. A value comes from ``local_dict``
    first, then ``global_dict``, as pandas reads them. An unknown name raises
    ``NameError``; an ``@`` with no name right after it raises ``SyntaxError``.
    Text inside string literals and comments is left alone."""
    if not has_at(source):
        return source, {}, {}
    # A prefix that is in no name of the text, so a made name cannot be a column.
    # Python folds a name to NFKC, so check that form of the text.
    folded = unicodedata.normalize("NFKC", source)
    prefix = "__at_"
    while prefix in folded:
        prefix += "_"
    tokens = _tokens(source)
    out: list[tuple[int, str]] = []
    values: dict[str, Any] = {}
    shown: dict[str, str] = {}
    i = 0
    while i < len(tokens):
        tok = tokens[i]
        if tok.type == tokenize.OP and tok.string == "@":
            nxt = tokens[i + 1] if i + 1 < len(tokens) else None
            if nxt is None or nxt.type != tokenize.NAME or nxt.start != tok.end:
                raise SyntaxError("'@' must be followed by a variable name, as in @keys")
            # The parser folds a name to NFKC, as Python stores a variable name.
            ident = unicodedata.normalize("NFKC", nxt.string)
            name = prefix + ident
            if name in values:
                pass
            elif ident in local_dict:
                values[name] = _plain(local_dict[ident])
            elif ident in global_dict:
                values[name] = _plain(global_dict[ident])
            else:
                raise NameError(f"name {ident!r} is not defined")
            shown[name] = "@" + ident
            out.append((tokenize.NAME, name))
            i += 2
            continue
        out.append((tok.type, tok.string))
        i += 1
    return str(tokenize.untokenize(out)), values, shown


# The calls the lowering maps to engine kernels, so a Python function of the same
# name in local_dict does not replace them.
_ENGINE_CALLS = frozenset({"abs", "min", "max", "int", "float", "len", "round"})


def bare_calls(source: str, names: Mapping[str, Any], columns: Collection[str]) -> str:
    """``source`` with an ``@`` before each bare call ``f(...)`` or
    ``mod.f(...)`` of a function or a module in ``names``, so it runs as the
    ``@`` call does; ``@math.f`` keeps its engine form. A column, a name an
    earlier line assigns and a call the lowering maps (``abs``, ``max``, ...)
    are left as they are, unless ``names`` gives that call another function."""
    if not names:
        return source
    starts = [0]
    for line in io.StringIO(source).readlines():
        starts.append(starts[-1] + len(line))
    tokens = [t for t in _tokens(source) if t.type not in (tokenize.NL, tokenize.COMMENT)]
    offsets = []

    def op(i: int, text: str) -> bool:
        return 0 <= i < len(tokens) and tokens[i].type == tokenize.OP and tokens[i].string == text

    assigned: set[str] = set()  # columns an earlier line made
    head: list[str] = []  # names before a top-level `=` of this line
    targets: list[str] = []  # names this line assigns, columns after it runs
    in_head, depth = True, 0
    for i, tok in enumerate(tokens):
        if tok.type == tokenize.NEWLINE or op(i, ";"):
            assigned.update(targets)
            head, targets, in_head, depth = [], [], True, 0
        elif op(i, "(") or op(i, "["):
            depth += 1
        elif op(i, ")") or op(i, "]"):
            depth -= 1
        elif in_head and depth == 0 and op(i, "="):
            targets, in_head = head, False
        elif in_head and tok.type == tokenize.NAME:
            head.append(unicodedata.normalize("NFKC", tok.string))
        if (
            tok.type != tokenize.NAME
            or keyword.iskeyword(tok.string)
            or (
                tok.string in _ENGINE_CALLS
                and names.get(tok.string) is getattr(builtins, tok.string)
            )
            or tok.string in columns
            or unicodedata.normalize("NFKC", tok.string) in assigned
            or op(i - 1, "@")
            or op(i - 1, ".")
        ):
            continue
        value = names.get(tok.string)
        if op(i + 1, "(") and callable(value):
            pass
        elif not (
            isinstance(value, types.ModuleType)
            and op(i + 1, ".")
            and i + 2 < len(tokens)
            and tokens[i + 2].type == tokenize.NAME
            and op(i + 3, "(")
        ):
            continue
        offsets.append(starts[tok.start[0] - 1] + tok.start[1])
    for at in reversed(offsets):
        source = source[:at] + "@" + source[at:]
    return source


class PythonCall(NamedTuple):
    """An ``@f(...)`` call in eval text: its span in the text, the function and
    the source text of each positional and keyword argument."""

    start: int
    end: int
    func: Callable[..., object]
    args: Sequence[str]
    keywords: Mapping[str, str]


def python_calls(source: str, variables: Mapping[str, Any]) -> list[PythonCall]:
    """The outermost calls in ``source`` of a callable variable that
    :func:`resolve_at` made, in text order; a call inside an argument of
    another is part of that argument. A ``*`` or ``**`` argument raises."""
    tree = ast.parse(source, mode="exec")
    # ast offsets count UTF-8 bytes from the start of a line.
    raw = source.encode()
    starts = [0]
    for i, byte in enumerate(raw):
        if byte == ord("\n"):
            starts.append(i + 1)

    def offset(line: int, col: int) -> int:
        return len(raw[: starts[line - 1] + col].decode())

    def text(n: ast.expr) -> str:
        return ast.get_source_segment(source, n) or ""

    found: list[PythonCall] = []

    def callee(n: ast.Call) -> object:
        """The function of ``@f(...)``, or of ``@mod.f(...)`` for a module other
        than ``math``, whose functions lower to engine kernels."""
        if isinstance(n.func, ast.Name):
            return variables.get(n.func.id)
        if isinstance(n.func, ast.Attribute) and isinstance(n.func.value, ast.Name):
            owner = variables.get(n.func.value.id)
            if isinstance(owner, types.ModuleType) and owner is not math:
                return getattr(owner, n.func.attr, None)
        return None

    def visit(n: ast.AST) -> None:
        func = callee(n) if isinstance(n, ast.Call) else None
        if isinstance(n, ast.Call) and callable(func):
            if any(isinstance(a, ast.Starred) for a in n.args) or any(
                k.arg is None for k in n.keywords
            ):
                raise DFTUtilsTranspileError(
                    "a call of a Python function takes no * or ** argument"
                )
            assert n.end_lineno is not None and n.end_col_offset is not None
            found.append(
                PythonCall(
                    offset(n.lineno, n.col_offset),
                    offset(n.end_lineno, n.end_col_offset),
                    func,
                    [text(a) for a in n.args],
                    {cast(str, k.arg): text(k.value) for k in n.keywords},
                )
            )
            return
        for child in ast.iter_child_nodes(n):
            visit(child)

    visit(tree)
    # The AST visits an `if` test before its body, so sort into text order.
    return sorted(found, key=lambda c: c.start)


def eval_statements(source: str) -> list[str]:
    """The text of each statement of a ``DataFrame.eval`` source, in order, so each is
    lowered against the frame the statements before it made. ``@`` names are already
    resolved (see :func:`resolve_at`)."""
    text = source.strip()
    return [ast.get_source_segment(text, s) or "" for s in ast.parse(text, mode="exec").body]


def _boolean_precedence(source: str) -> str:
    """pandas eval's rule: ``&`` and ``|`` mean ``and`` and ``or``, so ``a > 1 & b < 2``
    is ``(a > 1) and (b < 2)``, where Python binds ``&`` tighter than a comparison."""
    tokens = [
        (tokenize.NAME, "and" if tok.string == "&" else "or")
        if tok.type == tokenize.OP and tok.string in ("&", "|")
        else (tok.type, tok.string)
        for tok in _tokens(source)
    ]
    return str(tokenize.untokenize(tokens))


def transpile_expr(
    source: str,
    columns: Sequence[str],
    int_inputs: dict[str, bool] | None = None,
    variables: dict[str, Any] | None = None,
    kinds: dict[str, str] | None = None,
    shown: dict[str, str] | None = None,
    wide_text: Sequence[str] = (),
    unsigned: Sequence[str] = (),
    whole_line: bool = False,
    int_types: dict[str, DType] | None = None,
    masked_ints: Sequence[str] = (),
    checks: list[tuple[Expr, Exception]] | None = None,
    any_row: Callable[[Expr], bool] | None = None,
    null_made: list[str] | None = None,
    null_cols: Sequence[str] = (),
    nullable_cols: Sequence[str] = (),
    nan_cols: Sequence[str] = (),
    numpy_cols: Sequence[str] = (),
    str_cols: Sequence[str] = (),
    value_reads: dict[str, bool] | None = None,
    evaluate: Callable[[Expr], Series] | None = None,
    one_value: list[int | float | str | None] | None = None,
) -> tuple[str | None, Expr]:
    """``(target, expr)`` for ``DataFrame.eval``: a Python expression over column names
    (``"a / b"``) or one assignment (``"m = a / b"``, target ``"m"``) lowered by the same
    code as :func:`transpile`. A bare name that is a column is its row field; any
    other name raises ``KeyError``, and an unsupported construct raises
    :class:`DFTUtilsTranspileError` naming it. ``int_inputs`` makes ``//`` and ``%`` integers.
    ``variables`` holds the values of the names :func:`resolve_at` made and
    ``shown`` their ``@name`` spelling; ``kinds`` maps a column to ``"num"``,
    ``"text"`` or ``"bool"``, so two columns of one kind compare directly;
    ``wide_text`` names the LargeString columns. With ``whole_line`` a constant
    condition alone is that Bool on every row. ``int_types`` gives the type of
    each integer column, so a sum of an Int64 and a UInt64 one is a float.
    ``masked_ints`` names the integer columns that hold a null: a fill, ``where``,
    ``mask`` or ``clip`` value one of them cannot hold raises pandas' error.
    ``checks`` receives (Bool expression, error) pairs: the caller raises the
    error when the expression holds on a row. ``any_row`` tells whether a Bool
    expression holds on a row of the frame. ``null_made`` receives the target when
    its value holds a ``where``, ``mask``, ``%`` or ``//`` that makes a null in a
    numpy integer column, or reads a column of ``null_cols``, which an earlier line
    made so: pandas holds that as float64 with a NaN, as the lowering does.
    ``numpy_cols`` names the columns pandas holds as a numpy number dtype: only a
    zero divisor of those makes inf or NaN. ``str_cols`` names the ones of the
    ``str`` dtype, whose text tests are never null. ``nullable_cols`` names the columns
    pandas holds with an NA and ``nan_cols`` the
    numpy float and Bool columns that hold a NaN and the ``str`` and ``object`` text
    columns: a comparison of the second is False (True for ``!=``), and
    of the first, or of a pair with one of them, NA. ``value_reads`` receives the
    columns whose values the result holds, with whether one is read other than as
    a part of a split text: a ``where`` or ``mask`` condition and an ``isna`` call
    give none. ``evaluate`` gives the value of an expression on the
    frame, for an aggregate such as ``x.sum()`` to reduce. ``one_value`` receives the
    scalar of a line with no target that an aggregate or ``math`` makes one constant
    (None for a missing one)."""
    body = ast.parse(_boolean_precedence(source.strip()), mode="exec").body
    if len(body) != 1:
        raise DFTUtilsTranspileError("expected one expression or one `name = expression`")
    stmt, target = body[0], None
    if isinstance(stmt, ast.Assign):
        if len(stmt.targets) != 1 or not isinstance(stmt.targets[0], ast.Name):
            raise DFTUtilsTranspileError("only `name = expression` assignments")
        target, value = stmt.targets[0].id, stmt.value
        if variables and target in variables:
            raise DFTUtilsTranspileError(f"cannot assign to {(shown or {}).get(target, target)}")
    elif isinstance(stmt, ast.Expr):
        value = stmt.value
    else:
        raise DFTUtilsTranspileError(f"statement {type(stmt).__name__} has no engine form")
    params = ast.arguments(
        posonlyargs=[],
        args=[ast.arg(arg=_ROW)],
        vararg=None,
        kwonlyargs=[],
        kw_defaults=[],
        kwarg=None,
        defaults=[],
    )
    found = dict(variables or {})
    names = _Columns(columns, list(found))
    node = ast.Lambda(args=params, body=names.visit(value))
    lowering = _Lowering(
        None,
        node,
        columns,
        None,
        0,
        int_inputs,
        consts={"math": math, **found},
        kinds=kinds,
        shown=shown,
        wide_text=wide_text,
        unsigned=unsigned,
        int_types=int_types,
        masked_ints=masked_ints,
        any_row=any_row,
        null_cols=null_cols,
        nullable_cols=nullable_cols,
        nan_cols=nan_cols,
        numpy_cols=numpy_cols,
        str_cols=str_cols,
        evaluate=evaluate,
        has_values=names.has_values,
    )
    lowering.whole_line = whole_line
    wanted = one_value is not None and target is None and names.has_values
    scalar = lowering.one_value() if wanted else None
    if one_value is not None and scalar is not None:
        one_value.append(scalar.value)
        if checks is not None:
            checks.extend(lowering.checks)
        return None, lit(None)
    out = lowering.lower()
    if null_made is not None and target is not None:
        before = len(lowering.checks)
        if lowering.reads_null(node.body):
            null_made.append(target)
        del lowering.checks[before:]
    if value_reads is not None:
        value_reads.update(lowering.value_reads(node.body))
    if checks is not None:
        checks.extend(lowering.checks)
    return target, out
