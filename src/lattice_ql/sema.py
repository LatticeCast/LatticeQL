from __future__ import annotations

from .ast import (
    AggExpr,
    AggregateStage,
    BinOp,
    FieldAccess,
    FilterStage,
    FuncCall,
    GinContainment,
    GroupByStage,
    HasExpr,
    HavingStage,
    InExpr,
    Lambda,
    Literal,
    PipeExpr,
    Query,
    TableStage,
    UnaryOp,
    WithColumnStage,
)
from .error import SemaError
from .schema import NUMBER_TEXT, NUMERIC_KINDS, ColumnKind, Schema

_NUMERIC_FUNCS = frozenset({"sum", "avg", "median", "percentile", "stddev", "variance"})
# int and double are the storage kinds; number is the deprecated name for a double.
_SUMMABLE_KINDS = frozenset({ColumnKind.int, ColumnKind.double, ColumnKind.number})
# An int may hold epoch milliseconds; whether it does is the query author's call.
# date and datetime are the deprecated names for such an int.
_BUCKETABLE_KINDS = frozenset({ColumnKind.int, ColumnKind.date, ColumnKind.datetime})


class Sema:
    """Semantic analysis: GIN flattening and validation of resolved AST."""

    def __init__(self, schema: Schema) -> None:
        self._schema = schema
        self._col_kind: dict[str, ColumnKind] = {}

    def transform(self, query: Query) -> Query:
        table_stage = query.stages[0]
        assert isinstance(table_stage, TableStage)
        table_meta = self._schema.lookup_table(table_stage.name)
        if table_meta:
            self._col_kind = {col.id: col.kind for col in table_meta.columns.values()}
        self._check_pipeline(query)
        return Query(stages=[self._stage(s) for s in query.stages])

    # ------------------------------------------------------------------
    # Structure validation
    # ------------------------------------------------------------------

    def _check_pipeline(self, query: Query) -> None:
        has_agg = any(isinstance(s, AggregateStage) for s in query.stages)
        for stage in query.stages:
            if isinstance(stage, HavingStage) and not has_agg:
                raise SemaError("having() requires a prior aggregate() in the pipeline")

    # ------------------------------------------------------------------
    # Stage dispatch
    # ------------------------------------------------------------------

    def _stage(self, stage: object) -> object:
        if isinstance(stage, FilterStage):
            body = self._gin_flatten(stage.lambda_.body)
            return FilterStage(lambda_=Lambda(param=stage.lambda_.param, body=body))
        if isinstance(stage, AggregateStage):
            if isinstance(stage.measures, dict):
                return AggregateStage(measures={k: self._agg(v) for k, v in stage.measures.items()})
            return AggregateStage(measures=self._agg(stage.measures))
        if isinstance(stage, GroupByStage):
            if isinstance(stage.dims, dict):
                for lam in stage.dims.values():
                    self._check_bucket(lam.body)
            else:
                for lam in stage.dims:
                    self._check_bucket(lam.body)
        if isinstance(stage, WithColumnStage):
            self._check_bucket(stage.lambda_.body)
        return (
            stage  # TableStage, GroupByStage, HavingStage, SortStage, LimitStage, WithColumnStage
        )

    # ------------------------------------------------------------------
    # Aggregate validation
    # ------------------------------------------------------------------

    def _agg(self, agg: AggExpr) -> AggExpr:
        func = agg.func.replace("_if", "")
        if func in _NUMERIC_FUNCS and agg.args:
            col = agg.args[0]
            if isinstance(col, FieldAccess):
                kind = self._col_kind.get(col.field)
                if kind is not None and kind not in _SUMMABLE_KINDS:
                    raise SemaError(
                        f"Aggregate {agg.func!r} requires an 'int' or 'double' column,"
                        f" but column {col.field!r} has type {kind.value!r}"
                    )
        if agg.filter_lambda is not None:
            body = self._gin_flatten(agg.filter_lambda.body)
            fl = Lambda(param=agg.filter_lambda.param, body=body)
            return AggExpr(func=agg.func, args=agg.args, filter_lambda=fl)
        return agg

    def _check_bucket(self, expr: object) -> None:
        if (
            isinstance(expr, PipeExpr)
            and isinstance(expr.right, FuncCall)
            and expr.right.name == "bucket"
            and isinstance(expr.left, FieldAccess)
        ):
            kind = self._col_kind.get(expr.left.field)
            if kind is not None and kind not in _BUCKETABLE_KINDS:
                raise SemaError(
                    f"bucket() requires an 'int' column holding epoch milliseconds,"
                    f" but column {expr.left.field!r} has type {kind.value!r}"
                )

    # ------------------------------------------------------------------
    # GIN flattening
    # ------------------------------------------------------------------

    def _gin_flatten(self, expr: object) -> object:
        """In filter context, fold AND-chains of (col_id == str) into GinContainment."""
        if isinstance(expr, BinOp) and expr.op == "&&":
            pairs, others = self._collect_gin_pairs(expr)
            return self._rebuild_and(pairs, others)
        if isinstance(expr, BinOp) and expr.op == "||":
            return BinOp("||", self._gin_flatten(expr.left), self._gin_flatten(expr.right))
        if isinstance(expr, UnaryOp) and expr.op == "!":
            return UnaryOp("!", self._gin_flatten(expr.operand))
        if isinstance(expr, HasExpr):
            return GinContainment([self._has_pair(expr)])
        self._refuse_whole_array_match(expr)
        pair = self._as_gin_pair(expr)
        if pair is not None:
            return GinContainment([pair])
        return expr

    def _kind_of(self, expr: object) -> ColumnKind | None:
        return self._col_kind.get(expr.field) if isinstance(expr, FieldAccess) else None

    def _has_pair(self, expr: HasExpr) -> tuple[str, list[str]]:
        kind = self._kind_of(expr.field)
        if kind not in (ColumnKind.strings, ColumnKind.tags):
            have = kind.value if kind is not None else "unknown"
            raise SemaError(f"'value in column' requires a 'strings' column, not {have!r}")
        value = expr.value
        if not (isinstance(value, Literal) and isinstance(value.value, str)):
            raise SemaError("'value in column' requires a string value")
        return (expr.field.field, [value.value])

    def _refuse_whole_array_match(self, expr: object) -> None:
        """Comparing an array with one string matches nothing; say so instead."""
        if isinstance(expr, BinOp) and expr.op in ("==", "!="):
            operands = ((expr.left, expr.right), (expr.right, expr.left))
        elif isinstance(expr, InExpr):
            operands = tuple((expr.expr, item) for item in expr.items)
        else:
            return
        for column, value in operands:
            if (
                self._kind_of(column) is ColumnKind.strings
                and isinstance(value, Literal)
                and isinstance(value.value, str)
            ):
                raise SemaError(
                    "A 'strings' column holds an array: test an element with \"value\" in r.column"
                )

    def _collect_gin_pairs(self, expr: object) -> tuple[list[tuple[str, object]], list[object]]:
        """Collect GIN-compatible pairs from an AND-chain without crossing OR boundaries."""
        if isinstance(expr, BinOp) and expr.op == "&&":
            lp, lo = self._collect_gin_pairs(expr.left)
            rp, ro = self._collect_gin_pairs(expr.right)
            return lp + rp, lo + ro
        if isinstance(expr, HasExpr):
            return [self._has_pair(expr)], []
        self._refuse_whole_array_match(expr)
        pair = self._as_gin_pair(expr)
        if pair is not None:
            return [pair], []
        return [], [self._gin_flatten(expr)]

    def _as_gin_pair(self, expr: object) -> tuple[str, object] | None:
        if not (
            isinstance(expr, BinOp)
            and expr.op == "=="
            and isinstance(expr.left, FieldAccess)
            and isinstance(expr.right, Literal)
        ):
            return None
        value = expr.right.value
        if self._kind_of(expr.left) in NUMERIC_KINDS:
            # A number is stored as a JSON number, so contain a number: "2.5"
            # written as text means the same value.
            number = self._as_number(value)
            return None if number is None else (expr.left.field, number)
        return (expr.left.field, value) if isinstance(value, str) else None

    def _as_number(self, value: object) -> int | float | None:
        if value is None:
            return None
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return value
        text = str(value).strip()
        if isinstance(value, bool) or not NUMBER_TEXT.fullmatch(text):
            raise SemaError(f"Cannot compare a number with the non-numeric value {text!r}")
        return float(text) if "." in text else int(text)

    def _rebuild_and(self, pairs: list[tuple[str, object]], others: list[object]) -> object:
        conditions: list[object] = []
        if pairs:
            conditions.append(GinContainment(pairs))
        conditions.extend(others)
        if len(conditions) == 1:
            return conditions[0]
        result = conditions[0]
        for c in conditions[1:]:
            result = BinOp("&&", result, c)
        return result
