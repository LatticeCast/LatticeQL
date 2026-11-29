from __future__ import annotations

import json
import re
from dataclasses import dataclass

from .ast import (
    AggExpr,
    AggregateStage,
    BinOp,
    FieldAccess,
    FilterStage,
    FuncCall,
    GinContainment,
    GroupByStage,
    HavingStage,
    InExpr,
    Lambda,
    LimitStage,
    Literal,
    MatchExpr,
    ParamExpr,
    PipeExpr,
    Query,
    SortKey,
    SortStage,
    TableStage,
    UnaryOp,
    WithColumnStage,
)
from .error import CodegenError
from .schema import NUMBER_TEXT, NUMERIC_KINDS, ColumnKind, Schema


@dataclass(frozen=True)
class CompiledQuery:
    """SQL and the bindings the compiler itself supplies.

    The table name is inlined into the SQL, so the compiler binds nothing
    today; ``params`` is the seam for ``$param`` support. The host always
    supplies ``:workspace_id``.
    """

    sql: str
    params: dict[str, str]


def sql_literal(value: str) -> str:
    """A single-quoted SQL literal, with quotes doubled.

    Table names may not contain a dot (V67) but nothing stops a quote, and this
    is the only user text that reaches SQL as a literal rather than a JSONB
    value or a parameter.
    """
    return "'" + value.replace("'", "''") + "'"


def _sql_identifier(value: str) -> str:
    """Quote arbitrary LQL output names before using them as SQL identifiers."""
    if not value:
        raise CodegenError("SQL output alias cannot be empty")
    if re.fullmatch(r"[a-z_][a-z0-9_]*", value):
        return value
    return '"' + value.replace('"', '""') + '"'


_ORDERING_OPS = frozenset({"<", "<=", ">", ">="})

# A row query returns the whole stored row.
ROW_COLUMNS = (
    "table_id", "row_id", "row_data", "created_by", "updated_by", "created_at", "updated_at",
)


def table_rows(table_name: str) -> str:
    """FROM and WHERE for one table of the caller's workspace.

    The table name is in the query text already, so it is inlined as a literal;
    the only value the host still supplies is the workspace the caller may read.
    """
    return (
        "  FROM rows\n"
        "  WHERE table_id = (\n"
        "    SELECT table_id FROM tables\n"
        "    WHERE workspace_id = CAST(:workspace_id AS uuid)\n"
        f"      AND table_name = {sql_literal(table_name)}\n"
        "  )"
    )


class Codegen:
    def __init__(self, schema: Schema, params: list[str] | None = None) -> None:
        self._schema = schema
        self._virtual_cols: dict[str, object] = {}
        self._param_names: list[str] = [] if params is None else params
        # Output alias -> the SQL it stands for. HAVING cannot name a SELECT
        # alias in PostgreSQL, so an LQL `g.measure` / `g.dim_0` reference is
        # rewritten to the expression behind it.
        self._alias_sql: dict[str, str] = {}
        # Column id -> kind for the current table, so ordering comparisons can
        # tell a numeric column from a text one.
        self._col_kind: dict[str, ColumnKind] = {}

    def conditions(self, query: Query) -> list[str]:
        """The WHERE conditions of a query that only filters (and names columns)."""
        self._use_table(query.stages[0].name)
        found = []
        for stage in query.stages[1:]:
            if isinstance(stage, WithColumnStage):
                self._virtual_cols[stage.name] = stage.lambda_.body
            else:
                found.append(self._filter_cond(stage.lambda_))
        return found

    def _use_table(self, table_name: str) -> None:
        table_meta = self._schema.lookup_table(table_name)
        if table_meta is None:
            # The resolver rejects an unknown table before codegen runs, so
            # this is a guard against a caller wiring the stages by hand.
            raise CodegenError(f"Unknown table: {table_name!r}")
        self._col_kind = {col.id: col.kind for col in table_meta.columns.values()}

    def generate(
        self, query: Query, source: str | None = None, row_list: list[str] | None = None
    ) -> str:
        """SQL for `query`. `source` and `row_list` replace the one-table FROM
        clause and row projection."""
        self._alias_sql = {}
        table_stage: TableStage = query.stages[0]  # type: ignore[assignment]
        rest = query.stages[1:]

        # filters before aggregate → WHERE; filters after aggregate → HAVING
        pre_filters: list[FilterStage] = []
        post_filters: list[FilterStage] = []
        group_by: GroupByStage | None = None
        aggregate: AggregateStage | None = None
        having: HavingStage | None = None
        sort: SortStage | None = None
        limit: LimitStage | None = None
        seen_aggregate = False

        for stage in rest:
            if isinstance(stage, WithColumnStage):
                self._virtual_cols[stage.name] = stage.lambda_.body
            elif isinstance(stage, FilterStage):
                if seen_aggregate:
                    post_filters.append(stage)
                else:
                    pre_filters.append(stage)
            elif isinstance(stage, GroupByStage):
                group_by = stage
            elif isinstance(stage, AggregateStage):
                aggregate = stage
                seen_aggregate = True
            elif isinstance(stage, HavingStage):
                having = stage
            elif isinstance(stage, SortStage):
                sort = stage
            elif isinstance(stage, LimitStage):
                limit = stage
            else:
                raise CodegenError(f"Unknown stage: {type(stage)}")

        self._use_table(table_stage.name)
        parts: list[str] = []

        # SELECT — raw-field dims get 2 spaces before AS, expression dims get 1;
        # measures get 1; all items multi-line aligned
        select_parts: list[str] = []
        if group_by is not None:
            for alias, sql, is_field in self._dim_exprs(group_by):
                spaces = "  " if is_field else " "
                select_parts.append(f"{sql}{spaces}AS {_sql_identifier(alias)}")
                self._alias_sql[alias] = sql
        if aggregate is not None:
            if isinstance(aggregate.measures, dict):
                for name, agg in aggregate.measures.items():
                    agg_sql = self._agg_sql(agg)
                    select_parts.append(f"{agg_sql} AS {_sql_identifier(name)}")
                    self._alias_sql[name] = agg_sql
            else:
                agg_sql = self._agg_sql(aggregate.measures)
                select_parts.append(f"{agg_sql} AS measure")
                self._alias_sql["measure"] = agg_sql
        elif not select_parts:
            select_parts.extend(row_list or ROW_COLUMNS)

        indent = " " * 7  # len("SELECT ")
        if len(select_parts) == 1:
            parts.append(f"SELECT {select_parts[0]}")
        else:
            lines = [f"SELECT {select_parts[0]},"]
            for p in select_parts[1:-1]:
                lines.append(f"{indent}{p},")
            lines.append(f"{indent}{select_parts[-1]}")
            parts.append("\n".join(lines))

        parts.append(
            source
            or "FROM (\n"
            f"  SELECT {', '.join(ROW_COLUMNS)}\n"
            f"{table_rows(table_stage.name)}\n"
            ") AS source_rows"
        )

        # pre-aggregate filters → WHERE AND clauses
        for index, f in enumerate(pre_filters):
            keyword = "WHERE" if index == 0 else "  AND"
            parts.append(f"{keyword} {self._filter_cond(f.lambda_)}")

        # GROUP BY
        if group_by is not None:
            aliases = [_sql_identifier(alias) for alias, _, _ in self._dim_exprs(group_by)]
            parts.append("GROUP BY " + ", ".join(aliases))

        # post-aggregate filters → HAVING
        for f in post_filters:
            parts.append(f"HAVING {self._having_cond(f.lambda_)}")
        if having is not None:
            parts.append(f"HAVING {self._having_cond(having.lambda_)}")

        # ORDER BY (only when explicitly requested)
        if sort is not None:
            parts.append("ORDER BY " + ", ".join(self._sort_key_sql(k) for k in sort.keys))

        if limit is not None:
            parts.append(f"LIMIT {limit.n}")

        return "\n".join(parts) + ";"

    # ------------------------------------------------------------------

    def _dim_exprs(self, gb: GroupByStage) -> list[tuple[str, str, bool]]:
        """Returns (alias, sql, is_raw_field) triples."""

        def entry(alias: str, lam: Lambda) -> tuple[str, str, bool]:
            sql = self._value_sql(lam.body)
            is_field = isinstance(lam.body, FieldAccess) and (
                lam.body.field not in self._virtual_cols
            )
            return alias, sql, is_field

        if isinstance(gb.dims, dict):
            return [entry(k, v) for k, v in gb.dims.items()]
        return [entry(f"dim_{i}", v) for i, v in enumerate(gb.dims)]

    def _filter_cond(self, lam: Lambda) -> str:
        return self._where_sql(lam.body)

    def _having_cond(self, lam: Lambda) -> str:
        return self._having_expr_sql(lam.body)

    def _having_expr_sql(self, expr: object) -> str:
        """Expression SQL in HAVING context: FieldAccess names an output alias.

        PostgreSQL resolves neither SELECT aliases nor aggregate names in
        HAVING, so the alias is replaced by the expression it stands for
        (``measure`` -> ``COUNT(*)``, ``dim_0`` -> its grouping expression).
        """
        if isinstance(expr, BinOp):
            op = self._sql_op(expr.op)
            left = f"({self._having_expr_sql(expr.left)})"
            right = f"({self._having_expr_sql(expr.right)})"
            return f"{left} {op} {right}"
        if isinstance(expr, FieldAccess):
            resolved = self._alias_sql.get(expr.field)
            if resolved is None:
                raise CodegenError(
                    f"HAVING references {expr.field!r}, which is neither a "
                    f"group-by dimension nor an aggregate result "
                    f"(available: {sorted(self._alias_sql)})"
                )
            return resolved
        if isinstance(expr, GinContainment):
            # String equality on a select column compiles to `row_data @> ...`,
            # which is a row-level predicate: valid inside the subquery, never
            # in HAVING.
            raise CodegenError(
                "HAVING cannot match a dimension with GIN containment; "
                "filter before aggregate, or compare an aggregate (g.measure)"
            )
        return self._expr_sql(expr)

    # ------------------------------------------------------------------
    # WHERE expression — uses GIN @> for text equality
    # ------------------------------------------------------------------

    def _where_sql(self, expr: object) -> str:
        if isinstance(expr, GinContainment):
            # Elements wanted from one strings column are one array. Any other
            # repeated key cannot be one JSONB object, so those stay separate
            # containment predicates.
            pairs: list[tuple[str, object]] = []
            arrays: dict[str, list] = {}
            for cid, val in expr.pairs:
                if not isinstance(val, list):
                    pairs.append((cid, val))
                elif cid in arrays:
                    arrays[cid].extend(val)
                else:
                    arrays[cid] = list(val)
                    pairs.append((cid, arrays[cid]))
            ids = [cid for cid, _ in pairs]
            if len(ids) != len(set(ids)):
                checks = [
                    f"row_data @> {sql_literal(json.dumps({cid: val}, ensure_ascii=False, separators=(',', ':')))}::jsonb"
                    for cid, val in pairs
                ]
                return "(" + " AND ".join(checks) + ")"
            body = json.dumps(dict(pairs), ensure_ascii=False, separators=(",", ":"))
            return f"row_data @> {sql_literal(body)}::jsonb"
        if isinstance(expr, BinOp):
            if expr.op == "==" and isinstance(expr.left, FieldAccess):
                if isinstance(expr.right, ParamExpr):
                    cid = sql_literal(expr.left.field)
                    param_sql = self._expr_sql(expr.right)
                    return f"(row_data->>{cid} ) = ({param_sql})"
            if expr.op in ("==", "!=") and (
                self._is_numeric_column(expr.left) or self._is_numeric_column(expr.right)
            ):
                return self._numeric_comparison_sql(expr)
            if expr.op == "!=" and isinstance(expr.left, FieldAccess):
                if isinstance(expr.right, Literal) and isinstance(expr.right.value, str):
                    cid = sql_literal(expr.left.field)
                    val = sql_literal(expr.right.value)
                    return f"(row_data->>{cid} ) != ({val})"
            if expr.op == "&&":
                return f"({self._where_sql(expr.left)} AND {self._where_sql(expr.right)})"
            if expr.op == "||":
                return f"({self._where_sql(expr.left)} OR {self._where_sql(expr.right)})"
            if expr.op in _ORDERING_OPS:
                return self._ordering_sql(expr)
            return (
                f"{self._expr_sql(expr.left)} {self._sql_op(expr.op)} {self._expr_sql(expr.right)}"
            )
        if isinstance(expr, UnaryOp) and expr.op == "!":
            return f"NOT ({self._where_sql(expr.operand)})"
        if isinstance(expr, InExpr) and isinstance(expr.expr, FieldAccess):
            if self._is_numeric_column(expr.expr):
                items = ", ".join(self._numeric_operand(item) for item in expr.items)
                return f"{self._numeric_operand(expr.expr)} IN ({items})"
            cid = sql_literal(expr.expr.field)
            items_sql = ", ".join(self._expr_sql(item) for item in expr.items)
            return f"row_data->>{cid}  IN ({items_sql})"
        return self._expr_sql(expr)

    # ------------------------------------------------------------------
    # General expression → SQL
    # ------------------------------------------------------------------

    def _expr_sql(self, expr: object) -> str:
        if isinstance(expr, FieldAccess):
            if expr.field in self._virtual_cols:
                return self._expr_sql(self._virtual_cols[expr.field])
            return f"row_data->>{sql_literal(expr.field)}"
        if isinstance(expr, ParamExpr):
            if expr.name not in self._param_names:
                self._param_names.append(expr.name)
            idx = self._param_names.index(expr.name) + 1
            return f"${idx}"
        if isinstance(expr, Literal):
            v = expr.value
            if v is None:
                return "NULL"
            if isinstance(v, bool):
                return "TRUE" if v else "FALSE"
            if isinstance(v, (int, float)):
                return str(v)
            return sql_literal(str(v))
        if isinstance(expr, BinOp):
            if expr.op in _ORDERING_OPS:
                return f"({self._ordering_sql(expr)})"
            op = self._sql_op(expr.op)
            return f"({self._expr_sql(expr.left)} {op} {self._expr_sql(expr.right)})"
        if isinstance(expr, UnaryOp):
            return f"NOT ({self._expr_sql(expr.operand)})"
        if isinstance(expr, PipeExpr):
            return self._pipe_sql(expr)
        if isinstance(expr, FuncCall):
            raise CodegenError(f"Unknown function call: {expr.name!r}")
        if isinstance(expr, MatchExpr):
            return self._match_sql(expr)
        if isinstance(expr, InExpr):
            items = ", ".join(self._expr_sql(i) for i in expr.items)
            return f"{self._expr_sql(expr.expr)} IN ({items})"
        raise CodegenError(f"Cannot generate SQL for {type(expr)}")

    def _pipe_sql(self, expr: PipeExpr) -> str:
        if isinstance(expr.right, FuncCall) and expr.right.name == "bucket":
            unit = str(expr.right.args[0].value)  # type: ignore[union-attr]
            inner = self._expr_sql(expr.left)
            # LatticeCast stores JSONB temporal cells as UTC epoch milliseconds,
            # not ISO timestamp strings. Convert milliseconds to a timestamptz
            # before choosing a UTC calendar bucket.
            return (
                f"date_trunc({sql_literal(unit)}, "
                f"to_timestamp(({inner})::double precision / 1000.0) AT TIME ZONE 'UTC')"
            )
        raise CodegenError(f"Cannot pipe into {expr.right!r}")

    def _match_sql(self, expr: MatchExpr) -> str:
        subject = self._expr_sql(expr.subject)
        lines = [f"CASE {subject}"]
        for arm in expr.arms:
            if arm.pattern is None:
                lines.append(f"  ELSE {self._expr_sql(arm.result)}")
            else:
                pat = self._expr_sql(arm.pattern)
                res = self._expr_sql(arm.result)
                lines.append(f"  WHEN {pat} THEN {res}")
        lines.append("END")
        return "\n".join(lines)

    # ------------------------------------------------------------------
    # Aggregates
    # ------------------------------------------------------------------

    def _agg_sql(self, agg: AggExpr) -> str:
        filter_clause = ""
        if agg.filter_lambda is not None:
            cond = self._filter_cond(agg.filter_lambda)
            filter_clause = f" FILTER (WHERE {cond})"

        func = agg.func.replace("_if", "")
        if func == "count":
            return f"COUNT(*){filter_clause}"
        if func == "count_distinct":
            col = self._expr_sql(agg.args[0])
            return f"COUNT(DISTINCT {col}){filter_clause}"
        if func in ("sum", "avg", "min", "max", "stddev", "variance"):
            col = self._numeric(agg.args[0])
            sql_func = {
                "sum": "SUM",
                "avg": "AVG",
                "min": "MIN",
                "max": "MAX",
                "stddev": "STDDEV_POP",
                "variance": "VAR_POP",
            }[func]
            return f"{sql_func}({col}){filter_clause}"
        if func == "median":
            col = self._numeric(agg.args[0])
            return f"PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY {col}){filter_clause}"
        if func == "percentile":
            col = self._numeric(agg.args[0])
            p = self._expr_sql(agg.args[1])
            return f"PERCENTILE_CONT({p}) WITHIN GROUP (ORDER BY {col}){filter_clause}"
        raise CodegenError(f"Unknown aggregate: {agg.func!r}")

    # ------------------------------------------------------------------
    # Ordering comparisons (<, <=, >, >=)
    # ------------------------------------------------------------------

    def _is_numeric_column(self, expr: object) -> bool:
        return (
            isinstance(expr, FieldAccess)
            and expr.field not in self._virtual_cols
            and self._col_kind.get(expr.field) in NUMERIC_KINDS
        )

    def _value_sql(self, expr: object) -> str:
        """A column as a value to group or sort by: numbers as numbers, not text."""
        if self._is_numeric_column(expr):
            return self._numeric_operand(expr)
        return self._expr_sql(expr)

    def _is_numeric_operand(self, expr: object) -> bool:
        if isinstance(expr, FieldAccess):
            return self._is_numeric_column(expr)
        if not isinstance(expr, Literal):
            return False
        return isinstance(expr.value, (int, float)) and not isinstance(expr.value, bool)

    def _ordering_sql(self, expr: BinOp) -> str:
        """A comparison touching a number (or epoch-ms date) is numeric on both sides.

        Cells are read with ``->>`` as text, and ``'3' < '10'`` is false as text.
        ``row_data->>col < 10`` is a type error, which used to surface as a 500.
        """
        if self._is_numeric_operand(expr.left) or self._is_numeric_operand(expr.right):
            return self._numeric_comparison_sql(expr)
        op = self._sql_op(expr.op)
        return f"{self._expr_sql(expr.left)} {op} {self._expr_sql(expr.right)}"

    def _numeric_comparison_sql(self, expr: BinOp) -> str:
        op = self._sql_op(expr.op)
        return f"{self._numeric_operand(expr.left)} {op} {self._numeric_operand(expr.right)}"

    def _numeric_operand(self, expr: object) -> str:
        if isinstance(expr, Literal):
            v = expr.value
            if v is None:
                return "NULL"
            if isinstance(v, bool):
                raise CodegenError("Cannot compare a number with a boolean")
            if isinstance(v, (int, float)):
                return str(v)
            text = str(v).strip()
            if not NUMBER_TEXT.fullmatch(text):
                raise CodegenError(f"Cannot compare a number with the non-numeric value {text!r}")
            return str(text)
        if isinstance(expr, ParamExpr):
            return f"CAST({self._expr_sql(expr)} AS numeric)"
        # A cell can hold anything the user typed (an empty string, "abc").
        # Reading it as numeric must give NULL for those, not an error.
        cell = f"({self._expr_sql(expr)})::text"
        return f"(CASE WHEN {cell} ~ '^-?[0-9]+([.][0-9]+)?$' THEN {cell}::numeric END)"

    def _numeric(self, expr: object) -> str:
        sql = self._expr_sql(expr)
        if isinstance(expr, FieldAccess):
            return f"({sql})::numeric"
        return sql

    def _sort_key_sql(self, key: SortKey) -> str:
        # sort_asc/sort_desc pass a Literal string alias — output unquoted
        if isinstance(key.expr, Literal) and isinstance(key.expr.value, str):
            sql = _sql_identifier(str(key.expr.value))
        else:
            sql = self._value_sql(key.expr)
        return f"{sql} DESC" if key.desc else f"{sql} ASC"

    def _sql_op(self, op: str) -> str:
        return {
            "==": "=",
            "!=": "!=",
            "<": "<",
            "<=": "<=",
            ">": ">",
            ">=": ">=",
            "&&": "AND",
            "||": "OR",
        }.get(op, op)
