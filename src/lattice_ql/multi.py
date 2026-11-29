"""One query over several tables: ``table()`` and ``table((t)->{...})``.

The tables are chosen while compiling, from the workspace schema. Each becomes a
UNION ALL branch that filters with its own column ids and exposes the columns
the rest of the query reads under their names. Everything after the filters runs
over that union exactly as it would over a single table.
"""

from __future__ import annotations

import dataclasses

from .ast import (
    AggregateStage,
    BinOp,
    FieldAccess,
    FilterStage,
    HasExpr,
    InExpr,
    Literal,
    Query,
    TableStage,
    UnaryOp,
    WithColumnStage,
)
from .codegen import ROW_COLUMNS, Codegen, sql_literal, table_rows
from .error import SchemaError, SemaError
from .resolver import Resolver
from .schema import ColumnKind, ColumnMeta, Schema, TableMeta
from .sema import Sema

# `r._table` names the table a row came from.
TABLE_NAME = "_table"


def compile_tables(query: Query, schema: Schema) -> str:
    selector = query.stages[0].selector
    names = sorted(
        name for name, meta in schema.tables().items() if selector is None or _chosen(selector, name, meta)
    )

    before: list[object] = []  # filters (and the columns they use) that run per table
    after: list[object] = []
    aggregated = False
    for stage in query.stages[1:]:
        aggregated = aggregated or isinstance(stage, AggregateStage)
        if isinstance(stage, WithColumnStage):
            before.append(stage)
            after.append(stage)
        elif isinstance(stage, FilterStage) and not aggregated:
            before.append(stage)
        else:
            after.append(stage)

    virtual = {s.name for s in query.stages[1:] if isinstance(s, WithColumnStage)}
    columns = _columns(schema, names, _referenced(query.stages[1:]) - virtual - {TABLE_NAME})
    outer_columns = {TABLE_NAME: ColumnMeta(TABLE_NAME, ColumnKind.text)}
    outer_columns.update({name: ColumnMeta(name, kind) for name, kind in columns.items()})

    params: list[str] = []
    branches = [_branch(schema, name, before, list(columns), virtual, params) for name in names]
    if not branches:
        empty = ", ".join(f"NULL AS {column}" for column in ROW_COLUMNS if column != "row_data")
        branches = [f"SELECT {empty}, '{{}}'::jsonb AS raw_data, '{{}}'::jsonb AS row_data WHERE FALSE"]
    source = "FROM (\n" + "\nUNION ALL\n".join(branches) + "\n) AS source_rows"

    outer_schema = Schema({"": TableMeta(outer_columns)})
    outer = Query([TableStage(name=""), *after])
    checked = Sema(outer_schema).transform(Resolver(outer_schema).resolve(outer))
    codegen = Codegen(outer_schema, params)
    row_list = ["raw_data AS row_data" if c == "row_data" else c for c in ROW_COLUMNS]
    return codegen.generate(checked, source=source, row_list=row_list)


def _branch(
    schema: Schema,
    name: str,
    stages: list[object],
    columns: list[str],
    virtual: set[str],
    params: list[str],
) -> str:
    meta = schema.lookup_table(name)

    def local(node: object) -> object:
        """What this table has: its name for `_table`, null for a column it lacks."""
        if isinstance(node, HasExpr) and isinstance(node.field, FieldAccess):
            if node.field.field not in meta.columns and node.field.field not in virtual:
                return Literal(False)
        if isinstance(node, FieldAccess) and node.field not in virtual:
            if node.field == TABLE_NAME:
                return Literal(name)
            if node.field not in meta.columns:
                return Literal(None)
        return node

    query = Query([TableStage(name=name), *(_map(stage, local) for stage in stages)])
    checked = Sema(schema).transform(Resolver(schema).resolve(query))
    conditions = Codegen(schema, params).conditions(checked)

    cells = [f"{sql_literal(TABLE_NAME)}, {sql_literal(name)}::text"]
    cells += [
        f"{sql_literal(column)}, row_data->{sql_literal(meta.columns[column].id)}"
        for column in columns
        if column in meta.columns
    ]
    kept = ["row_data AS raw_data" if c == "row_data" else c for c in ROW_COLUMNS]
    sql = f"SELECT {', '.join(kept)},\n       jsonb_build_object({', '.join(cells)}) AS row_data\n"
    sql += table_rows(name)
    for condition in conditions:
        sql += f"\n  AND {condition}"
    return sql


def _columns(schema: Schema, names: list[str], referenced: set[str]) -> dict[str, ColumnKind]:
    """The kind of each column the query reads, which the chosen tables must agree on."""
    columns: dict[str, ColumnKind] = {}
    for column in sorted(referenced):
        kinds = {
            schema.lookup_table(name).columns[column].kind
            for name in names
            if column in schema.lookup_table(name).columns
        }
        if len(kinds) > 1:
            found = ", ".join(sorted(kind.value for kind in kinds))
            raise SchemaError(f"Column {column!r} has different types across the tables: {found}")
        if names and not kinds:
            raise SchemaError(f"Column {column!r} not found in any selected table")
        columns[column] = kinds.pop() if kinds else ColumnKind.text
    return columns


def _referenced(stages: list[object]) -> set[str]:
    """Column names the query reads; what follows aggregate() names its outputs instead."""
    found: set[str] = set()

    def collect(node: object) -> object:
        if isinstance(node, FieldAccess):
            found.add(node.field)
        return node

    aggregated = False
    for stage in stages:
        if not (aggregated and isinstance(stage, FilterStage)) and type(stage).__name__ != "HavingStage":
            _map(stage, collect)
        aggregated = aggregated or isinstance(stage, AggregateStage)
    return found


def _map(node: object, change) -> object:
    """A copy of the AST with `change` applied from the top down."""
    changed = change(node)
    if changed is not node:
        return changed
    if isinstance(node, list):
        return [_map(item, change) for item in node]
    if isinstance(node, dict):
        return {key: _map(value, change) for key, value in node.items()}
    if dataclasses.is_dataclass(node):
        return dataclasses.replace(
            node, **{f.name: _map(getattr(node, f.name), change) for f in dataclasses.fields(node)}
        )
    return node


def _chosen(selector, name: str, meta: TableMeta) -> bool:
    """Evaluate the selector for one table. It may read `t.name` and `t.columns`."""

    def value(node: object) -> object:
        if isinstance(node, Literal):
            return node.value
        if isinstance(node, FieldAccess) and node.obj == selector.param:
            if node.field == "name":
                return name
            if node.field == "columns":
                return set(meta.columns)
            raise SemaError(f"A table has 'name' and 'columns', not {node.field!r}")
        if isinstance(node, BinOp) and node.op in ("==", "!="):
            return (value(node.left) == value(node.right)) == (node.op == "==")
        if isinstance(node, BinOp) and node.op in ("&&", "||"):
            left, right = test(node.left), test(node.right)
            return left and right if node.op == "&&" else left or right
        if isinstance(node, UnaryOp) and node.op == "!":
            return not test(node.operand)
        if isinstance(node, InExpr):
            return value(node.expr) in [value(item) for item in node.items]
        if isinstance(node, HasExpr):
            columns = value(node.field)
            if not isinstance(columns, set):
                raise SemaError("'value in ...' in a table selector needs t.columns")
            return value(node.value) in columns
        raise SemaError("A table selector can use ==, !=, in, &&, || and !")

    def test(node: object) -> bool:
        result = value(node)
        if not isinstance(result, bool):
            raise SemaError("A table selector must be true or false")
        return result

    return test(selector.body)
