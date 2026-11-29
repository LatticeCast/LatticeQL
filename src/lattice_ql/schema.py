from __future__ import annotations

import json
import re
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Union

from .error import SchemaError


class ColumnKind(str, Enum):
    select = "select"
    text = "text"
    strings = "strings"
    tags = "tags"
    int = "int"
    double = "double"
    number = "number"
    date = "date"
    datetime = "datetime"
    bool = "bool"
    url = "url"
    doc = "doc"


# The storage kinds are text, int, double, strings and doc. Every other kind is only
# a way to read one of those, and maps to the kind that replaces it. They still
# compile exactly as before; the host should describe its columns by storage kind
# and leave the reading (a date, a link, a checkbox, a select) to the client.
DEPRECATED_KINDS: dict[ColumnKind, str] = {
    ColumnKind.select: "text",
    ColumnKind.bool: "strings",
    ColumnKind.url: "text",
    ColumnKind.number: "double",
    ColumnKind.date: "int",
    ColumnKind.datetime: "int",
    ColumnKind.tags: "strings",
}


# Cells of these kinds are JSON numbers. Dates are stored as UTC epoch milliseconds.
NUMERIC_KINDS = frozenset(
    {ColumnKind.int, ColumnKind.double, ColumnKind.number, ColumnKind.date, ColumnKind.datetime}
)
NUMBER_TEXT = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")


def deprecated_replacement(kind: ColumnKind) -> str | None:
    """The kind to use instead of a deprecated one, or None when it is not deprecated."""
    return DEPRECATED_KINDS.get(kind)


@dataclass
class ColumnMeta:
    id: str
    kind: ColumnKind


@dataclass
class TableMeta:
    """A table as LQL sees it: addressed by its workspace-local name."""

    columns: dict[str, ColumnMeta]


class Schema:
    def __init__(self, tables: dict[str, TableMeta]) -> None:
        self._tables = tables

    @classmethod
    def empty(cls) -> Schema:
        return cls({})

    @classmethod
    def from_dict(cls, data: dict) -> Schema:
        tables: dict[str, TableMeta] = {}
        for table_name, tdata in data.items():
            if not isinstance(tdata, dict) or not isinstance(tdata.get("columns"), dict):
                raise SchemaError(f"Table {table_name!r} requires a columns object")
            cols: dict[str, ColumnMeta] = {}
            for col_name, cdata in tdata["columns"].items():
                try:
                    kind = ColumnKind(cdata["type"])
                except ValueError as exc:
                    raise SchemaError(f"Unknown column type: {cdata['type']}") from exc
                cols[col_name] = ColumnMeta(id=cdata["id"], kind=kind)
            tables[table_name] = TableMeta(columns=cols)
        return cls(tables)

    @classmethod
    def from_json(cls, text: str) -> Schema:
        try:
            data = json.loads(text)
        except json.JSONDecodeError as exc:
            raise SchemaError(f"Invalid JSON: {exc}") from exc
        return cls.from_dict(data)

    def tables(self) -> dict[str, TableMeta]:
        return self._tables

    def lookup_column(self, table_name: str, col_name: str) -> ColumnMeta | None:
        table = self._tables.get(table_name)
        if table is None:
            return None
        return table.columns.get(col_name)

    def lookup_table(self, table_name: str) -> TableMeta | None:
        return self._tables.get(table_name)


def load_schema(schema: Union[dict, str, Path]) -> Schema:
    if isinstance(schema, dict):
        return Schema.from_dict(schema)
    if isinstance(schema, Path):
        try:
            text = schema.read_text(encoding="utf-8")
        except OSError as exc:
            raise SchemaError(f"Cannot read schema file {schema}: {exc}") from exc
        return Schema.from_json(text)
    # str: if it looks like a file path (doesn't start with '{'), treat as path
    if not schema.lstrip().startswith("{"):
        path = Path(schema)
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise SchemaError(f"Cannot read schema file {schema!r}: {exc}") from exc
        return Schema.from_json(text)
    return Schema.from_json(schema)
