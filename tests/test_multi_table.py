"""table() and table((t)->{...}): one query over several tables."""

from __future__ import annotations

import pytest

from lattice_ql import compile
from lattice_ql.error import LatticeQLError


def _col(cid: str, kind: str = "text") -> dict:
    return {"id": cid, "type": kind}


SCHEMA = {
    "tasks": {"columns": {"status": _col("t-status"), "points": _col("t-points", "int")}},
    "bugs": {"columns": {"status": _col("b-status"), "tags": _col("b-tags", "strings")}},
    "notes": {"columns": {"body": _col("n-body")}},
    "o'brien": {"columns": {"body": _col("o-body")}},
}


def sql(query: str, schema: dict = SCHEMA) -> str:
    return compile(query, schema).sql


def _tables(text: str) -> list[str]:
    quoted = {name: name.replace("'", "''") for name in SCHEMA}
    return [name for name in SCHEMA if f"'_table', '{quoted[name]}'::text" in text]


def test_selector_picks_tables_by_column():
    out = sql('table((t)->{"status" in t.columns})')
    assert sorted(_tables(out)) == ["bugs", "tasks"]
    assert out.count("UNION ALL") == 1


def test_bare_table_is_every_table():
    out = sql("table()")
    assert sorted(_tables(out)) == sorted(SCHEMA)


def test_every_branch_stays_in_the_callers_workspace():
    out = sql("table()")
    assert out.count("workspace_id = CAST(:workspace_id AS uuid)") == len(SCHEMA)


def test_selector_by_name():
    out = sql('table((t)->{t.name == "notes" || t.name in @["bugs"]})')
    assert sorted(_tables(out)) == ["bugs", "notes"]
    assert sorted(_tables(sql('table((t)->{t.name != "notes" && !("status" in t.columns)})'))) == ["o'brien"]


def test_filter_uses_each_tables_own_column_id():
    out = sql('table((t)->{"status" in t.columns}) | filter((r)->{r.status == "todo"})')
    assert '{"t-status":"todo"}' in out
    assert '{"b-status":"todo"}' in out


def test_row_list_returns_the_stored_row_data():
    out = sql("table()")
    assert out.startswith("SELECT table_id,\n       row_id,\n       raw_data AS row_data,\n       created_by,")


def test_missing_column_reads_as_null():
    out = sql('table() | filter((r)->{r.status == "todo"})')
    assert "NULL = 'todo'" in out
    out = sql('table() | filter((r)->{"x" in r.tags})')
    assert "AND FALSE" in out


def test_group_by_table_name_and_a_shared_column():
    out = sql('table((t)->{"status" in t.columns}) | group_by((r)->{r._table}) | aggregate(count())')
    assert "row_data->>'_table'" in out
    assert "COUNT(*)" in out


def test_aggregate_a_column_only_some_tables_have():
    out = sql('table() | aggregate(@{"total": sum(r.points)})')
    assert "'points', row_data->'t-points'" in out
    assert "SUM((row_data->>'points')::numeric)" in out


def test_sort_by_a_column():
    out = sql('table((t)->{"status" in t.columns}) | sort(r.status) | limit(5)')
    assert "ORDER BY row_data->>'status' ASC" in out
    assert out.rstrip().endswith("LIMIT 5;")


def test_filter_on_table_name():
    out = sql('table() | filter((r)->{r._table == "bugs"})')
    assert "'bugs' = 'bugs'" in out
    assert "'tasks' = 'bugs'" in out


def test_conflicting_types_are_refused():
    schema = {"a": {"columns": {"n": _col("a-n", "int")}}, "b": {"columns": {"n": _col("b-n")}}}
    with pytest.raises(LatticeQLError, match="different types"):
        compile('table() | filter((r)->{r.n == "1"})', schema)
    # The same tables are fine while the query does not read the column.
    compile("table() | aggregate(count())", schema)


def test_a_column_no_selected_table_has_is_refused():
    with pytest.raises(LatticeQLError, match="not found"):
        compile('table() | filter((r)->{r.nope == "1"})', SCHEMA)


def test_no_matching_table_is_an_empty_result():
    out = sql('table((t)->{t.name == "absent"}) | filter((r)->{r.status == "x"})')
    assert "WHERE FALSE" in out
    assert "FROM rows" not in out


@pytest.mark.parametrize("query", [
    'table((t)->{t.rows == "x"})',
    'table((t)->{t.name})',
    'table((t)->{t.name > "a"})',
])
def test_bad_selectors_are_refused(query):
    with pytest.raises(LatticeQLError):
        compile(query, SCHEMA)


def test_single_table_is_unchanged():
    out = sql('table("tasks")')
    assert "_table" not in out
    assert out.startswith("SELECT table_id,\n       row_id,\n       row_data,\n       created_by,")
