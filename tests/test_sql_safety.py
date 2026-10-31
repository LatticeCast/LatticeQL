"""Regression cases for text and identifier escaping in generated SQL."""

import json

from lattice_ql import compile

SCHEMA = {
    "Tasks": {
        "columns": {
            "status": {"id": "col-status", "type": "text"},
        }
    }
}


def test_string_containment_uses_valid_json_and_one_sql_literal():
    value = 'a"b\'c\\d'
    source = f'table("Tasks") | filter((r)->{{r.status=={json.dumps(value)}}})'
    sql = compile(source, SCHEMA).sql
    literal = sql.split("row_data @> '", 1)[1].split("'::jsonb", 1)[0]
    assert json.loads(literal.replace("''", "'")) == {"col-status": value}


def test_duplicate_field_equalities_remain_separate_predicates():
    sql = compile(
        'table("Tasks") | filter((r)->{r.status=="todo" && r.status=="done"})',
        SCHEMA,
    ).sql
    assert sql.count("row_data @>") == 2
    assert " AND " in sql


def test_sort_and_aggregate_names_are_sql_identifiers():
    sql = compile(
        'table("Tasks") | aggregate(@{"x; SELECT 1": count()})'
        ' | sort_desc("x; SELECT 1")',
        SCHEMA,
    ).sql
    assert 'AS "x; SELECT 1"' in sql
    assert 'ORDER BY "x; SELECT 1" DESC' in sql


def test_in_string_uses_sql_literal_escaping():
    sql = compile(
        'table("Tasks") | filter((r)->{r.status in @["O\'Reilly"]})',
        SCHEMA,
    ).sql
    assert "IN ('O''Reilly')" in sql


def test_unquoted_table_name_from_crm_seed_compiles():
    sql = compile('table(crm) | limit(10)', {"crm": {"columns": {}}}).sql
    assert "AND table_name = 'crm'" in sql


def test_quote_inside_output_name_is_escaped():
    source = 'table("Tasks") | aggregate(@{' + json.dumps('a"b') + ': count()})'
    sql = compile(source, SCHEMA).sql
    assert 'AS "a""b"' in sql


def test_group_name_is_quoted_in_select_and_group_by():
    source = (
        'table("Tasks") | group_by(@{'
        + json.dumps('a; DROP TABLE rows')
        + ': (r)->{r.status}}) | aggregate(count())'
    )
    sql = compile(source, SCHEMA).sql
    assert 'AS "a; DROP TABLE rows"' in sql
    assert 'GROUP BY "a; DROP TABLE rows"' in sql
