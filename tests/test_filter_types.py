"""Filtering, sorting and grouping on int, double and strings columns, from source to SQL."""

from __future__ import annotations

import pytest

from lattice_ql import compile
from lattice_ql.error import LatticeQLError

_SCHEMA = {
    "Items": {
        "columns": {
            "qty": {"id": "q", "type": "int"},
            "price": {"id": "p", "type": "double"},
            "tags": {"id": "t", "type": "strings"},
            "name": {"id": "n", "type": "text"},
        }
    }
}


def _sql(stages: str) -> str:
    return compile(f'table("Items") | {stages}', _SCHEMA).sql


def _where(condition: str) -> str:
    return _sql(f"filter((r) -> {{ {condition} }}) | aggregate(count())")


@pytest.mark.parametrize(
    "condition, containment",
    [
        ("r.qty == 2", '{"q":2}'),
        ("r.price == -0.5", '{"p":-0.5}'),
        ('r.price == "2.5"', '{"p":2.5}'),
        ('r.name == "2"', '{"n":"2"}'),
        ('"a" in r.tags', '{"t":["a"]}'),
        ('"a" in r.tags && "b" in r.tags', '{"t":["a","b"]}'),
        ('"a" in r.tags && r.qty == 1', '{"t":["a"],"q":1}'),
    ],
)
def test_equality_and_membership_use_containment(condition, containment):
    assert f"row_data @> '{containment}'::jsonb" in _where(condition)


@pytest.mark.parametrize("condition", ["r.qty != 2", "r.qty in @[1, 2]", "r.qty == r.price"])
def test_other_number_comparisons_are_numeric(condition):
    sql = _where(condition)
    assert "::numeric END" in sql
    assert "row_data->>'q' !=" not in sql and "row_data->>'q'  IN" not in sql


def test_negative_number_in_ordering():
    assert _where("r.price > -1").rstrip(";").endswith("> -1")


@pytest.mark.parametrize(
    "stages", ["sort(r.price)", "group_by((r) -> { r.qty }) | aggregate(count())"]
)
def test_numbers_sort_and_group_as_numbers(stages):
    assert "::numeric END" in _sql(stages)


def test_text_still_sorts_as_text():
    assert "::numeric" not in _sql("sort(r.name)")


@pytest.mark.parametrize(
    "condition",
    [
        'r.qty == "abc"',
        'r.tags == "a"',
        'r.tags != "a"',
        'r.tags in @["a"]',
        'r.tags == "a" && r.name == "x"',
        '"a" in r.name',
        "1 in r.tags",
    ],
)
def test_comparisons_that_could_only_match_nothing_are_refused(condition):
    with pytest.raises(LatticeQLError):
        _where(condition)
