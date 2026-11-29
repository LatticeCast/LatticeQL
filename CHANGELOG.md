# Changelog

All notable changes to LatticeQL (Python) are documented here.

---

### v0.7.0 — 2026-11-29 — several tables in one query, whole rows

- `table()` queries every table of the workspace and `table((t)->{...})` those the
  condition accepts (README 1.1b).
- **Breaking:** a row query returns the whole row (`table_id`, `row_id`, `row_data`,
  `created_by`, `updated_by`, `created_at`, `updated_at`), not just `row_id` and
  `row_data`. Aggregates are unchanged.

### v0.6.6 — 2026-11-28 — filters, sorting and grouping on number and strings columns

- Fixed: `==`, `!=` and `in @[...]` on `int` and `double` columns failed in
  PostgreSQL (text compared with a number). `==` with numeric text (`"2.5"`)
  matched nothing.
- Fixed: `sort` and `group_by` on a number column ordered it as text.
- Negative number literals (`-1`, `-0.5`) are accepted.
- `"value" in r.column` on a `strings` column, as documented in README 10.2,
  is implemented.
- `==`, `!=` and `in @[...]` between a `strings` column and a string are now an
  error; they returned wrong results without saying so.

### v0.6.5 — 2026-11-28 — int, double and strings kinds

- New storage kind `strings`: an array of strings, which a client may read as
  tags or as a checkbox (T, F). It replaces `tags`, and `bool` too.
- New storage kinds `int` and `double`. Both order numerically and both take
  `sum`, `avg` and the other numeric aggregates. `bucket()` accepts an `int`
  column: an int may hold epoch milliseconds, and reading it as a time is the
  query author's decision, not the schema's.
- `number`, `date`, `datetime` and `tags` join the deprecated kinds (`double`,
  `int`, `int`, `strings`), and `bool` now points at `strings` instead of
  `text`. They compile exactly as before. The storage kinds are now `text`,
  `int`, `double`, `strings` and `doc`.
- Error texts changed: a numeric aggregate asks for "an 'int' or 'double'
  column", and bucket() for "an 'int' column holding epoch milliseconds".

### v0.6.4 — 2026-11-28 — deprecated kinds are listed

- `select`, `bool` and `url` are marked deprecated in favour of `text` plus a
  display hint kept by the host. `schema.DEPRECATED_KINDS` and
  `deprecated_replacement(kind)` expose the list; compilation is unchanged.
- README section 27 now describes the numeric ordering from 0.6.3 and the
  deprecated kinds.

### v0.6.3 — 2026-11-28 — ordering comparisons on number columns are numeric

- `<`, `<=`, `>`, `>=` used to compare the cell text (`row_data->>col`), so
  `3 < 10` was false and `r.n < 10` was a Postgres type error (a 500 in the
  host). When either side is a `number`, `date` or `datetime` column or a
  numeric literal, both sides are now read as `numeric`.
- A cell that is empty, missing or not a number reads as NULL, so it never
  matches and never raises. A quoted numeric literal (`"10"`) is accepted; a
  non-numeric one (`"abc"`) is a `CodegenError` at compile time.
- Text-against-text comparisons are unchanged. `==` and `!=` are unchanged.
- The cast is a guarded `CASE`, not a bare `::numeric`, so a per-column btree on
  `(row_data->>col)::numeric` is not used for these comparisons yet.

### v0.6.1 — 2026-10-24 — row lists can sort by a row timestamp

- The source subquery now selects `created_at` and `updated_at` alongside
  `row_id` and `row_data`, so `sort_desc("updated_at")` resolves instead of
  failing with `column "updated_at" does not exist`. The outer projection still
  exposes only `row_id` and `row_data`.

### v0.6 — 2026-10-24 — workspace-scoped table-name resolution

- Breaking: schema no longer accepts `table_id`; it contains table names and
  columns only.
- `compile()` returns `CompiledQuery(sql, params)`. The table name comes from
  the query text and is inlined as a string literal, so a compiled query cannot
  be retargeted by its caller; the only execution parameter is
  `:workspace_id`, which resolves `rows.table_id` through `tables` under
  row-level security. `params` is empty — the compiler binds nothing of its
  own — and free `$param` references still emit positional `$1..$n` for the
  host to bind.
- Fixed: `filter` after `aggregate` (HAVING) referenced the output alias.
  PostgreSQL resolves neither SELECT aliases nor aggregate names in HAVING, so
  `g.measure` / `g.dim_0` now expand to the expression they stand for
  (`COUNT(*)`, the grouping expression). GIN containment in HAVING (string
  equality on a column) raises a `CodegenError` instead of emitting a
  row-level predicate. Non-aggregate row lists project only `row_id` and
  `row_data`.

### v0.5 — 2026-10-23 — rows are addressed by the table identity alone

- Breaking: emitted SQL no longer carries `AND workspace_id = $1`. Rows have no
  workspace of their own; the table identity addresses them and the caller's
  workspace authorises it through row-level security.
- Parameters therefore start at `$1` instead of `$2`; the CLI no longer has an
  implicit first placeholder to fill.
- `_site/examples` goldens updated to the workspace-free predicates.

---

### v0.4 — 2026-10-23 — tables are addressed by name and identified by a number

- Breaking: `schema["<table_name>"]["table_id"]` is the table's BIGINT identity, not a
  slug string. `Schema.from_dict` normalises it with `int()` and raises `SchemaError`
  when it is not numeric, so a stale slug fails loudly instead of compiling.
- `TableMeta.table_id` is now `int`; queries still name tables (`table("Tasks")`) and the
  compiler inlines the identity from the schema dict it was handed — no lookup query.
- `codegen` emits the identity as a bare numeric literal, so the BIGINT primary key is
  used and nothing from the schema can be injected into the SQL text.
- Golden examples and the `_site/examples` schema moved from slug ids to numbers.

---

### v0.1 — 2026-04-30 — Python text-to-text compiler MVP

- Added `pyproject.toml` — `lattice-ql` package, editable install (`pip install -e .`), `lqlc` entry point
- Added `src/lattice_ql/` package layout with `__init__.py` exposing `compile(lql, schema) -> str`
- Added `lattice_ql.lexer` — regex-driven single-pass tokenizer; supports strings, numbers, booleans, null, operators (`|`, `->`, `:=`, `==`, `!=`, `<`, `<=`, `>`, `>=`, `&&`, `||`, `!`), `@`, `$param`
- Added `lattice_ql.ast` — typed dataclass AST nodes: `Program`, `LetBinding`, `Query`, all stage types, all expression types, `GinContainment`
- Added `lattice_ql.parser` — hand-written recursive-descent parser; parses full pipeline DSL including `match` expressions, `@{...}` record literals, `@[...]` list literals, pipe-form built-ins (`bucket`)
- Added `lattice_ql.schema` — `Schema` / `ColumnMeta` dataclasses; loads from JSON file path, JSON string, or `dict`; `UNIQUE(workspace, table_name)` semantics enforced
- Added `lattice_ql.resolver` — maps human column names to `col_id` UUIDs in `row_data`; rejects unknown column names at compile time
- Added `lattice_ql.sema` — semantic analysis pass: GIN flattening (consecutive `field == "str"` AND-chains collapse into a single `@>` containment check), `bucket()` requires `date`-typed column, numeric aggregates require `number`-typed column, `having()` requires a prior `aggregate()` in the pipeline
- Added `lattice_ql.codegen` — SQL emitter: `SELECT … FROM rows WHERE table_id = (…) [AND …] [GROUP BY] [HAVING] [ORDER BY] [LIMIT]`; `$1` = `workspace_id`, subsequent `$N` for `$param` references in order of appearance
- Supported pipeline primitives: `table`, `filter`, `with_column` (`match` value and guard forms), `group_by` (positional and named), `aggregate` (single and named-map form, `*_if` conditional family, `percentile`, `median`, `stddev`, `variance`), `sort_asc` / `sort_desc`, `limit`, post-aggregate `filter` (compiles to HAVING), `having`
- Supported expressions: field access (`r.col`), numeric/string/bool/null literals, `$param` references, binary operators (`==`, `!=`, `<`, `<=`, `>`, `>=`, `&&`, `||`), unary `!`, `in @[...]` list membership, `match` / CASE–WHEN, `bucket(unit)` pipe (UTC date_trunc), virtual columns via `with_column`
- Added `:=` named bases — compile-time inline expansion; `VarRefStage` spliced into the referencing pipeline
- Added `lattice_ql.cli` — `lqlc` binary; reads `.lql` from file or stdin; `--schema FILE` and `--schema-json JSON` (mutually exclusive); exits 0 on success, 1 on any compiler error
- Added golden tests (`tests/test_golden.py`) against all 11 `_site/examples/*.lql` / `*.sql` fixture pairs
- Added unit tests for schema loader, resolver, sema, codegen, and CLI
- v0.2 deferred: `join`, `lookup`, `lookup_recursive`, `with_window`, `unnest`, set ops (`union` / `intersect` / `except`), `distinct`, `has` / `not_has`, `project`, `--emit-params` sidecar, `--workspace` literal substitution, WASM build
