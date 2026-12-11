# Arrow / DuckDB migration plan (v2 operators)

Working plan for finishing the v1 → v2 (Arrow + DuckDB) migration. Tick items off
as they land; add notes under an item rather than rewriting it, so the history of
decisions stays readable.

Build/test always with the tag: `go test -tags=duckdb_arrow -short ./...`

**Scope decisions already made**
- Objectify will **not** be ported to v2.
- Order of work: (1) Filter + Aggregate → DuckDB, (2) NewColumn issues,
  (3) memory ownership, (4) SQL function injection. Section 5 is the backlog of
  other findings from the audit, to pick up afterwards.

**Guiding rule for behavioural differences from v1** (same rule GroupBy already
follows, see the doc comment on `GroupByOperator.Transform`): reproduce v1 where
v1 *decides* something; deviate only where v1 loses data, panics or is
non-deterministic, and document every deviation in the operator's doc comment
and pin it with a test.

---

## Phase 1 — Move Filter and Aggregate onto DuckDB ✅ (2026-12-11)

Both operators now run through `executeSQLQueryDuck`. Every behaviour is pinned
against the v1 operator by differential tests (`operatorv2/filter_test.go`,
`operatorv2/aggregate_test.go`): same raw data and config JSON through
`operator.*` and `operatorv2.*`, results compared value by value (and type by
type for Aggregate).

### 1A. Filter — done

- [x] Engine switched to DuckDB (`TransformTyped`, `operatorv2/filter.go`).
      Result keeps the input schema → fixes the schema drift (empty result /
      all-null column typed `null`, int32 → int64, follow-up filter failing).
- [x] Field names quoted with `quoteDuckIdentifier`, values escaped (`'` →
      `''`) once, in `buildCriteriaText`. `O'Brien`, backticks / quotes in
      column names now work (v1 fails on both).
- [x] `chainWith` validated: only AND / OR (any case). Only deviation that
      rejects something v1 accepts — v1 silently returned no rows.
- [x] Differential tests found two real engine differences, both fixed to
      match v1:
  - `!=` keeps rows whose field is null in v1 (qlbridge) → emitted as
        `IS DISTINCT FROM`. (`NOT CONTAINS` drops nulls in v1 and still does.)
  - Timestamp comparisons used the machine's timezone → `SET TimeZone='UTC'`
        now runs for every DuckDB query in `executeSQLQueryDuckWith` (moved from
        NewColumn's macro list). Tests pass under TZ=Asia/Tokyo and
        America/Los_Angeles.
- [x] Inherited v1 gaps kept as-is (v1 compatibility): `<`/`>` on time-of-day
      rejected, CONTAINS only on strings, `parsePercentage("50%")` = 50,
      `t-1w` an error, doubles written with `%f` (6 decimals).
- [x] Tests: 60+ parity cases (every type × operator, lists, nested AND/OR,
      dynamic dates, IS EMPTY on every type, error cases), schema kept,
      filter-after-filter, awkward column names, quotes in values, value cannot
      act as SQL, object column, 50k-row order preservation.

### 1B. Aggregate — done

- [x] Rewritten on DuckDB (`operatorv2/aggregate.go`): one query, aggregates
      in input-column order then group-by columns (v1's layout), groups ordered
      by first appearance.
- [x] Every method reproduces v1's value **and result type** (verified by the
      parity sweep over all column types):
      sumx/average/mincol/maxcol/weighted_average → Double, 0 for a group with
      no numbers, text/bool read as no value, timestamps read as epoch-ms (as
      qlbridge does); median int → Long (v1 int64 truncation); median bool →
      null; lmnagg on date / time-of-day → null (v1 has no case for them);
      weighted_average NaN (all weights null) → null, ±Inf kept.
- [x] Integer median overflow fixed in the shared `groupByMedianExpr`
      (sum in HUGEINT, `//` truncates like Go).
- [x] GroupBy aggregate columns now use the same v1 result types
      (`v1AggregateResultType`, shared) — e.g. sumx over ints is Double again,
      not int64. Pinned by `TestGroupByAggregateTypesMatchV1`.
- [x] Deviations from v1 (documented on `AggregateOperator.TransformWithConfig`):
  - mincol/maxcol return the real min/max (v1's zero-seed bug returns 0).
    **⚠ Open question** — see "Decisions needed" below.
  - Deterministic group order (v1: random hash-map order).
  - Empty select with ≥2 group-bys and two aggregates over one column produce
    the described result (v1: garbled column / zero rows).
  - Unknown method, unknown column, weighted_average with one column → named
    error (v1: SQL parse error). Aggregating into a group-by column is allowed
    (duplicate column, as v1) unless the types differ.
  - IntType columns stay IntType (v1's result conversion widens to Long) —
    same as Filter.

### 1C. Clean-up — done

- [x] qlbridge execution path removed from production code
      (`executeSQLQuery`, `convertToDataSet`, `queryCellValue`, `derefValue`,
      registry lock, `buildSelectStatement`, dead `addKeyRowToDataset`). It
      lives on, test-only, in `operatorv2/qlbridge_reference_test.go` as the
      reference the `TestDuck*Parity` engine tests compare DuckDB against.
- [x] Build-tag hygiene: `filter.go`, `aggregate.go`, `lookup.go`,
      `mappedValue.go` now carry `duckdb_arrow`; `flatColumn` and
      `quoteDuckIdentifier` moved to `common.go`, so a tagless build still
      fails with only the guard's error.
- [x] Lookup parity test relaxed for one type: v1's filter widened a filtered
      right-side IntType column to Long; v2 keeps IntType (same as unfiltered).
- [ ] → moved to Phase 4: `buildLiminaAggSelectStatement` (now in
      `groupby.go`) still validates GroupBy methods against the qlbridge
      registry, because in v1 injected aggregate functions are valid methods.
      Replace it when injection lands.

### Decisions needed (from Phase 1)

- **mincol / maxcol**: v1 returns 0 for all-positive (mincol) / all-negative
  (maxcol) groups and treats null cells as 0. v2 Aggregate and GroupBy return
  the real min/max. Reproducing v1 exactly is a one-line change in
  `aggregateExpr` / `rewriteGroupByAgg` (`LEAST(0, …)` / `GREATEST(0, …)` over
  `COALESCE(x, 0)`).
- **GroupBy numeric method on a text column**: v2 GroupBy errors; v1 returns 0
  (and v2 Aggregate now returns 0, as v1). Make GroupBy match?
- Big-data tests (`TestBigData*`) were skipped: the external fixture could not
  be downloaded in this environment. Run `make testbigdata` where it can.

## Phase 2 — NewColumn issues

All in `operatorv2/newColumnv2_sql.go` unless noted. Each fix gets a
v1-vs-v2 differential test case.

- [ ] **2.1 Function names rewritten inside quoted column names** (highest
      priority — breaks real configs like `` `First (EUR)` ``,
      `` `Date (Settle)` ``). `rewriteNewColumnFuncNames` (:506) and
      `replaceFuncCall` (:578) scan text that still contains identifiers.
      Fix: in `extractSQLLiterals`, replace quoted identifiers with placeholders
      too (e.g. `\x00I<n>\x00`, restored as double-quoted identifiers at the
      end), and extend `duckIdentPattern` to match the placeholder so the
      CONTAINS / `= NULL` / lmnagg regexes still anchor on columns. Things that
      read the column *name* (`rewriteLmnAgg`, median's type lookup) must
      resolve the placeholder back to the name.
- [ ] **2.2 One bad value fails the whole step.** v1 gives NULL for that row.
      Use `try_cast` instead of `CAST` in the value-reading macros: plus, minus,
      multiply, divide, abs, round, floorx, minx, maxx, todate, totime, left,
      right, split, date, time, datetimeutc. For `make_date` / `make_time` /
      `make_timestamp` with out-of-range parts (`DATE(2020,13,1)`), wrap in
      DuckDB's `try(...)` (verify it exists in the bundled DuckDB version;
      otherwise guard the ranges with CASE).
- [ ] **2.3 Integer `/`.** v1 does integer division for int/int (`7/2` = 3,
      `-7/2` = -3, truncation). Try `SET integer_division = true` in
      `newColumnv2Macros` (next to `SET TimeZone`); `divide()` casts to DOUBLE
      so it is unaffected. Verify DuckDB truncates (not floors) negatives; if it
      floors, rewrite int/int `/` at translation time instead.
- [ ] **2.4 IFEL on a non-boolean condition.** Replace
      `CAST(c AS BOOLEAN)` with the existing `lmnfn_truthy(c)` macro, which
      already implements v1's "anything non-nil and non-false is true".
      Confirm against v1 for `''`, `0`, `'0'`, `'false'`.
- [ ] **2.5 `abs` of an int returns DOUBLE.** Make it type-directed at
      translation time like median: bare int/long column → `abs(x)`, otherwise
      `abs(try_cast(x AS DOUBLE))`.
- [ ] **2.6 `x && null`.** Audit says v1 → null, v2 → false, while
      `rewriteBoolOperands`' comment says v1 treats a null *column* operand as
      false. Pin v1's exact truth table (null on left, right, literal NULL vs
      null column) with a differential test first, then adjust
      `rewriteBoolOperands`.
- [ ] **2.7 Double-quoted strings.** qlbridge treats `"..."` as a string literal
      (`CONCAT(`a`,"_",`b`)`). In `translateNewColumnStatement` only (user
      text — the operator's own select list is quoted separately via
      `quotedNewColumnList`), treat `"..."` as a literal: add a mode flag to
      `extractSQLLiterals` that converts `"x"` → `'x'` (escaping `'`).
      Filter/GroupBy keep the current behaviour.
- [ ] **2.8 Missing qlbridge builtins** — add macros to
      `newColumnMacroBodies`: `tolower` → `lower`, `toupper` → `upper`,
      `toint` → `try_cast(... AS BIGINT)`, `tostring` → `lmnfn_text`,
      `len` → byte length (same body as `length`). Grep saved configs /
      the consuming app for other qlbridge builtins in use before deciding the
      final list.
- [ ] **2.9 Lowercase `as`.** Output-name detection only matches `` AS ` ``
      (both versions). Make `findSelectedColumnName` / `getSelectedStatement`
      (`newColumn_helpers.go`) case-insensitive so the duplicate-name check runs.
- [ ] **2.10 Batching consecutive NewColumn steps** (performance). In
      `Transformv2`, collect consecutive NewColumn steps (like v1's
      `CollectNewColumnBatch`) and run them in one DuckDB query: each step's
      statement can reference columns created by earlier steps, so chain them as
      CTEs (`WITH s1 AS (SELECT *, <stmt1> FROM ext), s2 AS (SELECT *, <stmt2>
      FROM s1) ...`). Aggregate / group-by statements end the batch. Needs
      `buildQuery` to take the source relation name instead of hard-coding
      `defaultTableName`. Test: result equality with unbatched execution + a
      counter proving one DuckDB instance per batch.
- [ ] **Tests** for every item above, plus mixed aggregate/row expression
      (`DIVIDE(`q`, SUMX(`q`))`) — currently fails in both; decide whether to
      support (scalar subquery for the agg part) or reject with a clear error.

---

## Phase 3 — Memory ownership

Today everything uses `memory.DefaultAllocator` (GC-backed), so nothing actually
leaks, but the Release contract is inconsistent and would leak under a C or
checked allocator. Goal: one documented rule, enforced by tests.

- [ ] **3.1 Write the contract** on `types.TransformationOperatorv2`
      (`types/types.go:567`) and `Transformv2`:
      *An operator never takes ownership of `dataset` or `otherSets`. It always
      returns a dataset the caller owns and must `Release()`. If it returns its
      input unchanged it must `Retain()` it first.*
- [ ] **3.2 Fix the aliasing returns** to `Retain()` before returning the input:
      `processTransformationv2` empty-rows path, `Transformv2` empty path,
      `lookup.go:344,471`, `sort.go:84,110`, GroupBy/NewColumn empty-dataset
      returns.
- [ ] **3.3 Release intermediates in `Transformv2`**: after each step, release
      the previous step's output (never the caller's original input). Same in the
      NewColumn batch path.
- [ ] **3.4 Fix the known leaks:**
  - `lookup.go:497` — tables produced by `TargetDatasetFilters` (and each
    intermediate when there are several filters).
  - `mappedValue.go:51-56` — converted `tds` stored in the caller's `otherSets`
    under a random key: use a local copy of the map instead of mutating the
    caller's, and release `tds` when done.
  - `mappedValue.go:93-106` — lookup result not released after `RenameColumn`.
  - `removeColumn.go` / `renameColumn.go` loops — each iteration's table is
    dropped without release. Better: add `DataSetv2.RemoveColumns(names)` /
    `RenameColumns(map)` that build the new schema in **one pass**.
- [ ] **3.5 RenameColumn in one pass** (correctness, falls out of 3.4): apply the
      whole map at once so swaps (`a→b, b→a`) work and chains are deterministic
      (no Go map-order dependence). Validate: target names unique and not
      clashing with untouched columns.
- [ ] **3.6 Decide strictness (recommend: match v1 — ignore missing columns):**
      RemoveColumn / RenameColumn error on a missing column; v1 ignores it. Saved
      pipelines that remove a column which an upstream change already dropped
      would start failing.
- [ ] **3.7 Make the allocator injectable** so tests can use
      `memory.NewCheckedAllocator`: a package-level allocator (e.g.
      `types.Allocator`, default `memory.DefaultAllocator`) used by every
      builder in `operatorv2/`, `types/`, `conversion/` (currently ~12 hard-coded
      `memory.DefaultAllocator` uses).
- [ ] **3.8 Leak tests**: for every operator and for multi-step `Transformv2`
      pipelines, run with a checked allocator, release input + output, and
      `AssertSize(t, 0)`. Replace the `Chunks()`-based probe in
      `leakprobe_test.go`.

---

## Phase 4 — SQL function injection for v2

v1: `InjectSQLFunction(key, expr.CustomFunc)` registers a qlbridge function.
v2: commented out (`transformerv2.go:96-100`). Worse, v1's hook still feeds
`lmnqlbridge.GetOperators()`, which v2's `hasAggCall`
(`newColumn_helpers.go:41`) reads, so an injected v1 aggregate gets routed to
v2's aggregate path and then fails in DuckDB.

duckdb-go v2.10506.0 supports Go **scalar** UDFs (`duckdb.RegisterScalarUDF`,
needs a `*sql.Conn`) but has **no Go aggregate UDF API**. So:

- [ ] **4.1 API** in `transformerv2.go` (backed by a registry in `operatorv2`):
      ```go
      // SQL macro: works for scalar and aggregate functions.
      InjectSQLMacrov2(name string, params []string, body string, isAgg bool) error
      // Go scalar function.
      InjectScalarFunctionv2(name string, f duckdb.ScalarFunc) error
      ```
      Registry: map guarded by `sync.RWMutex`; reject names that collide with
      builtin lmnqlbridge names, `lmnfn_` prefix, or existing entries.
- [ ] **4.2 Register per query** in `executeSQLQueryDuckWith`, after
      `duckCompatMacros`/`extraMacros`. Scalar UDFs need a `*sql.Conn`: switch
      from `connector.Connect` to `sql.OpenDB(connector)` + `db.Conn(ctx)`,
      register UDFs on it, then get the `driver.Conn` for
      `duckdb.NewArrowFromConn` via `conn.Raw(...)`. Verify the Arrow handle
      remains valid outside the `Raw` callback; if not, run the whole query
      inside it.
- [ ] **4.3 NewColumn integration**: `hasAggCall` must consult the v2 registry
      (`isAgg`) instead of `lmnqlbridge.GetOperators()`.
      `rewriteNewColumnFuncNames` leaves unknown names alone, so injected
      functions pass through to DuckDB untouched — add a test that confirms it.
- [ ] **4.3b Aggregate / GroupBy methods**: in v1 any injected aggregate
      function is a valid `method` (v1 looks methods up in the qlbridge
      registry). v2 Aggregate now has a fixed method list (`aggregateExpr`) and
      GroupBy still checks the qlbridge registry
      (`buildLiminaAggSelectStatement`). Both must accept registered v2
      aggregate macros, and then the qlbridge lookup can go.
- [ ] **4.4 Migration for existing consumers**: find which functions the
      consuming application injects today via `InjectSQLFunction`, and port each
      to a macro or Go scalar UDF. Aggregates must become macros.
- [ ] **4.5 Tests**: injected scalar macro, injected aggregate macro (both in
      plain NewColumn and with GroupBy), Go scalar UDF, name-collision errors,
      concurrent use while registering.
- [ ] Once done, drop the last qlbridge dependency from `operatorv2`.

---

## Phase 5 — Backlog (other audit findings, not yet scheduled)

Conversion / infrastructure:
- [ ] `conversion/conversionv2.go:436` — `row[ci]` with no length check; short
      CSV rows panic (v1 guards with `len(row) > ci`).
- [ ] `operatorv2/duckdb.go:584` — `int32(v)` with no overflow check; return an
      error or fall back to Int64 when the value doesn't fit.
- [ ] `conversion/conversionv2.go:345` — `MigrateToV2` routes LongType through
      float64; precision lost above 2^53. Use the int64 value directly.
- [ ] `conversion.FiltrifyType` (`conversionv2.go:17,43`) — map keyed by type
      pointer; switch on `dt.ID()` (+ unit) so non-singleton types resolve.
- [ ] Duplicate CSV header names collapse in `typedHeaders` but stay duplicated
      in the Arrow schema — reject or de-duplicate.
- [ ] `Transformv2` panics on a nil dataset / nil `.Table` — return an error.
- [ ] v2 → v1 converter / `ToRawData` equivalent, if consumers need it.
- [ ] v2 equivalents of `dataset/exported_data_set_utils.go` and
      `filter/exported_filter_utils.go`, if the consuming app uses them.
- [ ] Row `Key` is not carried in v2; confirm no consumer depends on it.

Operators:
- [ ] Lookup `appendArrayValue` (`lookup.go:75-141`) — support float32, decimal,
      list etc., or convert unsupported types to text.
- [ ] JSON — timestamps rendered in UTC vs v1's original offset; decide and
      document. Object cells copied verbatim vs re-marshalled.
- [ ] ChangeColumnType — invalid source/target type (Object) is fatal in v2,
      v1 wrote nulls; "noop" conversion entries that can never work (Int→Time,
      Bool→Date, Time→Int, …) — implement or remove from the map.
- [ ] CumulativeSum / MappedValue / RemoveColumn — stricter errors than v1
      (missing column, name already exists): decide together with 3.6.

Hygiene:
- [ ] `lmnqlbridge/operator/median.go:141` — discarded `fmt.Errorf` (v1 bug).
- [ ] `go vet` unkeyed `DataSetv2{...}` literals and unreachable returns.

---

## Log

Record decisions and finished work here (date — what — where).

- 2026-12-11 — Plan written from the v1/v2 operator audit. Objectify dropped from v2 scope.
- 2026-12-11 — User decision: operators must stay v1 compatible (results, types, config).
- 2026-12-11 — Phase 1 done: Filter and Aggregate on DuckDB, differential tests vs v1, qlbridge path test-only. Open: mincol/maxcol, GroupBy-on-text.
