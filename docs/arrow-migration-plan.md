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
- **Remaining NewColumn differences** listed at the end of Phase 2 — confirm
  they are acceptable.
- Big-data tests (`TestBigData*`) were skipped: the external fixture could not
  be downloaded in this environment. Run `make testbigdata` where it can.

## Phase 2 — NewColumn issues ✅ (2026-12-11)

Pinned by `operatorv2/newColumnv2_compat_test.go` (~150 statements, v1 vs v2,
values **and** result-column type) on top of the existing parity sweep.

- [x] **2.1 Column names that read like calls** (`First (EUR)`,
      `Date (Settle)`, `left (cm)`): after literal extraction every quoted
      identifier becomes a placeholder (`"\x00I<n>\x00"`) for the duration of
      the rewrites (`hideIdentifiers` / `restoreIdentifiers`); type lookups go
      through placeholder entries in the type map.
- [x] **2.2 Unreadable value → null, not a failed step.** Arithmetic functions
      (plus/minus/multiply/divide/abs/round/floorx/minx/maxx) read **numbers
      only** via `lmnfn_num` — v1 does not parse text, `PLUS('0', 1)` is null;
      todate/totime/left/right/split use `try_cast`; date/time/datetimeutc are
      wrapped in `try()`. `TIME()` reads non-numbers/nulls as 0 (v1);
      `DATETIMEUTC` normalises out-of-range parts like Go's `time.Date`;
      `MINX`/`MAXX` return null if either side is null (DuckDB's least/greatest
      skip nulls).
- [x] **2.3 Integer `/`**: `SET integer_division = true` for NewColumn queries
      (truncates toward zero like Go). `weighted_average` uses `divide()` so it
      keeps v1's ±Inf for zero total weight; NaN results become null
      (`lmnfn_result`).
- [x] **2.4 IFEL**: else-branch only for null or boolean false (v1); `0`, `'0'`,
      `''`, `'false'` take the then-branch.
- [x] **2.5 ABS** over an int column stays int (`rewriteAbs` → `lmnfn_abs_int`).
- [x] **2.6 Booleans/comparisons**: `=` / `!=` between simple operands get
      qlbridge's null semantics (`IS NOT DISTINCT FROM`, `!=` null → true) via
      `rewriteNullSafeEquality`. Documented remaining differences (pinned in
      `TestNewColumnV2CompatCorrections`): AND/OR directly over a text/number
      column or over two null booleans (v1 null), `` `n` + 1 > 0 `` over null
      (v1 false, v2 null).
- [x] **2.7 Double-quoted strings** are string literals in NewColumn
      (`doubleQuotedToLiterals`).
- [x] **2.8 qlbridge builtins**: tolower, string.lowercase/uppercase/titlecase,
      strip/string.strip, tostring, toint, tonumber, tobool, len, hasprefix,
      hassuffix, contains, string.index, string.substr, join, oneof, any,
      exists, sqrt, yy, mm, yymm, monthofyear, dayofweek, hourofday, strftime,
      extract, seconds, eq/ne/gt/ge/lt/le, hash.md5/sha1/sha256,
      encoding.b64encode/b64decode — each verified against v1. Not supported
      (fail as unknown function): url/email/useragent family, map/json ones,
      hourofweek, todatein, totimestamp, unixtrunc; count/avg/sum (broken in v1
      too).
- [x] **2.9 Aliases**: ` as ` / ` As ` recognised (was upper-case only, so
      `SUMX(x) as t` came out as `__nc_agg`). Unaliased statements get v1's
      qlbridge-derived name (`SUMX(\`n\`)` → `sumx_n`, via `rel.ParseSql`)
      instead of `lmnfn_result(...)`. A name clashing with an existing column
      now errors in every spelling (v1 silently overwrote). `hasAggCall` ignores
      quoted parts, so a column named `sumx(n)` is not an aggregate.
- [ ] **2.10 Batching**: removed (user decision, 2026-12-11) — `Transformv2`
      runs every NewColumn step on its own.
- [x] Also aligned with v1 (directive "v1 compatible"): sumx/average with
      nothing to add up = 0 in NewColumn **and GroupBy** (was null);
      `median_int` overflow fixed in NewColumn.
- [x] Mixed aggregate/row statement (`DIVIDE(\`q\`, SUMX(\`q\`))`): fails in
      both — left as is.

Remaining documented NewColumn differences (all where v1's output is lossy or
meaningless): float `/ 0` → null (v1 ±Inf; telling it from int/0 needs an
operand parser), tostring(timestamp) → timestamp text (v1 `%g` epoch-ms),
concat over a timestamp keeps it (v1 drops it), mincol/maxcol (see Decisions).

## Phase 3 — Memory ownership ✅ (2026-12-11)

Checked with `memory.CheckedAllocator` (every byte accounted for) and with
arrow's `assert` build tag (`go test -tags=duckdb_arrow,assert ./...` panics
on a refcount going below zero) — both clean over the whole suite.

- [x] **3.1 Contract** written on `types.DataSetv2` and `Transformv2`: an
      operator never takes ownership of `dataset` / `otherSets` and always
      returns a reference the caller owns. New helper `DataSetv2.Share()`
      (Retain + return) for handing back the input unchanged.
- [x] **3.2 Aliasing returns fixed** (input returned without a reference, so
      caller releasing input + output double-released): `processTransformationv2`
      and `Transformv2` empty paths, Sort (no rows / no sortable key), GroupBy
      empty, Lookup (`mergeSets` empty right side, empty target/left),
      MappedValue empty.
- [x] **3.3 `Transformv2`** releases each step's output once the next step has
      run (at most two tables alive); nil dataset is now an error, not a panic.
- [x] **3.4 Leaks fixed** (all confirmed by the checked allocator first):
  - RemoveColumn / RenameColumn: every per-column intermediate table.
  - Lookup: tables produced by `TargetDatasetFilters`.
  - MappedValue: embedded map table never released; lookup result not
    released after the rename; caller's `otherSets` map was mutated (and a nil
    map panicked) — now a local copy.
  - Sort: arrow-go v18.8.0 bug — `kernels.SortIndices` never frees its scratch
    buffers. Sort now runs SortIndices on the Go allocator (garbage, GC'd) and
    `Take` on `types.Allocator`, instead of `compute.SortTable`, which also
    ignored the library allocator entirely.
- [x] **3.5 / 3.6 RemoveColumn and RenameColumn match v1** (user decision):
      one pass over the columns (`rebuildColumns`, sharing column data).
      Missing or repeated names are ignored; renames all read the original
      names, so swaps and chains work and no longer depend on Go map order; a
      rename onto a kept column's name leaves two columns of that name, as v1.
      Pinned by `operatorv2/columnshape_test.go` (v1 vs v2, names, order and
      values). The strict `DataSetv2.RemoveColumn` / `RenameColumn` methods are
      unchanged - other operators rely on their errors.
- [x] **3.7 Injectable allocator**: `types.Allocator` (default
      `memory.DefaultAllocator`) used by every builder in `types/`,
      `conversion/`, `operatorv2/` and by Sort's Take.
- [x] **3.8 Leak tests**: `operatorv2/memleak_test.go` — every operator incl.
      error paths and empty input, plus a check that releasing the output never
      releases the input; `transformerv2_memleak_test.go` — whole pipelines
      (12 steps, group-by, no steps, empty dataset, failing step). Verified the
      pipeline test fails if `Transformv2` stops releasing intermediates.
      `leakprobe_test.go` kept (still valid, narrower).

Not leaks, by design: DuckDB's own memory lives in C, per query, and is freed
by the deferred connector/connection/view/reader closes in
`executeSQLQueryDuckWith`; results are copied into `types.Allocator` builders.

## Phase 4 — SQL function injection for v2 ✅ (2026-12-11)

**Mechanism: DuckDB's official scalar UDF API** — duckdb-go's
`RegisterScalarUDF` (the Go binding of the C API's
`duckdb_create_scalar_function`; duckdb-go is the DuckDB org's official Go
client). SQL macros remain the official route for SQL-expressible functions
(used for the lmnqlbridge/qlbridge vocabulary); a Go UDF is needed for
functions that call Go code, like PLUSBUSDAYS (calendar manager).

- [x] **API**: `filtrify.InjectSQLFunctionv2(name, operatorv2.SQLFunction)`
      (also `operatorv2.RegisterSQLFunction` / `UnregisterSQLFunction`).
      `SQLFunction{Args []CellDataType, Result CellDataType, Fn func([]any) (any, error), CallOnNull bool}`;
      `types.NilType` argument = DuckDB `ANY` (e.g. date *or* timestamp).
      Args arrive as plain Go values (int32/int64/float64/bool/string/time.Time;
      decimals/HUGEINT/narrow ints normalised); return nil for null; an error
      fails the statement. Default null handling = null in → null out (what a
      v1 function returning "not ok" amounts to).
- [x] **Registration**: global registry (RWMutex), names case-insensitive.
      Rejected at registration: lmnqlbridge/qlbridge names, `lmnfn_` prefix,
      DuckDB built-ins, invalid names, nil Fn, NilType result — checked on a
      scratch DuckDB connection so errors surface at start-up, not per query.
- [x] **Execution**: `executeSQLQueryDuckWith` now opens
      `sql.OpenDB(connector)` + one `*sql.Conn` (UDFs are per connection and
      duckdb-go registers them on a `*sql.Conn`), registers the functions for
      NewColumn queries (`withSQLFunctions`), and runs the Arrow query inside
      `conn.Raw`. Marked volatile so DuckDB never folds a call ahead of time.
- [x] **Tests**: `operatorv2/sqlfunctions_test.go` — PLUSBUSDAYS ported both as
      the v1 qlbridge function and as a v2 SQLFunction over the same fake
      calendar, 11 statements compared v1 vs v2 (values + type), date column,
      null/CallOnNull/nil result/error/arity/unregister/re-register, name
      rejections, concurrency with registration racing queries (`-race` clean).
      `transformerv2_sqlfunction_test.go` — through `Transformv2`.
- [ ] **Not covered**: aggregate UDFs (duckdb-go has no Go aggregate API; v1
      services inject none). Injected functions are NewColumn-only, as in
      practice in v1 (Filter/GroupBy builders never call user functions).

### Port for the services (importmanager / exportmanager)

Replace `filtrify.InjectSQLFunction("plusbusdays", &PlusBusdays{})` with (or
add next to it, while v1 is still in use):

```go
filtrify.InjectSQLFunctionv2("plusbusdays", operatorv2.SQLFunction{
	// date or timestamp column (or text), any number, calendar id or name
	Args:   []types.CellDataType{types.NilType, types.NilType, types.StringType},
	Result: types.TimestampType,
	Fn: func(args []any) (any, error) {
		if calendarManager == nil {
			return nil, nil
		}
		var start time.Time
		switch v := args[0].(type) {
		case time.Time:
			start = v
		case string:
			t, err := dateparse.ParseAny(v)
			if err != nil {
				return nil, nil
			}
			start = t
		default:
			return nil, nil
		}
		var days int
		switch v := args[1].(type) {
		case int32:
			days = int(v)
		case int64:
			days = int(v)
		case float64:
			days = int(v)
		default:
			return nil, nil
		}
		ctx := context.Background()
		cal, err := calendarManager.GetCalendar(ctx, args[2].(string))
		if err != nil {
			if cal, err = calendarManager.GetCalendarByName(ctx, args[2].(string)); err != nil {
				return nil, nil
			}
		}
		if days < 0 {
			t, err := cal.GetPreviousBusinessDate(ctx, start, -days)
			if err != nil {
				return nil, nil
			}
			return t, nil
		}
		t, err := cal.GetFollowingBusinessDate(ctx, start, days)
		if err != nil {
			return nil, nil
		}
		return t, nil
	},
})
```

Note: `InjectSQLFunctionv2` returns an error (unlike v1) — check it at
start-up; it must run in `main` after `SetCalendarManager`, or keep the
`init()` (the closure reads `calendarManager` at call time).

## Test parity (2026-12-11)

Every v1 test (105: root `transformer_*_test.go`, `conversion_test.go`,
`conversion/conversion_test.go`) has a v2 counterpart, except the 4 Objectify
tests (Objectify is out of v2 scope). Checked mechanically: each v1 body was
diffed against its port after normalising the v1→v2 API differences
(`Transform`→`Transformv2`, `operator.`→`operatorv2.`, `rowsOf`, `NumRows`).
~40 ports are identical, the rest differ only mechanically or where the data
model forces it (no row keys; Time64 has no date; Date32 no clock - see
`v2WantOverrides`).

- The 10 `*WithRowKey` ports were `t.Skip`; each v1 RowKey test is its base
  test plus key bookkeeping, so the ports now run the base v2 test. (Phase 6:
  they now run the v1 scenario with keys and compare every key to v1.)
- `TestDateConversion2v2` checked only row 0; now every row, as v1.
- Big-data tests (v1 and v2) never ran: a failed download left a 0-byte
  `/tmp/salesrecords.zip` that was then trusted forever (fixed: atomic download,
  bad cached zip refetched), and the fixture host answers **406 to Go's HTTP
  client** - so from Go it can never download. With the fixture downloaded
  manually (`curl -L -o /tmp/salesrecords.zip <url>`), all 8 big-data tests
  pass (100,000 rows; v2 is 2-7x faster than v1 per operation). The zip is now
  vendored as `testdata/salesrecords.zip` (3.6 MB); `GetBigSalesData` extracts
  it into `t.TempDir()`, a missing fixture fails instead of skipping, and the
  download helpers are gone. Big-data tests run with `make testbigdata` /
  `make testall` (not under `-short`).

## Phase 6 — Row keys in v2 ✅ (2026-12-11)

### What consumers need (monorepo survey, 2026-12-11)

Only one consumer reads keys after Transform: exportmanager's
`OnExportCompleted` write-back ("mark as sent"), and only when
`UpdateReportingStatuses` is on.
- `TransactionsDataService` sets `Key = "<tx id>"` and parses it back with
  `strconv.ParseInt`. A nil key is logged and skipped.
- `CapitalActivityDataService` sets `Key = "<PARENT_TYPE>:<id>"`. A nil key is
  skipped silently.
- `CashAccountsDataService` sets keys but never reads them.
- Keys travel `Transform` → `mapToFinalOutput` (`newRow.Key = row.Key`) →
  `models.DataSet.RowKeys` (JSON in DB, restored by position) → finalize.
- No consumer expects a key on an aggregated row, and none relies on key
  uniqueness. Keys never reach the proto or the UI.
- importmanager, recon2, reporting and `libs/go` do not use keys.
- Nobody calls the v2 API yet.

So the v2 contract to reproduce is: **a nullable string per row that survives
the pipeline wherever the output row descends from exactly one input row.**

### v1 behaviour per operator (the target)

| Operator | Key in v1 |
|---|---|
| Filter, NewColumn (row statements, and plain aggregates without GroupBy) | kept, via the hidden `reserved_limina_row_key` column |
| Sort, RemoveColumn, RenameColumn, ChangeColumnType, CumulativeSum, JSON | kept (row copied) |
| Lookup, MappedValue | left row's key; right side's keys ignored |
| NewColumn with `GroupBy` | nil (rows come from the SQL result) |
| Aggregate | nil |
| GroupBy | nil on **every** row, detail rows included (`mergeDatasets` rebuilds rows without `Key`) |

### Design (implemented): a reserved key column inside the Arrow table

The key is an ordinary nullable `utf8` column named `reserved_limina_row_key`
(v1's name, `types.RowKeyColumnName`), kept as the **last** column. It is
never user data, but it moves with its row.

Why a column rather than a side array on `DataSetv2`: Filter's query and
Sort's `Take` carry it for free, it is v1's own mechanism, and `Share()` /
Release and Parquet work unchanged.

- [x] **API** (`types/rowkeys.go`):
  - `WithRowKeys([]*string)`: appends the key column, or replaces an existing
    one. It errors on a length mismatch.
  - `RowKeys()`: nil when the dataset has no keys.
  - `HasRowKeys()` and `WithoutRowKeys()`.
  - `WithRowKeysOf(src)`: carries `src`'s key column over, row for row.
  - `AddColumns` / `AddConstantColumn` insert in front of the key column and
    reject the reserved name.
- [x] **Parquet** (user decision): `SerializeToParquet` writes the key column
  like any other. `NewDataSetFromParquet` reads it back, and since the name is
  reserved it is treated as row keys again.
- [x] **`conversion.MigrateToV2`** carries `DataRow.Key` (no key column if no
  row has a key).
- [x] **Operators** (`operatorv2/rowkeys.go`):
  - Most operators run on the input *without* the key column, through
    `keepRowKeys` (key column put back, row for row) or `dropRowKeys`. So no
    configuration can name the key column, and no operator code had to learn
    about it.
  - Both helpers reject an output column under the reserved name (rename onto
    it, an alias, a new column name).
  - Filter selects the key column after the user columns, and the where clause
    cannot name it. Sort ignores it as a sort column and `Take` moves it.
  - `schemaHeadersAndTypeMap` skips it.

| Operator | Row keys |
|---|---|
| Filter, Sort | carried natively |
| NewColumn (no GroupBy), RemoveColumn, RenameColumn, ChangeColumnType, CumulativeSum, JSON | `keepRowKeys` |
| Lookup, MappedValue | `keepRowKeys` (left keys); `otherSets` stripped of keys (`withoutRowKeysAll`) |
| NewColumn with GroupBy, Aggregate, GroupBy | `dropRowKeys`: no key column. GroupBy drops keys on detail rows too, matching v1 (user decision K1) |
| injected operators | get the dataset as it is (documented on `Transformv2`) |

Naming the key column in a configuration is the same as naming a column that
does not exist. Each operator then does what it does for any unknown column:
- **Errors:** Filter, NewColumn, GroupBy, Aggregate, CumulativeSum,
  MappedValue, Lookup.
- **Ignores the name:** Sort, RemoveColumn, RenameColumn, ChangeColumnType,
  and JSON fields.

- [x] **Tests** (`transformerv2_rowkey_test.go`):
  - `TestRowKeysMatchV1`: every operator, plus a 12-step pipeline and pipeline
    → Aggregate / GroupBy → Filter, through v1 and v2 with the same keys
    (every 5th nil, keyed right-hand sets). Keys are compared row by row, and
    the v2 user data must equal the same run without keys.
  - The 10 `*v2WithRowKey` ports run v1's scenario through the same check.
  - `TestRowKeysAreNotUserData`: each way of naming the key column in a
    configuration.
  - `TestLookupDropsRightRowKeys`.
  - `TestRowKeysAPI`: API, Parquet round trip, MigrateToV2.
  - `TestRowKeysStayWithTheirRows`: 50k rows; each key is still next to its
    own row after Filter, NewColumn, Sort, CumulativeSum and a chain.
  - `TestTransformv2RowKeysDoNotLeak`: checked allocator, verified to fail
    when a Release is removed.
  - `rowsOf` maps the key column to `DataRow.Key`.
  - Clean under `-tags=duckdb_arrow,assert` and `-race`.

Found on the way (not key-related, fixed afterwards, see Phase 5): NewColumn
with a `groupby` returned its groups in a different order on every run.

### Consumer port note (exportmanager, when it moves to v2)

The data services build the v2 set and then call `ds.WithRowKeys(keys)`.
`mapToFinalOutput` must carry the key column when it re-maps columns.
`NewDataSetFromTypedData` reads `RowKeys()`. The write-back code is unchanged.

## Phase 5 — Backlog (other audit findings, not yet scheduled)

Conversion / infrastructure:
- [x] `conversion/conversionv2.go:436` — `row[ci]` with no length check; short
      CSV rows panic (v1 guards with `len(row) > ci`). Fixed: a missing cell is
      a null. Also fixed: duplicate header names shared one column type (the
      type was looked up by name), so each column now takes its own type by
      index; and the day-bigger-than-12 loop of `checkIfTimestamp` (shared with
      v1) indexed short rows unguarded. Differential test against v1:
      `TestConvertToTypedDatav2MatchesV1`.
- [ ] `operatorv2/duckdb.go:584` — `int32(v)` with no overflow check; return an
      error or fall back to Int64 when the value doesn't fit.
- [x] `conversion/conversionv2.go:345` — `MigrateToV2` routes LongType through
      float64; precision lost above 2^53. Fixed: Int64 columns take
      `LongValue` / `IntValue` directly (`TestMigrateToV2KeepsLongPrecision`).
- [x] `conversion.FiltrifyType` (`conversionv2.go:17,43`) — map keyed by type
      pointer; switch on `dt.ID()` (+ unit) so non-singleton types resolve.
      Fixed: a switch on the ID; Timestamp any unit, Time64 microseconds only,
      as before (`TestFiltrifyTypeMatchesEqualTypes`).
- [x] Duplicate CSV header names collapse in `typedHeaders` but stay duplicated
      in the Arrow schema — fixed with the short-row fix: both columns are
      kept, each with its own type, as v1 does.
- [ ] `Transformv2` panics on a nil dataset / nil `.Table` — return an error.
- [ ] v2 → v1 converter / `ToRawData` equivalent, if consumers need it.
- [ ] v2 equivalents of `dataset/exported_data_set_utils.go` and
      `filter/exported_filter_utils.go`, if the consuming app uses them.
- [x] Row `Key` is not carried in v2 → done in Phase 6.

Operators:
- [x] NewColumn with `groupby`: groups came back in random order on every run
      (DuckDB GROUP BY without ORDER BY). Now ordered by first row, like
      Aggregate/GroupBy (`TestNewColumnGroupByOrder`). v1's order is random
      too (Go map), so this is a deviation only in being deterministic.
- [x] A user column called `rowid` (any case) took the place of DuckDB's
      rowid, so Aggregate/GroupBy/NewColumn `first`/`last`, GroupBy's detail
      row order and group order followed that column's values instead of table
      order. Every DuckDB query now gets an explicit position column
      (`duckRowPositionColumn`, appended to the Arrow input and never returned
      in a result) and all builders use it (`TestRowidColumnKeepsTableOrder`).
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

- 2026-12-11 — Merged `feature/cdev-13177-lookup-reject-ambiguous` (which contains master's `c53a59f` date parsing) into arrow_migration, no conflicts. Ported to v2: ChangeColumnType's token-based Java layout conversion with one-or-two-digit parsing; Lookup `rejectAmbiguousMatches` (ambiguous rows unmatched, `__lookup_error.<left cols>` String column, v1's message), parity cases in `TestLookupV2MatchesV1`; the unknown-selected-column case is back in the parity set because v1 no longer panics. FiltrifyType switches on the type ID; MigrateToV2 keeps int64 precision.

- 2026-12-11 — ConvertToTypedDatav2: short rows give nulls, duplicate header names keep their own types (by index); checkIfTimestamp no longer panics on short rows (v1 too). conversion/conversionv2_test.go.

- 2026-12-11 — NewColumn group-by groups ordered by first row; `rowid` user column no longer breaks table order (explicit position column in every DuckDB query).

- 2026-12-11 — Phase 6 done: row keys as reserved last column; keepRowKeys/dropRowKeys wrappers; GroupBy drops keys like v1 (user decision); keys kept in Parquet (user decision); MigrateToV2 carries keys.

- 2026-12-11 — Phase 6 planned: row keys as a hidden reserved column in the Arrow table; monorepo survey says only exportmanager's mark-as-sent write-back reads keys. Open: K1 (GroupBy detail-row keys), K2 (keys in parquet).

- 2026-12-11 — Plan written from the v1/v2 operator audit. Objectify dropped from v2 scope.
- 2026-12-11 — User decision: operators must stay v1 compatible (results, types, config).
- 2026-12-11 — Phase 4 done: Go scalar UDF injection via duckdb-go RegisterScalarUDF (filtrify.InjectSQLFunctionv2); PLUSBUSDAYS port verified against v1.
- 2026-12-11 — Phase 3 done: types.Allocator, ownership contract + Share(), leaks fixed in Remove/Rename/Lookup/MappedValue/Sort (arrow-go sort scratch-buffer bug worked around), Transformv2 releases intermediates; checked-allocator tests. Remove/Rename now match v1 (missing ignored, single-pass rename).
- 2026-12-11 — Phase 2 done: NewColumn v1 compatibility (identifiers, null-on-bad-value, integer division, IFEL, "strings", qlbridge builtins, aliases/naming). Batching removed by user. GroupBy sumx/average of all-null now 0 like v1.
- 2026-12-11 — Phase 1 done: Filter and Aggregate on DuckDB, differential tests vs v1, qlbridge path test-only. Open: mincol/maxcol, GroupBy-on-text.
