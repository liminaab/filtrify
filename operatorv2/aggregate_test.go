//go:build duckdb_arrow

package operatorv2

import (
	"encoding/json"
	"sort"
	"strings"
	"testing"

	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/operator"
	"github.com/liminaab/filtrify/types"
)

// These tests pin the v2 aggregate operator to the v1 one: every case runs both
// implementations over the same raw data and the same configuration JSON, then
// compares the results - values and column types.
//
// As with group-by, the order v1 emits groups in is not compared, because v1
// does not decide it (it is qlbridge's hash map iteration order, which differs
// between runs); the rows are compared as a multiset and v2's order is pinned
// separately by TestAggregateRowOrder.

// aggregateTestData has a null and a repeated group key, nulls in every measure,
// negative integers (so an even-count median has to truncate toward zero) and a
// date column (made one by filterTestDatasets).
var aggregateTestData = [][]string{
	{"name", "g", "g2", "qty", "big", "val", "flag", "ts", "day", "tod"},
	{"r0", "a", "x", "1", "5000000000", "1.5", "true", "2021-01-02T10:00:00Z", "2021-01-02T00:00:00Z", "10:30:00"},
	{"r1", "a", "y", "", "6000000000", "2.5", "false", "2021-01-03T10:00:00Z", "2021-01-03T00:00:00Z", "11:00:00"},
	{"r2", "a", "x", "3", "", "", "true", "", "", ""},
	{"r3", "b", "x", "-7", "7000000000", "4.5", "", "2021-01-05T10:00:00Z", "2021-01-05T00:00:00Z", "12:00:00"},
	{"r4", "b", "y", "-4", "8000000000", "-5.5", "false", "2021-01-06T10:00:00Z", "2021-01-06T00:00:00Z", "13:00:00"},
	{"r5", "", "x", "5", "9000000000", "5.5", "true", "2021-01-07T10:00:00Z", "2021-01-07T00:00:00Z", "14:00:00"},
	{"r6", "c", "x", "", "", "", "", "", "", ""},
	{"r7", "a", "y", "8", "1", "0", "false", "2021-01-08T10:00:00Z", "2021-01-08T00:00:00Z", "15:00:00"},
	// weights that cancel out: a weighted average divides by zero
	{"r8", "d", "x", "2", "-3", "1", "true", "2021-01-09T10:00:00Z", "2021-01-09T00:00:00Z", "16:00:00"},
	{"r9", "d", "x", "-2", "3", "-1", "true", "2021-01-10T10:00:00Z", "2021-01-10T00:00:00Z", "17:00:00"},
}

// aggregateMethodsInParity is every method v1 computes correctly. mincol and
// maxcol are corrected in v2 - see TestAggregateMinMaxColAreCorrected.
var aggregateMethodsInParity = []string{"sumx", "average", "median", "first", "last", "lmnagg"}

var aggregateTestColumns = []string{"name", "qty", "big", "val", "flag", "ts", "day", "tod"}

func runAggregateBoth(t *testing.T, data [][]string, config string) (*types.DataSet, *types.DataSetv2, error, error) {
	t.Helper()
	v1In, v2In := filterTestDatasets(t, data)
	t.Cleanup(v2In.Release)

	outV1, errV1 := (&operator.AggregateOperator{}).Transform(v1In, config, nil)
	outV2, errV2 := (&AggregateOperator{}).Transform(v2In, config, nil)
	if outV2 != nil {
		t.Cleanup(outV2.Release)
	}
	return outV1, outV2, errV1, errV2
}

// v1ColumnTypes reads each v1 output column's type off its first non-null cell;
// a column with nothing but nulls has no type v1 commits to and is left out.
func v1ColumnTypes(ds *types.DataSet) map[string]types.CellDataType {
	out := make(map[string]types.CellDataType)
	for _, r := range ds.Rows {
		for _, c := range r.Columns {
			if c.CellValue == nil || c.CellValue.DataType == types.NilType {
				continue
			}
			if _, seen := out[c.ColumnName]; !seen {
				out[c.ColumnName] = c.CellValue.DataType
			}
		}
	}
	return out
}

// aggregateTypesAgree allows the one type difference v2 makes on purpose: v1's
// qlbridge result conversion widens every IntType column to LongType, where v2
// keeps the input's IntType (see TransformTyped on the filter for the same).
func aggregateTypesAgree(v1, v2 types.CellDataType) bool {
	return v1 == v2 || (v1 == types.LongType && v2 == types.IntType)
}

func assertSameAggregateOutput(t *testing.T, data [][]string, cfg *AggregateConfiguration) {
	t.Helper()
	b, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	config := string(b)
	outV1, outV2, errV1, errV2 := runAggregateBoth(t, data, config)
	if errV1 != nil {
		t.Fatalf("v1 failed: %v\nconfig: %s", errV1, config)
	}
	if errV2 != nil {
		t.Fatalf("v2 failed: %v\nconfig: %s", errV2, config)
	}

	want, got := groupByRowsV1(outV1), groupByRowsV2(outV2)
	sort.Strings(want)
	sort.Strings(got)
	if strings.Join(want, "\n") != strings.Join(got, "\n") {
		t.Fatalf("rows differ\nconfig: %s\nv1:\n  %s\nv2:\n  %s", config,
			strings.Join(want, "\n  "), strings.Join(got, "\n  "))
	}

	// Column order: aggregates in input order, then the group-by columns.
	v1Names := make([]string, 0)
	if len(outV1.Rows) > 0 {
		for _, c := range outV1.Rows[0].Columns {
			v1Names = append(v1Names, c.ColumnName)
		}
	}
	v2Names := make([]string, outV2.NumCols())
	for i := range outV2.NumCols() {
		v2Names[i] = outV2.Column(int(i)).Name()
	}
	if strings.Join(v1Names, ",") != strings.Join(v2Names, ",") {
		t.Errorf("column order differs\nconfig: %s\nv1: %v\nv2: %v", config, v1Names, v2Names)
	}

	v1Types := v1ColumnTypes(outV1)
	for i := range outV2.NumCols() {
		col := outV2.Column(int(i))
		v1Type, known := v1Types[col.Name()]
		if !known {
			continue
		}
		if v2Type := conversion.FiltrifyType(col.DataType()); !aggregateTypesAgree(v1Type, v2Type) {
			t.Errorf("column %q type differs\nconfig: %s\nv1: %s\nv2: %s", col.Name(), config, v1Type, v2Type)
		}
	}
}

// TestAggregateParity is the main sweep: every method over every column type,
// grouped by one and by two columns.
func TestAggregateParity(t *testing.T) {
	for _, method := range aggregateMethodsInParity {
		for _, col := range aggregateTestColumns {
			for _, groupBy := range [][]string{{"g"}, {"g", "g2"}, {"flag"}} {
				if containsName(groupBy, col) {
					continue
				}
				name := method + "(" + col + ") by " + strings.Join(groupBy, ",")
				t.Run(name, func(t *testing.T) {
					assertSameAggregateOutput(t, aggregateTestData, &AggregateConfiguration{
						GroupBy: groupBy,
						Select:  []*AggregateSelect{{Columns: []string{col}, Method: method}},
					})
				})
			}
		}
	}
}

func TestAggregateWeightedAverageParity(t *testing.T) {
	for _, value := range aggregateTestColumns {
		for _, weight := range []string{"qty", "val", "big"} {
			t.Run(value+" by "+weight, func(t *testing.T) {
				assertSameAggregateOutput(t, aggregateTestData, &AggregateConfiguration{
					GroupBy: []string{"g"},
					Select:  []*AggregateSelect{{Columns: []string{value, weight}, Method: "weighted_average"}},
				})
			})
		}
	}
}

// TestAggregateSeveralSelectsParity covers several aggregates over different
// columns, and their order in the output.
func TestAggregateSeveralSelectsParity(t *testing.T) {
	for name, cfg := range map[string]*AggregateConfiguration{
		"three columns": {GroupBy: []string{"g"}, Select: []*AggregateSelect{
			{Columns: []string{"val"}, Method: "sumx"},
			{Columns: []string{"name"}, Method: "first"},
			{Columns: []string{"qty"}, Method: "average"},
		}},
		"no selects": {GroupBy: []string{"g"}},
		"method case": {GroupBy: []string{"g"}, Select: []*AggregateSelect{
			{Columns: []string{"val"}, Method: "SUMX"},
		}},
		"first of the group-by column": {GroupBy: []string{"g"}, Select: []*AggregateSelect{
			{Columns: []string{"g"}, Method: "first"},
		}},
		"group by a number": {GroupBy: []string{"qty"}, Select: []*AggregateSelect{
			{Columns: []string{"val"}, Method: "sumx"},
		}},
		"group by a timestamp": {GroupBy: []string{"ts"}, Select: []*AggregateSelect{
			{Columns: []string{"val"}, Method: "sumx"},
		}},
		"group by a date": {GroupBy: []string{"day"}, Select: []*AggregateSelect{
			{Columns: []string{"val"}, Method: "sumx"},
		}},
	} {
		t.Run(name, func(t *testing.T) { assertSameAggregateOutput(t, aggregateTestData, cfg) })
	}
}

// TestAggregateMinMaxColAreCorrected pins mincol and maxcol, which v1 gets wrong
// (it seeds the running value at 0 and reads a null as 0): v2 returns the real
// extreme of the group's numbers, and v1's 0 for a group with none.
func TestAggregateMinMaxColAreCorrected(t *testing.T) {
	_, ds := filterTestDatasets(t, aggregateTestData)
	defer ds.Release()

	run := func(method, col string) map[string]string {
		cfg, _ := json.Marshal(&AggregateConfiguration{
			GroupBy: []string{"g"},
			Select:  []*AggregateSelect{{Columns: []string{col}, Method: method}},
		})
		out, err := (&AggregateOperator{}).Transform(ds, string(cfg), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer out.Release()
		if dt := conversion.FiltrifyType(out.GetColumn(col).DataType()); dt != types.DoubleType {
			t.Errorf("%s(%s) is %s, want DoubleType like v1", method, col, dt)
		}
		got := make(map[string]string)
		for r := range out.NumRows() {
			key, isNull := cellText(out.GetColumn("g"), int(r))
			if isNull {
				key = "<null>"
			}
			got[key], _ = cellText(out.GetColumn(col), int(r))
		}
		return got
	}

	for _, tc := range []struct {
		method, col string
		want        map[string]string
	}{
		// a: qty 1, null, 3, 8 / b: -7, -4 / c: null
		{"mincol", "qty", map[string]string{"a": "1", "b": "-7", "c": "0", "<null>": "5"}},
		{"maxcol", "qty", map[string]string{"a": "8", "b": "-4", "c": "0", "<null>": "5"}},
		{"mincol", "val", map[string]string{"a": "0", "b": "-5.5", "c": "0", "<null>": "5.5"}},
		{"maxcol", "val", map[string]string{"a": "2.5", "b": "4.5", "c": "0", "<null>": "5.5"}},
		// no numbers at all: v1's 0
		{"mincol", "name", map[string]string{"a": "0", "b": "0", "c": "0", "<null>": "0"}},
	} {
		got := run(tc.method, tc.col)
		for k, v := range tc.want {
			if got[k] != v {
				t.Errorf("%s(%s) for group %s: want %s, got %s (all: %v)", tc.method, tc.col, k, v, got[k], got)
			}
		}
	}
}

// TestAggregateRowOrder pins the order v2 fixes: groups in the order they first
// appear in the input, and the same order on every run.
func TestAggregateRowOrder(t *testing.T) {
	_, ds := filterTestDatasets(t, aggregateTestData)
	defer ds.Release()
	cfg, _ := json.Marshal(&AggregateConfiguration{
		GroupBy: []string{"g", "g2"},
		Select:  []*AggregateSelect{{Columns: []string{"qty"}, Method: "sumx"}},
	})
	want := "a/x,a/y,b/x,b/y,<null>/x,c/x,d/x"
	for run := 0; run < 5; run++ {
		out, err := (&AggregateOperator{}).Transform(ds, string(cfg), nil)
		if err != nil {
			t.Fatal(err)
		}
		keys := make([]string, out.NumRows())
		for r := range keys {
			g, gNull := cellText(out.GetColumn("g"), r)
			if gNull {
				g = "<null>"
			}
			g2, _ := cellText(out.GetColumn("g2"), r)
			keys[r] = g + "/" + g2
		}
		out.Release()
		if got := strings.Join(keys, ","); got != want {
			t.Fatalf("run %d: want %s, got %s", run, want, got)
		}
	}
}

// TestAggregateFixesV1Garbage covers configurations v1 turns into malformed
// SQL - and answers with a garbled column or no rows at all - which v2 answers
// with the result the configuration describes.
func TestAggregateFixesV1Garbage(t *testing.T) {
	_, ds := filterTestDatasets(t, aggregateTestData)
	defer ds.Release()

	t.Run("no selects, two group-by columns", func(t *testing.T) {
		cfg, _ := json.Marshal(&AggregateConfiguration{GroupBy: []string{"g", "g2"}})
		out, err := (&AggregateOperator{}).Transform(ds, string(cfg), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer out.Release()
		if out.NumRows() != 7 || out.NumCols() != 2 {
			t.Errorf("want 7 groups of (g, g2), got:\n%s", dumpDataSet(out))
		}
	})

	t.Run("two aggregates over one column", func(t *testing.T) {
		cfg, _ := json.Marshal(&AggregateConfiguration{GroupBy: []string{"g"}, Select: []*AggregateSelect{
			{Columns: []string{"qty"}, Method: "sumx"},
			{Columns: []string{"qty"}, Method: "average"},
		}})
		out, err := (&AggregateOperator{}).Transform(ds, string(cfg), nil)
		if err != nil {
			t.Fatal(err)
		}
		defer out.Release()
		if out.NumRows() != 5 {
			t.Fatalf("want 5 groups, got:\n%s", dumpDataSet(out))
		}
		names := []string{out.Column(0).Name(), out.Column(1).Name(), out.Column(2).Name()}
		if strings.Join(names, ",") != "qty,qty1,g" {
			t.Errorf("want columns qty,qty1,g, got %v", names)
		}
		// group a: qty 1, null, 3, 8
		if sum, _ := cellText(out.Column(0), 0); sum != "12" {
			t.Errorf("sumx(qty) for a: want 12, got %s", sum)
		}
		if avg, _ := cellText(out.Column(1), 0); avg != "3" {
			t.Errorf("average(qty) for a: want 3, got %s", avg)
		}
	})
}

// TestAggregateLargeIntegerMedian is the case the integer median used to fail:
// the two middles summed in the column's own INTEGER overflow.
func TestAggregateLargeIntegerMedian(t *testing.T) {
	data := [][]string{{"g", "n"}, {"a", "2000000000"}, {"a", "2100000000"}, {"a", "-2000000000"}, {"a", "-2100000000"}, {"b", "2147483647"}, {"b", "2147483646"}}
	v1Out, v2Out, errV1, errV2 := runAggregateBoth(t, data, `{"groupby":["g"],"select":[{"columns":["n"],"method":"median"}]}`)
	if errV1 != nil || errV2 != nil {
		t.Fatalf("v1: %v, v2: %v", errV1, errV2)
	}
	want, got := groupByRowsV1(v1Out), groupByRowsV2(v2Out)
	sort.Strings(want)
	sort.Strings(got)
	if strings.Join(want, "|") != strings.Join(got, "|") {
		t.Errorf("v1: %v\nv2: %v", want, got)
	}
}

func TestAggregateConfigurationErrors(t *testing.T) {
	_, ds := filterTestDatasets(t, aggregateTestData)
	defer ds.Release()
	for name, config := range map[string]string{
		"empty":                     ``,
		"not json":                  `{`,
		"no groupby":                `{"select":[{"columns":["qty"],"method":"sumx"}]}`,
		"unknown groupby column":    `{"groupby":["nope"]}`,
		"unknown select column":     `{"groupby":["g"],"select":[{"columns":["nope"],"method":"sumx"}]}`,
		"no select columns":         `{"groupby":["g"],"select":[{"columns":[],"method":"sumx"}]}`,
		"unknown method":            `{"groupby":["g"],"select":[{"columns":["qty"],"method":"bogus"}]}`,
		"weighted average one col":  `{"groupby":["g"],"select":[{"columns":["qty"],"method":"weighted_average"}]}`,
		"sum into group-by column":  `{"groupby":["g"],"select":[{"columns":["g"],"method":"sumx"}]}`,
		"null select":               `{"groupby":["g"],"select":[null]}`,
		"weighted average bad col2": `{"groupby":["g"],"select":[{"columns":["qty","nope"],"method":"weighted_average"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			out, err := (&AggregateOperator{}).Transform(ds, config, nil)
			if err == nil {
				out.Release()
				t.Errorf("accepted %s", config)
			}
		})
	}
}

// TestAggregateEmptyDataset calls the operator directly on a table with no
// rows, which Transformv2 never does: the result has no rows and v1's column
// layout.
func TestAggregateEmptyDataset(t *testing.T) {
	_, ds := filterTestDatasets(t, aggregateTestData)
	defer ds.Release()
	empty, err := (&FilterOperator{}).Transform(ds, filterConfig(t, criteria("qty", ">", "100000")), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer empty.Release()
	out, err := (&AggregateOperator{}).Transform(empty, `{"groupby":["g"],"select":[{"columns":["qty"],"method":"sumx"}]}`, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	if out.NumRows() != 0 || out.NumCols() != 2 {
		t.Errorf("want an empty (qty, g) table, got:\n%s", dumpDataSet(out))
	}
}

func containsName(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}
