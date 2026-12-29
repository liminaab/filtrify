//go:build duckdb_arrow

package operatorv2

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/operator"
	"github.com/liminaab/filtrify/types"
)

// These tests pin the v2 filter operator to the v1 one: every case runs both
// implementations over the same raw data and the same configuration JSON, then
// compares the results row for row. A filter never reorders rows, so unlike the
// group-by tests the comparison is positional.
//
// Column types are not compared against v1, because v1 does not keep them: its
// qlbridge result conversion re-infers every column from the values that
// survived, so an IntType column comes back LongType and a column with nothing
// but nulls left comes back NilType. v2 keeps the input schema whatever the
// filter matched, which TestFilterKeepsColumnTypes pins.

// filterTestData covers every column type the filter builder distinguishes, with
// an empty cell in each so IS EMPTY / IS NOT EMPTY have something to find.
var filterTestData = [][]string{
	{"name", "qty", "big", "val", "active", "day", "ts", "tod"},
	{"ERIC B", "100", "5000000000", "1000.5", "true", "2021-01-02T00:00:00Z", "2021-01-02T10:00:00Z", "10:30:00"},
	{"AMZN", "20", "6000000000", "2000.75", "false", "2021-02-03T00:00:00Z", "2021-02-03T11:00:00Z", "11:45:00"},
	{"O'Brien", "300", "7000000000", "3000.25", "true", "2021-03-04T00:00:00Z", "2021-03-04T12:00:00Z", "12:00:00"},
	{"", "", "", "", "", "", "", ""},
	{"TSLA", "40", "8000000000", "4000", "false", "2021-04-05T00:00:00Z", "2021-04-05T13:00:00Z", "13:15:00"},
}

// filterTestDateColumn is the column of filterTestData that is turned into a
// DateType column before filtering. The CSV conversion only ever infers
// timestamps, so a date column has to come out of ChangeColumnType - which is
// also how one arises in a real pipeline.
const filterTestDateColumn = "day"

func toDateColumnConfig(t *testing.T) string {
	t.Helper()
	b, err := json.Marshal(&ChangeColumnTypeConfiguration{Columns: map[string]ConversionConfiguration{
		filterTestDateColumn: {TargetType: types.DateType},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// filterTestDatasets converts data for both generations, turning
// filterTestDateColumn into a date column when data has one.
func filterTestDatasets(t *testing.T, data [][]string) (*types.DataSet, *types.DataSetv2) {
	t.Helper()
	v1In, err := conversion.ConvertToTypedData(data, true, true, nil, true)
	if err != nil {
		t.Fatalf("v1 conversion failed: %v", err)
	}
	v2In, err := conversion.ConvertToTypedDatav2(data, true, true, nil, true)
	if err != nil {
		t.Fatalf("v2 conversion failed: %v", err)
	}
	if v2In.GetColumn(filterTestDateColumn) == nil {
		return v1In, v2In
	}
	cfg := toDateColumnConfig(t)
	v1In, err = (&operator.ChangeColumnTypeOperator{}).Transform(v1In, cfg, nil)
	if err != nil {
		t.Fatalf("v1 date conversion failed: %v", err)
	}
	v2Date, err := (&ChangeColumnTypeOperator{}).Transform(v2In, cfg, nil)
	if err != nil {
		t.Fatalf("v2 date conversion failed: %v", err)
	}
	v2In.Release()
	return v1In, v2Date
}

func filterConfig(t *testing.T, fc *FilterCriteria) string {
	t.Helper()
	b, err := json.Marshal(&FilterConfiguration{FilterCriteria: fc})
	if err != nil {
		t.Fatalf("could not marshal the configuration: %v", err)
	}
	return string(b)
}

func criteria(field, op, value string) *FilterCriteria {
	return &FilterCriteria{Criteria: &Criteria{FieldName: field, Operator: op, Value: value}}
}

// runFilterBoth converts the raw data for both generations, runs both operators
// and returns their outputs along with the errors they produced.
func runFilterBoth(t *testing.T, data [][]string, config string) (*types.DataSet, *types.DataSetv2, error, error) {
	t.Helper()

	v1In, v2In := filterTestDatasets(t, data)
	t.Cleanup(v2In.Release)

	outV1, errV1 := (&operator.FilterOperator{}).Transform(v1In, config, nil)
	outV2, errV2 := (&FilterOperator{}).Transform(v2In, config, nil)
	if outV2 != nil {
		t.Cleanup(outV2.Release)
	}
	return outV1, outV2, errV1, errV2
}

// filterRowsV1 renders a v1 result one row per string, in v2's column order, so
// the comparison does not depend on how v1 happened to order its columns.
func filterRowsV1(ds *types.DataSet, columns []string) []string {
	out := make([]string, 0, len(ds.Rows))
	for _, r := range ds.Rows {
		byName := make(map[string]string, len(r.Columns))
		for _, c := range r.Columns {
			text, isNull := v1TextOf(c)
			if isNull {
				text = "<null>"
			}
			byName[c.ColumnName] = text
		}
		parts := make([]string, len(columns))
		for i, name := range columns {
			text, ok := byName[name]
			if !ok {
				text = "<missing>"
			}
			parts[i] = name + "=" + text
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return out
}

func filterRowsV2(t *testing.T, ds *types.DataSetv2) ([]string, []string) {
	t.Helper()
	columns := make([]string, ds.NumCols())
	flats := make([]*flatColumn, ds.NumCols())
	for i := range ds.NumCols() {
		columns[i] = ds.Column(int(i)).Name()
		flats[i] = newFlatColumn(ds.Column(int(i)))
	}
	out := make([]string, 0, ds.NumRows())
	for r := range ds.NumRows() {
		texts := v2RowText(t, ds, flats, r)
		parts := make([]string, len(columns))
		for i, name := range columns {
			text := texts[i]
			if _, isNull := cellText(ds.Column(i), int(r)); isNull {
				text = "<null>"
			}
			parts[i] = name + "=" + text
		}
		out = append(out, strings.Join(parts, "|"))
	}
	return out, columns
}

// assertSameFilterOutput runs both generations and requires the same rows in
// the same order, or - when v1 rejects the configuration - an error from v2 too.
func assertSameFilterOutput(t *testing.T, data [][]string, fc *FilterCriteria) {
	t.Helper()
	config := filterConfig(t, fc)
	outV1, outV2, errV1, errV2 := runFilterBoth(t, data, config)
	if errV1 != nil {
		if errV2 == nil {
			t.Fatalf("v1 failed (%v) but v2 succeeded\nconfig: %s\nv2:\n%s", errV1, config, dumpDataSet(outV2))
		}
		return
	}
	if errV2 != nil {
		t.Fatalf("v1 succeeded but v2 failed: %v\nconfig: %s", errV2, config)
	}

	got, columns := filterRowsV2(t, outV2)
	want := filterRowsV1(outV1, columns)
	if len(want) != len(got) {
		t.Fatalf("row count mismatch: v1 %d, v2 %d\nconfig: %s\nv1:\n  %s\nv2:\n  %s", len(want), len(got), config,
			strings.Join(want, "\n  "), strings.Join(got, "\n  "))
	}
	for i := range want {
		if want[i] != got[i] {
			t.Errorf("row %d differs\nconfig: %s\nv1: %s\nv2: %s", i, config, want[i], got[i])
		}
	}
}

func TestFilterParity(t *testing.T) {
	cases := map[string]*FilterCriteria{
		"int >":              criteria("qty", ">", "50"),
		"int <=":             criteria("qty", "<=", "100"),
		"int =":              criteria("qty", "=", "20"),
		"int !=":             criteria("qty", "!=", "20"),
		"int list":           criteria("qty", "=", "(20, 300)"),
		"long >":             criteria("big", ">", "6500000000"),
		"long =":             criteria("big", "=", "5000000000"),
		"double >":           criteria("val", ">", "1500"),
		"double <":           criteria("val", "<", "2000.75"),
		"double =":           criteria("val", "=", "2000.75"),
		"double = int":       criteria("val", "=", "4000"),
		"double !=":          criteria("val", "!=", "1000.5"),
		"string =":           criteria("name", "=", "AMZN"),
		"string !=":          criteria("name", "!=", "AMZN"),
		"string case":        criteria("name", "=", "amzn"),
		"string list":        criteria("name", "=", "(AMZN, TSLA)"),
		"contains":           criteria("name", "CONTAINS", "ERIC"),
		"not contains":       criteria("name", "NOT CONTAINS", "ERIC"),
		"contains case":      criteria("name", "CONTAINS", "eric"),
		"bool true":          criteria("active", "=", "true"),
		"bool false":         criteria("active", "=", "FALSE"),
		"bool !=":            criteria("active", "!=", "true"),
		"date =":             criteria("day", "=", "2021-02-03"),
		"date >":             criteria("day", ">", "2021-02-03"),
		"date <=":            criteria("day", "<=", "2021-02-03"),
		"date list":          criteria("day", "=", "(2021-01-02, 2021-04-05)"),
		"date dynamic":       criteria("day", "<", "t-1"),
		"date dynamic plus":  criteria("day", "<", "t+1"),
		"timestamp >=":       criteria("ts", ">=", "2021-03-01 00:00:00"),
		"timestamp <":        criteria("ts", "<", "2021-02-03 11:00:00"),
		"timestamp =":        criteria("ts", "=", "2021-02-03 11:00:00"),
		"timestamp dynamic":  criteria("ts", "<", "t-1"),
		"time =":             criteria("tod", "=", "12:00:00"),
		"time !=":            criteria("tod", "!=", "12:00:00"),
		"no match":           criteria("qty", ">", "100000"),
		"empty string":       criteria("name", "IS EMPTY", ""),
		"not empty string":   criteria("name", "IS NOT EMPTY", ""),
		"empty int":          criteria("qty", "IS EMPTY", ""),
		"not empty int":      criteria("qty", "IS NOT EMPTY", ""),
		"empty double":       criteria("val", "IS EMPTY", ""),
		"empty bool":         criteria("active", "IS EMPTY", ""),
		"empty date":         criteria("day", "IS EMPTY", ""),
		"empty timestamp":    criteria("ts", "IS EMPTY", ""),
		"not empty time":     criteria("tod", "IS NOT EMPTY", ""),
		"unknown column":     criteria("nope", "=", "1"),
		"unknown operator":   criteria("qty", "LIKE", "1"),
		"bad int":            criteria("qty", ">", "abc"),
		"bad bool":           criteria("active", "=", "yes"),
		"contains on int":    criteria("qty", "CONTAINS", "1"),
		"comparison on bool": criteria("active", ">", "true"),
		"comparison on time": criteria("tod", ">", "11:00:00"),
		"and": {
			NestedCriterias: []*FilterCriteria{criteria("qty", ">", "30"), criteria("active", "=", "true")},
			ChainWith:       []string{"AND"},
		},
		"or": {
			NestedCriterias: []*FilterCriteria{criteria("name", "=", "AMZN"), criteria("qty", ">", "200")},
			ChainWith:       []string{"OR"},
		},
		"nested": {
			NestedCriterias: []*FilterCriteria{
				{
					NestedCriterias: []*FilterCriteria{criteria("name", "=", "AMZN"), criteria("name", "=", "TSLA")},
					ChainWith:       []string{"OR"},
				},
				criteria("active", "=", "false"),
			},
			ChainWith: []string{"AND"},
		},
		"nested list": {
			NestedCriterias: []*FilterCriteria{criteria("qty", "=", "(20, 40)"), criteria("val", ">", "3000")},
			ChainWith:       []string{"AND"},
		},
		"chainWith length mismatch": {
			NestedCriterias: []*FilterCriteria{criteria("qty", ">", "30"), criteria("active", "=", "true")},
			ChainWith:       []string{},
		},
	}
	for name, fc := range cases {
		t.Run(name, func(t *testing.T) { assertSameFilterOutput(t, filterTestData, fc) })
	}
}

// TestFilterCorrectedFromV1 pins the filters v2 deliberately answers
// differently from v1, because v1's answer is a bug in how it writes the query:
//
//   - A negated list (!= or NOT CONTAINS over "(a, b)") ORs its comparisons, so
//     every row passes - nothing equals both a and b. v2 ANDs them.
//   - A double is written with %f, which rounds to six decimals, so a value
//     with more digits never compares equal to itself.
//   - A percentage with a space before the sign ("50 %") has the space stripped
//     and then put back, so it fails to parse.
func TestFilterCorrectedFromV1(t *testing.T) {
	data := [][]string{
		{"name", "qty", "val"},
		{"a", "1", "1.1234567"},
		{"ab", "2", "2"},
		{"b", "3", "50"},
		{"", "", ""},
	}
	ds := duckTestDataset(t, data)
	defer ds.Release()

	for name, tc := range map[string]struct {
		fc   *FilterCriteria
		want []string
	}{
		// the empty row stays, as it does for a single !=
		"int list !=":         {criteria("qty", "!=", "(2, 3)"), []string{"a", ""}},
		"double list !=":      {criteria("val", "!=", "(2, 50)"), []string{"a", ""}},
		"string list !=":      {criteria("name", "!=", "(a, b)"), []string{"ab", ""}},
		"list NOT CONTAINS":   {criteria("name", "NOT CONTAINS", "(a, x)"), []string{"b"}},
		"list = still ORs":    {criteria("qty", "=", "(2, 3)"), []string{"ab", "b"}},
		"double = precise":    {criteria("val", "=", "1.1234567"), []string{"a"}},
		"double >= precise":   {criteria("val", ">=", "1.1234567"), []string{"a", "ab", "b"}},
		"double > precise":    {criteria("val", ">", "1.1234567"), []string{"ab", "b"}},
		"percentage":          {criteria("val", "<", "50%"), []string{"a", "ab"}},
		"percentage w/ space": {criteria("val", "<", "50 %"), []string{"a", "ab"}},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := (&FilterOperator{}).Transform(ds, filterConfig(t, tc.fc), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer out.Release()
			got := make([]string, out.NumRows())
			for r := range got {
				got[r], _ = cellText(out.GetColumn("name"), r)
			}
			if strings.Join(got, "|") != strings.Join(tc.want, "|") {
				t.Errorf("want %q, got %q", tc.want, got)
			}
		})
	}
}

// TestFilterChainWithIsValidated covers the one configuration v2 deliberately
// rejects where v1 does not: a chainWith entry other than AND / OR is spliced
// into the query verbatim, which v1's parser happens to swallow (it returns no
// rows) and which would let a configuration write arbitrary SQL.
func TestFilterChainWithIsValidated(t *testing.T) {
	_, ds := filterTestDatasets(t, filterTestData)
	defer ds.Release()

	for _, chain := range []string{"AND; DROP TABLE ext", "XOR", ""} {
		config := filterConfig(t, &FilterCriteria{
			NestedCriterias: []*FilterCriteria{criteria("qty", ">", "30"), criteria("active", "=", "true")},
			ChainWith:       []string{chain},
		})
		if _, err := (&FilterOperator{}).Transform(ds, config, nil); err == nil {
			t.Errorf("chainWith %q was accepted", chain)
		}
	}
	for _, chain := range []string{"and", "Or"} {
		config := filterConfig(t, &FilterCriteria{
			NestedCriterias: []*FilterCriteria{criteria("qty", ">", "30"), criteria("active", "=", "true")},
			ChainWith:       []string{chain},
		})
		out, err := (&FilterOperator{}).Transform(ds, config, nil)
		if err != nil {
			t.Errorf("chainWith %q was rejected: %v", chain, err)
			continue
		}
		out.Release()
	}
}

// TestFilterKeepsColumnTypes pins what v2 does differently from v1 on purpose:
// the result has the input's schema whatever the filter matched - including no
// rows at all, and columns left with nothing but nulls - so a later step can
// still filter on them.
func TestFilterKeepsColumnTypes(t *testing.T) {
	_, ds := filterTestDatasets(t, filterTestData)
	defer ds.Release()

	for name, fc := range map[string]*FilterCriteria{
		"no rows":   criteria("qty", ">", "100000"),
		"all nulls": criteria("name", "IS EMPTY", ""),
		"some rows": criteria("qty", ">", "50"),
	} {
		t.Run(name, func(t *testing.T) {
			out, err := (&FilterOperator{}).Transform(ds, filterConfig(t, fc), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer out.Release()
			if !out.Schema().Equal(ds.Schema()) {
				t.Errorf("schema changed\ninput:  %s\noutput: %s", ds.Schema(), out.Schema())
			}
		})
	}
}

// TestFilterAfterFilter is the pipeline the schema drift used to break: a
// second filter on a column the first one left all-null.
func TestFilterAfterFilter(t *testing.T) {
	_, ds := filterTestDatasets(t, filterTestData)
	defer ds.Release()

	first, err := (&FilterOperator{}).Transform(ds, filterConfig(t, criteria("name", "IS EMPTY", "")), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release()
	for _, fc := range []*FilterCriteria{
		criteria("qty", ">", "10"),
		criteria("day", "<", "2022-01-01"),
		criteria("tod", "=", "10:30:00"),
		criteria("active", "IS EMPTY", ""),
	} {
		out, err := (&FilterOperator{}).Transform(first, filterConfig(t, fc), nil)
		if err != nil {
			t.Errorf("%+v: %v", fc.Criteria, err)
			continue
		}
		out.Release()
	}
}

// TestFilterAwkwardColumnNames covers column names that need quoting in SQL.
func TestFilterAwkwardColumnNames(t *testing.T) {
	for _, name := range []string{`with space`, `with "quote"`, "with `backtick`", `select`, `a'b`, `First (EUR)`} {
		t.Run(name, func(t *testing.T) {
			data := [][]string{{name, "other"}, {"x", "1"}, {"y", "2"}}
			ds := duckTestDataset(t, data)
			defer ds.Release()
			out, err := (&FilterOperator{}).Transform(ds, filterConfig(t, criteria(name, "=", "y")), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer out.Release()
			if out.NumRows() != 1 {
				t.Fatalf("want 1 row, got %d:\n%s", out.NumRows(), dumpDataSet(out))
			}
			if text, _ := cellText(out.Column(0), 0); text != "y" {
				t.Errorf("want y, got %q", text)
			}

			// IS EMPTY goes through the `= NULL` / `= ''` rewrites, which have
			// to find the quoted name too.
			notEmpty, err := (&FilterOperator{}).Transform(ds, filterConfig(t, criteria(name, "IS NOT EMPTY", "")), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer notEmpty.Release()
			if notEmpty.NumRows() != 2 {
				t.Errorf("IS NOT EMPTY: want 2 rows, got %d", notEmpty.NumRows())
			}
		})
	}
}

// TestFilterQuotesInValues covers a value holding a single quote. v1 splices
// the value into its query unescaped, so every such filter is a parse error
// there; v2 escapes it and filters on the value as written.
func TestFilterQuotesInValues(t *testing.T) {
	_, ds := filterTestDatasets(t, filterTestData)
	defer ds.Release()
	for name, tc := range map[string]struct {
		fc   *FilterCriteria
		want []string
	}{
		"equals":     {criteria("name", "=", "O'Brien"), []string{"O'Brien"}},
		"list":       {criteria("name", "=", "(O'Brien, TSLA)"), []string{"O'Brien", "TSLA"}},
		"not equals": {criteria("name", "!=", "O'Brien"), []string{"ERIC B", "AMZN", "", "TSLA"}},
		"contains":   {criteria("name", "CONTAINS", "'B"), []string{"O'Brien"}},
		// v1's NOT CONTAINS, unlike its !=, drops an empty field.
		"not contains": {criteria("name", "NOT CONTAINS", "'B"), []string{"ERIC B", "AMZN", "TSLA"}},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := (&FilterOperator{}).Transform(ds, filterConfig(t, tc.fc), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer out.Release()
			got := make([]string, out.NumRows())
			for r := range got {
				got[r], _ = cellText(out.GetColumn("name"), r)
			}
			if strings.Join(got, "|") != strings.Join(tc.want, "|") {
				t.Errorf("want %q, got %q", tc.want, got)
			}
		})
	}
}

// TestFilterValueIsData makes sure a filter value can never act as SQL.
func TestFilterValueIsData(t *testing.T) {
	data := [][]string{{"name"}, {"a"}, {"x' OR '1'='1"}, {"b"}}
	ds := duckTestDataset(t, data)
	defer ds.Release()
	for value, want := range map[string]int64{
		"x' OR '1'='1": 1,
		"' OR 1=1 --":  0,
		"a":            1,
	} {
		out, err := (&FilterOperator{}).Transform(ds, filterConfig(t, criteria("name", "=", value)), nil)
		if err != nil {
			t.Errorf("%q: %v", value, err)
			continue
		}
		if out.NumRows() != want {
			t.Errorf("%q: want %d rows, got %d", value, want, out.NumRows())
		}
		out.Release()
	}
}

// TestFilterObjectColumn covers an object (JSON text) column, which the filter
// builder treats as text only for IS EMPTY.
func TestFilterObjectColumn(t *testing.T) {
	ds := duckTestDataset(t, [][]string{{"k"}, {"a"}, {"b"}})
	defer ds.Release()
	withObj, err := objectColumn(t, ds, "obj", []string{`{"a":1}`, ``})
	if err != nil {
		t.Fatal(err)
	}
	defer withObj.Release()

	out, err := (&FilterOperator{}).Transform(withObj, filterConfig(t, criteria("obj", "IS NOT EMPTY", "")), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	if out.NumRows() != 1 {
		t.Errorf("want 1 row, got %d:\n%s", out.NumRows(), dumpDataSet(out))
	}
	if !out.Schema().Equal(withObj.Schema()) {
		t.Errorf("schema changed\ninput:  %s\noutput: %s", withObj.Schema(), out.Schema())
	}
}

// TestFilterLargeDatasetKeepsOrder guards the positional comparison above:
// DuckDB is free to scan in parallel, and a filter must still hand rows back in
// input order.
func TestFilterLargeDatasetKeepsOrder(t *testing.T) {
	data := [][]string{{"i", "even"}}
	for i := 0; i < 50000; i++ {
		even := "false"
		if i%2 == 0 {
			even = "true"
		}
		data = append(data, []string{strconv.Itoa(i), even})
	}
	ds := duckTestDataset(t, data)
	defer ds.Release()
	out, err := (&FilterOperator{}).Transform(ds, filterConfig(t, criteria("even", "=", "true")), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	if out.NumRows() != 25000 {
		t.Fatalf("want 25000 rows, got %d", out.NumRows())
	}
	flat := newFlatColumn(out.Column(0))
	for r := int64(0); r < out.NumRows(); r++ {
		arr, idx, _ := flat.at(r)
		if text, _ := v2TextOf(arr, idx); text != strconv.FormatInt(r*2, 10) {
			t.Fatalf("row %d is %s, want %d", r, text, r*2)
		}
	}
}
