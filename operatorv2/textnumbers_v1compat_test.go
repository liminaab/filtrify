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

// These tests run v1 and v2 over data converted the way exportmanager's CSV parser
// converts an input file: with convertNumbers off, so a column of numbers is a text
// column (parsers/CSVFileParser.go). Every other parity suite converts numbers, so
// none of them sees a number stored as text. v1's qlbridge reads such text as a
// number wherever a number is expected; v2 has to as well.

// tnData is a CSV input as exportmanager reads it: qty and val hold numbers, but
// are text columns. txt holds a value that is no number. Each group's val has a
// value either side of 0: v1's mincol and maxcol start the first group qlbridge
// visits - in map order - at 0, which v2 does not copy (see GroupByOperator), so
// over values all on one side of 0 the two agree only in some runs.
var tnData = [][]string{
	{"g", "qty", "val", "w", "txt"},
	{"a", "1.5", "100", "1", "abc"},
	{"a", "2.5", "-5", "3", "100"},
	{"b", "", "7", "2", ""},
	{"b", "4", "-1.25", "1", "50"},
}

// tnDatasets converts data for both generations without number conversion, and
// checks that the number columns are in fact text on both sides.
func tnDatasets(t *testing.T, data [][]string) (*types.DataSet, *types.DataSetv2) {
	t.Helper()
	v1In, err := conversion.ConvertToTypedData(data, true, true, nil, false)
	if err != nil {
		t.Fatalf("v1 conversion failed: %v", err)
	}
	v2In, err := conversion.ConvertToTypedDatav2(data, true, true, nil, false)
	if err != nil {
		t.Fatalf("v2 conversion failed: %v", err)
	}
	t.Cleanup(v2In.Release)
	if col := v2In.GetColumn("qty"); col != nil && conversion.FiltrifyType(col.DataType()) != types.StringType {
		t.Fatalf("qty should be a text column without number conversion, is %s", conversion.FiltrifyType(col.DataType()))
	}
	return v1In, v2In
}

// tnAssertSameRows compares v1's and v2's rows as a multiset, or requires v2 to
// fail where v1 fails.
func tnAssertSameRows(t *testing.T, config string, outV1 *types.DataSet, outV2 *types.DataSetv2, errV1, errV2 error) {
	t.Helper()
	if outV2 != nil {
		t.Cleanup(outV2.Release)
	}
	if errV1 != nil {
		if errV2 == nil {
			t.Fatalf("v1 fails (%v) but v2 succeeds\nconfig: %s", errV1, config)
		}
		return
	}
	if errV2 != nil {
		t.Fatalf("v1 succeeds but v2 fails: %v\nconfig: %s\nv1:\n  %s", errV2, config,
			strings.Join(groupByRowsV1(outV1), "\n  "))
	}
	want, got := groupByRowsV1(outV1), groupByRowsV2(outV2)
	sort.Strings(want)
	sort.Strings(got)
	if strings.Join(want, "\n") != strings.Join(got, "\n") {
		t.Errorf("rows differ\nconfig: %s\nv1:\n  %s\nv2:\n  %s", config,
			strings.Join(want, "\n  "), strings.Join(got, "\n  "))
	}
}

func tnJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// TestAggregateOverNumbersAsText: v1's sumx, average, mincol, maxcol and
// weighted_average parse a text cell as a number.
func TestAggregateOverNumbersAsText(t *testing.T) {
	for _, tc := range []struct {
		name string
		sel  *AggregateSelect
	}{
		{"sumx", &AggregateSelect{Columns: []string{"qty"}, Method: "sumx"}},
		{"average", &AggregateSelect{Columns: []string{"qty"}, Method: "average"}},
		{"mincol", &AggregateSelect{Columns: []string{"val"}, Method: "mincol"}},
		{"maxcol", &AggregateSelect{Columns: []string{"val"}, Method: "maxcol"}},
		{"weighted_average", &AggregateSelect{Columns: []string{"qty", "w"}, Method: "weighted_average"}},
		{"sumx of a column that is no number", &AggregateSelect{Columns: []string{"txt"}, Method: "sumx"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			config := tnJSON(t, &AggregateConfiguration{Select: []*AggregateSelect{tc.sel}, GroupBy: []string{"g"}})
			v1In, v2In := tnDatasets(t, tnData)
			outV1, errV1 := (&operator.AggregateOperator{}).Transform(v1In, config, nil)
			outV2, errV2 := (&AggregateOperator{}).Transform(v2In, config, nil)
			tnAssertSameRows(t, config, outV1, outV2, errV1, errV2)
		})
	}
}

// TestGroupByOverNumbersAsText: v1's GroupBy sums, averages and takes the min and
// max of numbers stored as text.
func TestGroupByOverNumbersAsText(t *testing.T) {
	for _, method := range []string{"sumx", "average", "mincol", "maxcol"} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()
			config := tnJSON(t, &GroupByConfiguration{
				GroupBy: []string{"g"},
				Select:  []*AggregateSelect{{Columns: []string{"val"}, Method: method}},
			})
			v1In, v2In := tnDatasets(t, tnData)
			outV1, errV1 := (&operator.GroupByOperator{}).Transform(v1In, config, nil)
			outV2, errV2 := (&GroupByOperator{}).Transform(v2In, config, nil)
			tnAssertSameRows(t, config, outV1, outV2, errV1, errV2)
		})
	}
}

// TestNewColumnOverNumbersAsText: v1 compares a number stored as text with a number
// literal numerically, and takes its remainder. A text that is no number answers
// nothing.
func TestNewColumnOverNumbersAsText(t *testing.T) {
	for _, statement := range []string{
		"IFEL(`val` > 50,1,0) AS `c`",
		"IFEL(`val` < 50,1,0) AS `c`",
		"IFEL(`val` >= 7,1,0) AS `c`",
		"IFEL(`val` <= 7,1,0) AS `c`",
		"IFEL(`qty` > 0.5,1,0) AS `c`",
		"`val` % 2 AS `c`",
		"IFEL(`txt` == 100,1,0) AS `c`",
		"IFEL(`txt` > 60,1,0) AS `c`",
		"`txt` > 60 AS `c`",
		"`txt` != 100 AS `c`",
		"`txt` == 100 AS `c`",
		"IFEL(50 < `txt`,1,0) AS `c`",
		"IFEL(50 != `txt`,1,0) AS `c`",
		"`txt` % 3 AS `c`",
		"IFEL(`val` > 1 AND `qty` < 3,1,0) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			config := tnJSON(t, &NewColumnConfiguration{Statement: statement})
			v1In, v2In := tnDatasets(t, tnData)
			outV1, errV1 := (&operator.NewColumnOperator{}).Transform(v1In, config, nil)
			outV2, errV2 := (&NewColumnOperatorv2{}).Transform(v2In, config, nil)
			tnAssertSameRows(t, config, outV1, outV2, errV1, errV2)
		})
	}
}

// TestNewColumnTextOrdering: v1 orders text against text the way qlbridge does,
// whether the text holds numbers or not.
func TestNewColumnTextOrdering(t *testing.T) {
	data := [][]string{
		{"s", "n"},
		{"abc", "100"},
		{"Abc", "7"},
		{"", "50"},
		{"b", ""},
		{"50", "-3"},
	}
	for _, statement := range []string{
		"IFEL(`s` > \"B\",1,0) AS `c`",
		"IFEL(`s` < \"B\",1,0) AS `c`",
		"IFEL(`n` > \"50\",1,0) AS `c`",
		"IFEL(`n` > `n`,1,0) AS `c`",
		"`s` > \"B\" AS `c`",
		"IFEL(`s` <= `n`,1,0) AS `c`",
		"IFEL(`s` > \"B\" OR `n` == \"7\",1,0) AS `c`",
		"IFEL(`n` != \"7\" AND `s` > \"B\",1,0) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			config := tnJSON(t, &NewColumnConfiguration{Statement: statement})
			v1In, v2In := tnDatasets(t, data)
			outV1, errV1 := (&operator.NewColumnOperator{}).Transform(v1In, config, nil)
			outV2, errV2 := (&NewColumnOperatorv2{}).Transform(v2In, config, nil)
			tnAssertSameRows(t, config, outV1, outV2, errV1, errV2)
		})
	}
}
