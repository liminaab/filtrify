//go:build duckdb_arrow

package operatorv2

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/types"
	"github.com/stretchr/testify/require"
)

// These tests pin the operators that run on DuckDB over column names DuckDB
// cannot tell apart: an empty name, a name that repeats, and names that differ only
// in case, which are one name to DuckDB, quoted or not. Prod files carry them - a
// file whose first data line was taken as its header has empty names and repeated
// values for names, and a project adding `FXRate` next to a driver's `FxRate` has
// two names that differ only in case.
//
// v1 matches a name exactly, so names that differ in case are two columns, and
// v2's results have to be v1's. Over an empty or a repeated name v1 computes what
// v2 has to, but loses columns on the way: its output repeats the value of the
// last column of a name in every column of that name and names the empty ones
// after a neighbour. v2 keeps each column, by position, with its own values.

// unusualNamesData has empty names, a name that repeats, and two names that
// differ only in case.
var unusualNamesData = [][]string{
	{"PortfolioName", "", "1", "", "1", "EffectiveDate", "FxRate", "FXRate"},
	{"Fund A", "x1", "a", "", "b", "2026-06-19", "0.5", "10"},
	{"Fund B", "", "c", "y2", "d", "2026-06-22", "1.5", "20"},
	{"Fund A", "x3", "", "y3", "e", "", "", "30"},
}

// caseVariantNamesData has only the names that differ in case, which v1 keeps
// apart without losing anything.
var caseVariantNamesData = [][]string{
	{"PortfolioName", "FxRate", "FXRate"},
	{"Fund A", "0.5", "10"},
	{"Fund B", "1.5", "20"},
	{"Fund A", "", "30"},
}

func TestNewColumnV2CaseVariantColumnNames(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"`FxRate` * 2 AS `c`",
		"`FXRate` * 2 AS `c`",
		"PLUS(`FxRate`, `FXRate`) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcome(t, caseVariantNamesData, statement)
		})
	}
}

// TestNewColumnV2EmptyAndRepeatedColumnNames requires v1's value for the new column,
// which reads a repeated name as its last column, and every input column kept.
func TestNewColumnV2EmptyAndRepeatedColumnNames(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"CONCAT(`PortfolioName`, '-') AS `c`",
		"CONCAT(`PortfolioName`, `1`) AS `c`",
		"`FXRate` * 2 AS `c`",
		// projects 102, 103 "Morningstar: CA Checks Avanza ...", over a file read without its header
		"IFEL(`EffectiveDate`==PLUSDAYS(today(),-1),\"Behåll\",\"Ta bort\") AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			outV1, outV2, errV1, errV2 := runNewColumnBoth(t, unusualNamesData, statement, "")
			if errV1 != nil {
				t.Fatalf("v1 failed: %v", errV1)
			}
			if errV2 != nil {
				t.Fatalf("v2 failed: %v", errV2)
			}
			var want []string
			for _, r := range outV1.Rows {
				text, isNull := v1TextOf(r.GetColumn("c"))
				if isNull {
					text = "<null>"
				}
				want = append(want, text)
			}
			got := rowsByPosition(t, outV2)
			for i := range got {
				got[i] = got[i][strings.LastIndex(got[i], "|c=")+len("|c="):]
			}
			require.Equal(t, want, got)

			in := inputRowsByPosition(t, unusualNamesData)
			kept := rowsByPosition(t, outV2)
			for i := range kept {
				kept[i] = kept[i][:strings.LastIndex(kept[i], "|c=")]
			}
			require.Equal(t, in, kept)
		})
	}
}

func TestNewColumnV2RefusesAnExistingName(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{"`PortfolioName` AS `FxRate`", "`PortfolioName` AS `fxrate`"} {
		_, _, errV1, errV2 := runNewColumnBoth(t, caseVariantNamesData, statement, "")
		require.Error(t, errV1, statement)
		require.ErrorContains(t, errV2, "column already exists", statement)
	}
}

// TestFilterUnusualColumnNames requires v1's rows, from v2 with every input column,
// and v1's output itself where the names only differ in case.
func TestFilterUnusualColumnNames(t *testing.T) {
	t.Parallel()
	tests := map[string]*FilterCriteria{
		// projects 102, 103 step 5, over a file read without its header
		"a column":                             criteria("PortfolioName", "=", "Fund A"),
		"one of two names that differ in case": criteria("FxRate", ">", "1"),
		"the other one":                        criteria("FXRate", ">", "15"),
	}
	for name, fc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			outV1, outV2, errV1, errV2 := runFilterBoth(t, unusualNamesData, filterConfig(t, fc))
			if errV1 != nil {
				t.Fatalf("v1 failed: %v", errV1)
			}
			if errV2 != nil {
				t.Fatalf("v2 failed: %v", errV2)
			}
			// FXRate tells the rows apart
			in := inputRowsByPosition(t, unusualNamesData)
			var want []string
			for _, r := range outV1.Rows {
				text, _ := v1TextOf(r.GetColumn("FXRate"))
				for _, row := range in {
					if strings.HasSuffix(row, "|FXRate="+text) {
						want = append(want, row)
					}
				}
			}
			require.Equal(t, want, rowsByPosition(t, outV2))

			assertSameFilterOutput(t, caseVariantNamesData, fc)
		})
	}
}

func TestAggregateCaseVariantColumnNames(t *testing.T) {
	t.Parallel()
	for _, config := range []string{
		// project 128 "Limina: FX" takes the first FXRate of a key, next to the driver's FxRate
		`{"groupby":["PortfolioName"],"select":[{"columns":["FXRate"],"method":"first"}]}`,
		`{"groupby":["PortfolioName"],"select":[{"columns":["FxRate"],"method":"sumx"},{"columns":["FXRate"],"method":"sumx"}]}`,
	} {
		t.Run(config, func(t *testing.T) {
			t.Parallel()
			var cfg AggregateConfiguration
			require.NoError(t, json.Unmarshal([]byte(config), &cfg))
			assertSameAggregateOutput(t, caseVariantNamesData, &cfg)
			assertSameAggregateOutput(t, unusualNamesData, &cfg)
		})
	}
}

// TestAggregateRepeatedColumnName pins v2's own answer over a repeated name: v1
// aggregates each column of the name but gives every one the last column's value.
func TestAggregateRepeatedColumnName(t *testing.T) {
	t.Parallel()
	_, outV2, _, errV2 := runAggregateBoth(t, unusualNamesData,
		`{"groupby":["PortfolioName"],"select":[{"columns":["1"],"method":"first"}]}`)
	require.NoError(t, errV2)
	require.Equal(t, []string{"1=a|1=b|PortfolioName=Fund A", "1=c|1=d|PortfolioName=Fund B"}, rowsByPosition(t, outV2))
}

// rowsByPosition renders each row of ds as its columns in order, name=value, so a
// repeated name is still told apart by its position.
func rowsByPosition(t *testing.T, ds *types.DataSetv2) []string {
	t.Helper()
	flats := make([]*flatColumn, ds.NumCols())
	for i := range ds.NumCols() {
		flats[i] = newFlatColumn(ds.Column(int(i)))
	}
	var rows []string
	for r := range ds.NumRows() {
		texts := v2RowText(t, ds, flats, r)
		parts := make([]string, 0, len(flats))
		for i, text := range texts {
			if _, isNull := cellText(ds.Column(i), int(r)); isNull {
				text = "<null>"
			}
			parts = append(parts, ds.Column(i).Name()+"="+text)
		}
		rows = append(rows, strings.Join(parts, "|"))
	}
	return rows
}

// inputRowsByPosition is rowsByPosition over data as the operators get it.
func inputRowsByPosition(t *testing.T, data [][]string) []string {
	t.Helper()
	in, err := conversion.ConvertToTypedDatav2(data, true, true, nil, true)
	require.NoError(t, err)
	defer in.Release()
	return rowsByPosition(t, in)
}
