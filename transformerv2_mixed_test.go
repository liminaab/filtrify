//go:build duckdb_arrow

package filtrify_test

import (
	"testing"

	"github.com/liminaab/filtrify"
	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/types"
	"github.com/stretchr/testify/require"
)

// TestNumberOrTimeColumnThroughAggregate pins project 235 "Export - Positions -
// Analyst - T-1": an IFEL gives a placeholder number on some rows (one that never
// wins a minimum) and a time on others, a Sort orders the rows, and an Aggregate
// takes each group's mincol, which a later ChangeColumnType reads as Unix
// milliseconds. v1 keeps each row's value as it is, and its aggregators read a time
// as Unix milliseconds. v2 has one type per column: a number, with the time as Unix
// milliseconds - what v1's aggregators read.
//
// v1 is not held up as the answer here: over a column of mixed values its mincol
// depends on the order of the rows, and on a few rows it answers 0 where a time is
// the minimum (the seed this package's mincol corrects, see aggregate.go). Over
// project 235's prod data 2132 of its 2133 groups come out as v1's, the last one
// with the time where v1 has 0.
func TestNumberOrTimeColumnThroughAggregate(t *testing.T) {
	data := [][]string{
		{"RowId", "TradeType", "TradeDateTime"},
		{"A", "Trade", "2026-05-15T20:30:00Z"},
		{"A", "Trade", "2026-06-01T10:00:00Z"},
		{"A", "Lifecycle event", "2026-07-01T00:00:00Z"},
		{"B", "Lifecycle event", "2026-01-01T00:00:00Z"},
		{"C", "Trade", "2026-01-16T21:30:00Z"},
	}
	steps := []*types.TransformationStep{
		newColumnStep(t, "IFEL(`TradeType` = \"Lifecycle event\",9999999999999999999999999,`TradeDateTime`) AS `TradeDateMin`"),
		{Operator: types.Sort, Configuration: `{"orderBy":[{"ascending":true,"columnName":"TradeDateTime"}]}`},
		{Operator: types.Aggregate, Configuration: `{"groupby":["RowId"],"select":[{"columns":["TradeDateMin"],"method":"minCol"}]}`},
	}
	in, err := conversion.ConvertToTypedDatav2(data, true, true, nil, true)
	require.NoError(t, err)
	defer in.Release()

	out, err := filtrify.Transformv2(in, steps, nil)
	require.NoError(t, err)
	defer out.Release()
	require.ElementsMatch(t, []string{
		"TradeDateMin=1778877000000|RowId=A",
		"TradeDateMin=10000000000000000000000000|RowId=B",
		"TradeDateMin=1768599000000|RowId=C",
	}, renderRows(rowsOf(t, out)))
}
