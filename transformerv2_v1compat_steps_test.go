//go:build duckdb_arrow

package filtrify_test

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/liminaab/filtrify"
	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/operator"
	"github.com/liminaab/filtrify/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTransformV1CompatSteps runs whole step lists through Transform (v1) and
// Transformv2 over the same input and requires v1's rows. Each list is a chain
// prod projects run, so a difference one operator leaves for the next shows up
// where it reaches the output.
func TestTransformV1CompatSteps(t *testing.T) {
	t.Parallel()
	data := [][]string{
		{"InstrumentClass", "InstrumentType", "Currency", "AcquiredPriceAverageBalance", "QuotedPrice", "Quantity", "Portfolio", "When"},
		{"FX (Spot/Forward)", "FX Forward", "SEK", "3.4427", "3.4427", "100", "A", "2024-03-05T23:30:00Z"},
		{"Equity", "Stock", "GBP", "", "1234.5", "10", "A", "2024-03-05T23:30:00Z"},
		{"Bond", "Bond", "EUR", "", "2.135", "1000", "B", "2024-06-30T00:00:00Z"},
		{"Equity", "Stock", "USD", "", "4366", "-5", "B", "2024-12-31T22:30:00Z"},
		{"Equity", "Total Return Swap", "GBP", "", "68.86", "7", "A", ""},
		{"Equity", "Stock", "", "", "", "", "C", ""},
	}
	price := newColumnStepV1Compat(t, "IFEL(`InstrumentClass`==\"FX (Spot/Forward)\",`AcquiredPriceAverageBalance`,"+
		"IFEL(`InstrumentType`!=\"Total Return Swap\" AND `Currency`=\"GBP\",`QuotedPrice`,MULTIPLY(`QuotedPrice`,0.01))) AS `_Price`")
	sixDecimals := func(column string) *types.TransformationStep {
		return &types.TransformationStep{Operator: types.ChangeColumnType, Configuration: fmt.Sprintf(
			`{"columns":{%q:{"targetType":3,"stringNumericConfiguration":{"decimalSymbol":".","thousandSeperator":"","numberOfDecimals":6}}}}`, column)}
	}
	toDouble := func(column string) *types.TransformationStep {
		return &types.TransformationStep{Operator: types.ChangeColumnType, Configuration: fmt.Sprintf(
			`{"columns":{%q:{"targetType":4,"stringNumericConfiguration":{"decimalSymbol":".","thousandSeperator":"","numberOfDecimals":0}}}}`, column)}
	}
	sortBy := func(column string, ascending bool) *types.TransformationStep {
		return &types.TransformationStep{Operator: types.Sort, Configuration: fmt.Sprintf(
			`{"orderBy":[{"ascending":%v,"columnName":%q}]}`, ascending, column)}
	}
	filterOn := func(field, op, value string) *types.TransformationStep {
		b, err := json.Marshal(operator.FilterConfiguration{FilterCriteria: &operator.FilterCriteria{
			Criteria: &operator.Criteria{FieldName: field, Operator: op, Value: value}}})
		require.NoError(t, err)
		return &types.TransformationStep{Operator: types.Filter, Configuration: string(b)}
	}
	groupBy := &types.TransformationStep{Operator: types.GroupBy, Configuration: `{"groupby":["Portfolio"],"select":[` +
		`{"columns":["Quantity"],"method":"sumx"},{"columns":["_Price"],"method":"first"}]}`}
	aggregate := &types.TransformationStep{Operator: types.Aggregate, Configuration: `{"groupby":["Portfolio"],"select":[` +
		`{"columns":["Quantity"],"method":"sumx"},{"columns":["_Price"],"method":"first"}]}`}

	for name, tc := range map[string]struct {
		steps    []*types.TransformationStep
		anyOrder bool
	}{
		"prod _Price chain": {steps: []*types.TransformationStep{
			sixDecimals("AcquiredPriceAverageBalance"), price, sixDecimals("_Price")}},
		"_Price, sort, filter": {steps: []*types.TransformationStep{
			sixDecimals("AcquiredPriceAverageBalance"), price, sixDecimals("_Price"),
			sortBy("Quantity", true), filterOn("Currency", "!=", "USD")}},
		"_Price, sort, filter, group by": {anyOrder: true, steps: []*types.TransformationStep{
			sixDecimals("AcquiredPriceAverageBalance"), price, sixDecimals("_Price"),
			sortBy("Quantity", false), filterOn("Currency", "!=", "USD"), groupBy}},
		"text quantity summed by group by": {anyOrder: true, steps: []*types.TransformationStep{
			sixDecimals("AcquiredPriceAverageBalance"), price, groupBy}},
		"text quantity summed by aggregate": {anyOrder: true, steps: []*types.TransformationStep{
			sixDecimals("AcquiredPriceAverageBalance"), price, aggregate}},
		"text quantity made a number, then summed": {anyOrder: true, steps: []*types.TransformationStep{
			sixDecimals("AcquiredPriceAverageBalance"), price, toDouble("Quantity"), groupBy}},
		"filter a number held as text": {steps: []*types.TransformationStep{
			filterOn("Quantity", ">", "50")}},
		"sort a number held as text": {steps: []*types.TransformationStep{
			sortBy("Quantity", true)}},
	} {
		for _, convertNumbers := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/convertNumbers=%v", name, convertNumbers), func(t *testing.T) {
				t.Parallel()
				v1In, err := conversion.ConvertToTypedData(data, true, true, nil, convertNumbers)
				require.NoError(t, err)
				v2In, err := conversion.ConvertToTypedDatav2(data, true, true, nil, convertNumbers)
				require.NoError(t, err)
				defer v2In.Release()

				outV1, errV1 := filtrify.Transform(v1In, tc.steps, map[string]*types.DataSet{})
				outV2, errV2 := filtrify.Transformv2(v2In, tc.steps, map[string]*types.DataSetv2{})
				if errV1 != nil || errV2 != nil {
					require.Equal(t, errV1 == nil, errV2 == nil, "v1 error: %v\nv2 error: %v", errV1, errV2)
					return
				}
				defer outV2.Release()

				// After a GroupBy rows and columns come in any order (C7, accepted)
				want, got := renderCellsV1Compat(outV1, tc.anyOrder), renderCellsV1Compat(rowsOf(t, outV2), tc.anyOrder)
				if tc.anyOrder {
					assert.ElementsMatch(t, want, got)
					return
				}
				assert.Equal(t, want, got)
			})
		}
	}
}

func newColumnStepV1Compat(t *testing.T, statement string) *types.TransformationStep {
	b, err := json.Marshal(map[string]string{"statement": statement, "groupBy": ""})
	require.NoError(t, err)
	return &types.TransformationStep{Operator: types.NewColumn, Configuration: string(b)}
}

// renderCellsV1Compat renders each row as its columns, name=text - in order, or
// sorted by name when anyColumnOrder - with the text exportmanager writes: a null
// is empty, and a timestamp is written in UTC, as v2 holds every timestamp
// (prod-compat-findings.md, Decisions).
func renderCellsV1Compat(ds *types.DataSet, anyColumnOrder bool) []string {
	rows := make([]string, 0, len(ds.Rows))
	for _, r := range ds.Rows {
		parts := make([]string, 0, len(r.Columns))
		for _, c := range r.Columns {
			text := ""
			if c.CellValue != nil && c.CellValue.DataType != types.NilType {
				text = c.CellValue.ToString()
				if c.CellValue.DataType == types.TimestampType {
					text = c.CellValue.TimestampValue.UTC().Format(time.RFC3339)
				}
			}
			parts = append(parts, c.ColumnName+"="+text)
		}
		if anyColumnOrder {
			sort.Strings(parts)
		}
		rows = append(rows, strings.Join(parts, "|"))
	}
	return rows
}
