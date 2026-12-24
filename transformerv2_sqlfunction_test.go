//go:build duckdb_arrow

package filtrify_test

import (
	"testing"
	"time"

	"github.com/liminaab/filtrify"
	"github.com/liminaab/filtrify/operatorv2"
	"github.com/liminaab/filtrify/test"
	"github.com/liminaab/filtrify/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestInjectSQLFunctionv2 injects a Go function the way a service does at
// start-up and calls it from a NewColumn step run by Transformv2.
func TestInjectSQLFunctionv2(t *testing.T) {
	require.NoError(t, filtrify.InjectSQLFunctionv2("plusweeks", operatorv2.SQLFunction{
		Args:   []types.CellDataType{types.NilType, types.LongType},
		Result: types.TimestampType,
		Fn: func(args []any) (any, error) {
			start, ok := args[0].(time.Time)
			if !ok {
				return nil, nil
			}
			return start.AddDate(0, 0, 7*int(args[1].(int64))), nil
		},
	}))
	defer operatorv2.UnregisterSQLFunction("plusweeks")

	ds, err := filtrify.ConvertToTypedDatav2(test.UAT1TestDataFormatted, true, true, true)
	require.NoError(t, err)
	defer ds.Release()

	out, err := filtrify.Transformv2(ds, []*types.TransformationStep{{
		Operator:      types.NewColumn,
		Configuration: "{\"statement\": \"PLUSWEEKS(`Active From`, 2) AS `Later`\"}",
	}}, nil)
	require.NoError(t, err)
	defer out.Release()

	rows := rowsOf(t, out)
	for i, r := range rows.Rows {
		from := test.GetColumn(r, "Active From")
		later := test.GetColumn(r, "Later")
		require.NotNil(t, later, "row %d has no Later column", i)
		assert.Equal(t, types.TimestampType, later.CellValue.DataType)
		assert.True(t, from.CellValue.TimestampValue.AddDate(0, 0, 14).Equal(later.CellValue.TimestampValue), "row %d", i)
	}

	// a built-in name cannot be taken over
	assert.Error(t, filtrify.InjectSQLFunctionv2("round", operatorv2.SQLFunction{
		Args: []types.CellDataType{types.DoubleType}, Result: types.DoubleType,
		Fn: func(args []any) (any, error) { return args[0], nil },
	}))
}
