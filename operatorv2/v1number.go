//go:build duckdb_arrow

package operatorv2

import (
	"math"
	"strconv"

	"github.com/araddon/qlbridge/value"
	"github.com/liminaab/filtrify/types"
)

// v1NumberFunc is the internal function that reads a text as a number the way
// v1's numeric aggregators do (qlbridge's StringToFloat64: Go's float syntax,
// retried without "$", "£", "€", "," and spaces). Text that is no number, and
// NaN, are null.
const v1NumberFunc = newColumnFuncPrefix + "v1number"

func init() {
	f := SQLFunction{
		Args:   []types.CellDataType{types.StringType},
		Result: types.DoubleType,
		Fn: func(args []any) (any, error) {
			text, ok := args[0].(string)
			if !ok {
				return nil, nil
			}
			v, ok := value.StringToFloat64(text)
			if !ok || math.IsNaN(v) {
				return nil, nil
			}
			return v, nil
		},
	}
	if err := checkSQLFunction(v1NumberFunc, f); err != nil {
		panic(err)
	}
	sqlFunctions[v1NumberFunc] = f
}

// v1DoubleTextFunc is the internal function that writes a float the way v1
// writes a Double cell (strconv's 'f' format, as few digits as it takes). A
// GroupBy over a text column puts its aggregates into that text column, where v1
// holds them as Double cells.
const v1DoubleTextFunc = newColumnFuncPrefix + "v1double"

func init() {
	f := SQLFunction{
		Args:   []types.CellDataType{types.DoubleType},
		Result: types.StringType,
		Fn: func(args []any) (any, error) {
			v, ok := args[0].(float64)
			if !ok {
				return nil, nil
			}
			return strconv.FormatFloat(v, 'f', -1, 64), nil
		},
	}
	if err := checkSQLFunction(v1DoubleTextFunc, f); err != nil {
		panic(err)
	}
	sqlFunctions[v1DoubleTextFunc] = f
}
