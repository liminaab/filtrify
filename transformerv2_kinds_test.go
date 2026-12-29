//go:build duckdb_arrow

package filtrify_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/liminaab/filtrify"
	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/operator"
	"github.com/liminaab/filtrify/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMixedIfelKindsMatchV1 covers the kind column a NewColumn IFEL with branches
// of different types carries (operatorv2's kindColumnPrefix): later steps keep
// it with its rows, ChangeColumnType converts each row from the type v1 gave it,
// and it never shows up in a result.
func TestMixedIfelKindsMatchV1(t *testing.T) {
	t.Parallel()
	data := [][]string{
		{"Class", "Text", "Price", "Count", "Other"},
		{"FX", "3.442700", "1.5", "7", "a"},
		{"Bond", "", "0.02135", "8", "b"},
		{"Equity", "", "43.66", "9", "c"},
		{"Equity", "", "1234.5", "10", "d"},
	}
	ifel := newColumnStepV1Compat(t, "IFEL(`Class`==\"FX\",`Text`,IFEL(`Class`==\"Bond\",`Price`,`Count`)) AS `Mixed`")
	sixDecimals := &types.TransformationStep{Operator: types.ChangeColumnType, Configuration: `{"columns":{"Mixed":` +
		`{"targetType":3,"stringNumericConfiguration":{"decimalSymbol":",","thousandSeperator":"","numberOfDecimals":6}}}}`}
	toDouble := &types.TransformationStep{Operator: types.ChangeColumnType, Configuration: `{"columns":{"Mixed":` +
		`{"targetType":4,"stringNumericConfiguration":{"decimalSymbol":".","thousandSeperator":"","numberOfDecimals":0}}}}`}
	sortDesc := &types.TransformationStep{Operator: types.Sort, Configuration: `{"orderBy":[{"ascending":false,"columnName":"Count"}]}`}
	filterB, err := json.Marshal(operator.FilterConfiguration{FilterCriteria: &operator.FilterCriteria{
		Criteria: &operator.Criteria{FieldName: "Other", Operator: "!=", Value: "c"}}})
	require.NoError(t, err)
	filter := &types.TransformationStep{Operator: types.Filter, Configuration: string(filterB)}
	rename := &types.TransformationStep{Operator: types.RenameColumn, Configuration: `{"columns":{"Other":"Renamed"}}`}
	lookup := &types.TransformationStep{Operator: types.Lookup, Configuration: `{"targetDataset":"right","columns":[` +
		`{"left":"Class","right":"Class"}],"selectedColumns":["Label"],"removeRightMatchColumn":false,"removeRightDatasetPrefix":true}`}
	right := [][]string{{"Class", "Label"}, {"FX", "fx"}, {"Bond", "bond"}}

	for name, steps := range map[string][]*types.TransformationStep{
		"only the IFEL":              {ifel},
		"to String, 6 decimals":      {ifel, sixDecimals},
		"to Double":                  {ifel, toDouble},
		"sorted, then converted":     {ifel, sortDesc, sixDecimals},
		"filtered, then converted":   {ifel, filter, sixDecimals},
		"another column renamed":     {ifel, rename, sixDecimals},
		"looked up, then converted":  {ifel, lookup, sixDecimals},
		"converted twice":            {ifel, sixDecimals, toDouble},
		"sorted and filtered, twice": {ifel, sortDesc, filter, sortDesc, sixDecimals},
	} {
		for _, keyed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/row keys=%v", name, keyed), func(t *testing.T) {
				t.Parallel()
				v1In, err := conversion.ConvertToTypedData(data, true, true, nil, true)
				require.NoError(t, err)
				v2In, err := conversion.ConvertToTypedDatav2(data, true, true, nil, true)
				require.NoError(t, err)
				defer v2In.Release()
				if keyed {
					keys := make([]*string, v2In.NumRows())
					for i := range keys {
						k := fmt.Sprintf("k%d", i)
						keys[i] = &k
						v1In.Rows[i].Key = &k
					}
					withKeys, err := v2In.WithRowKeys(keys)
					require.NoError(t, err)
					defer withKeys.Release()
					v2In = withKeys
				}
				rightV1, err := conversion.ConvertToTypedData(right, true, true, nil, true)
				require.NoError(t, err)
				rightV2, err := conversion.ConvertToTypedDatav2(right, true, true, nil, true)
				require.NoError(t, err)
				defer rightV2.Release()

				outV1, err := filtrify.Transform(v1In, steps, map[string]*types.DataSet{"right": rightV1})
				require.NoError(t, err)
				outV2, err := filtrify.Transformv2(v2In, steps, map[string]*types.DataSetv2{"right": rightV2})
				require.NoError(t, err)
				defer outV2.Release()

				for i := range outV2.NumCols() {
					assert.False(t, strings.HasPrefix(outV2.Column(int(i)).Name(), "reserved_limina_kind"),
						"column %q is not user data", outV2.Column(int(i)).Name())
				}
				assert.Equal(t, renderCellsV1Compat(outV1, false), renderCellsV1Compat(rowsOf(t, outV2), false))
				if keyed {
					var want []string
					for _, r := range outV1.Rows {
						want = append(want, *r.Key)
					}
					var got []string
					for _, k := range outV2.RowKeys() {
						got = append(got, *k)
					}
					assert.Equal(t, want, got, "row keys")
				}
			})
		}
	}
}
