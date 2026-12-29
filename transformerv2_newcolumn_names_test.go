//go:build duckdb_arrow

package filtrify_test

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/liminaab/filtrify"
	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/operatorv2"
	"github.com/liminaab/filtrify/types"
	"github.com/stretchr/testify/require"
)

// fxTransactions is the TRANSACTIONS driver's data of project 128 "Limina: FX",
// which carries FxRate before the project adds FXRate.
var fxTransactions = [][]string{
	{"InstrumentType", "FxSpotRate", "FxForwardRate", "FxRate", "Side"},
	{"FX Spot", "10.5", "", "10.4", "Buy"},
	{"FX Forward", "", "10.7", "10.6", "Sell"},
	{"FX Spot", "10.9", "", "10.8", "Sell"},
}

func newColumnStep(t *testing.T, statement string) *types.TransformationStep {
	t.Helper()
	config, err := json.Marshal(operatorv2.NewColumnConfiguration{Statement: statement})
	require.NoError(t, err)
	return &types.TransformationStep{Operator: types.NewColumn, Configuration: string(config)}
}

// TestNewColumnv2CaseVariantNameInARun pins a NewColumn step naming its column
// after an existing one in another case. v1 refuses that on its own, as v2 does,
// but runs consecutive plain NewColumn steps as one query that checks a name only
// against the run's own, so there the column is added next to the existing one,
// and later steps read each by its exact name. Project 128 relies on it. A name
// that is exactly an existing one is still refused: v1's run gives both columns the
// new values.
func TestNewColumnv2CaseVariantNameInARun(t *testing.T) {
	fxRate := "IFEL(`InstrumentType`==\"FX Spot\",`FxSpotRate`,\n" +
		"IFEL(`InstrumentType`==\"FX Forward\",`FxForwardRate`,\"\")\n) AS `FXRate`"
	sideConverter := "IFEL(`Side`==\"Buy\",1,IFEL(`Side`==\"Sell\",-1,\"\")) AS `SideConverter1`"
	firstOfEach := &types.TransformationStep{
		Operator: types.GroupBy,
		Configuration: `{"groupby":["InstrumentType"],"select":[` +
			`{"columns":["FXRate"],"method":"first"},{"columns":["FxRate"],"method":"first"}]}`,
	}

	tests := []struct {
		name      string
		steps     []*types.TransformationStep
		wantV1Err bool
		wantV2Err bool
		// a GroupBy's group order, and the order of the columns it does not group
		// by, is v1's map order, which differs from run to run
		anyOrder bool
	}{
		{
			name: "project 128 steps 11-12, then reading both",
			steps: []*types.TransformationStep{
				newColumnStep(t, fxRate),
				newColumnStep(t, sideConverter),
				newColumnStep(t, "MINUS(`FXRate`, `FxRate`) AS `Spread`"),
			},
		},
		{
			name:     "project 128 steps 11-12, then a group by (step 16)",
			steps:    []*types.TransformationStep{newColumnStep(t, fxRate), newColumnStep(t, sideConverter), firstOfEach},
			anyOrder: true,
		},
		{
			name:  "second in the run",
			steps: []*types.TransformationStep{newColumnStep(t, sideConverter), newColumnStep(t, fxRate)},
		},
		{
			name:      "on its own",
			steps:     []*types.TransformationStep{newColumnStep(t, fxRate)},
			wantV1Err: true,
			wantV2Err: true,
		},
		{
			name: "the same name exactly, in a run",
			steps: []*types.TransformationStep{
				newColumnStep(t, "`FxSpotRate` AS `FxRate`"), newColumnStep(t, sideConverter),
			},
			wantV2Err: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			v1In, err := conversion.ConvertToTypedData(fxTransactions, true, true, nil, true)
			require.NoError(t, err)
			v2In, err := conversion.ConvertToTypedDatav2(fxTransactions, true, true, nil, true)
			require.NoError(t, err)
			defer v2In.Release()

			outV1, errV1 := filtrify.Transform(v1In, tt.steps, nil)
			outV2, errV2 := filtrify.Transformv2(v2In, tt.steps, nil)
			if tt.wantV1Err {
				require.Error(t, errV1)
			} else {
				require.NoError(t, errV1)
			}
			if tt.wantV2Err {
				require.ErrorContains(t, errV2, "column already exists")
				return
			}
			require.NoError(t, errV2)
			defer outV2.Release()
			want, got := renderRows(outV1), renderRows(rowsOf(t, outV2))
			if tt.anyOrder {
				require.ElementsMatch(t, columnsInAnyOrder(want), columnsInAnyOrder(got))
				return
			}
			require.Equal(t, want, got)
		})
	}
}

// renderRows renders each row as its columns in order, name=value.
func renderRows(ds *types.DataSet) []string {
	var rows []string
	for _, r := range ds.Rows {
		parts := make([]string, 0, len(r.Columns))
		for _, c := range r.Columns {
			text := "<null>"
			if c.CellValue != nil && c.CellValue.DataType != types.NilType {
				text = c.CellValue.ToString()
			}
			parts = append(parts, c.ColumnName+"="+text)
		}
		rows = append(rows, strings.Join(parts, "|"))
	}
	return rows
}

// columnsInAnyOrder sorts the columns of each row renderRows rendered.
func columnsInAnyOrder(rows []string) []string {
	sorted := make([]string, len(rows))
	for i, r := range rows {
		parts := strings.Split(r, "|")
		slices.Sort(parts)
		sorted[i] = strings.Join(parts, "|")
	}
	return sorted
}
