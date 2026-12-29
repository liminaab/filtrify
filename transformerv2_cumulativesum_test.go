//go:build duckdb_arrow

package filtrify_test

import (
	"encoding/json"
	"testing"

	"github.com/liminaab/filtrify"
	"github.com/liminaab/filtrify/operatorv2"
	"github.com/liminaab/filtrify/test"
	"github.com/liminaab/filtrify/types"
	"github.com/stretchr/testify/assert"
)

func TestBasicCumulativeSumv2(t *testing.T) {
	ds, err := filtrify.ConvertToTypedDatav2(test.UAT2TestDataFormatted, true, true, true)
	if err != nil {
		assert.NoError(t, err, "basic data conversion failed")
	}

	conf := &operatorv2.CumulativeSumConfiguration{
		Column:        "Quantity",
		NewColumnName: "Test Column",
	}
	b1, err := json.Marshal(conf)
	if err != nil {
		panic(err.Error())
	}

	newColStep1 := &types.TransformationStep{
		Operator:      types.CumulativeSum,
		Configuration: string(b1),
	}

	newDatav2, err := filtrify.Transformv2(ds, []*types.TransformationStep{newColStep1}, nil)
	if err != nil {
		assert.NoError(t, err, "filter operation failed")
	}
	// one header - 2 for filtered out rows
	assert.Len(t, rowsOf(t, newDatav2).Rows, int(ds.NumRows()), "Basic cumulative sum operation failed. invalid number of rows")

	newData := rowsOf(t, newDatav2)
	expectedSum := 0.0
	for _, r := range newData.Rows {
		newCol := test.GetColumn(r, "Test Column")
		assert.NotNil(t, newCol, "test column was not found")
		instTypeCol := test.GetColumn(r, "Quantity")
		assert.NotNil(t, instTypeCol, "column was not found")
		assert.Equal(t, types.DoubleType, newCol.CellValue.DataType, "new column wasn't copied")
		expectedSum += instTypeCol.CellValue.DoubleValue
		assert.Equal(t, expectedSum, newCol.CellValue.DoubleValue, "new column wasn't copied properly")
	}
}

// See the note on TestRemoveColumnv2WithRowKey: a v2 dataset has no per-row key,
// so what is left of v1's TestBasicCumulativeSumWithRowKey is
// TestBasicCumulativeSumv2.
// TestBasicCumulativeSumv2WithRowKey is v1's TestBasicCumulativeSumWithRowKey. That test is v1's TestBasicCumulativeSum with a
// key put on every input row and an assertion that every output row still has
// one; transformation and assertions are otherwise identical. A v2 table has no
// per-row keys (see rowsOf), so the key half has nothing to port and what is
// left is exactly TestBasicCumulativeSumv2.
// TestBasicCumulativeSumv2WithRowKey is v1's TestBasicCumulativeSumWithRowKey scenario: the same steps over the
// same keyed data, with every result row's key compared to v1's.
func TestBasicCumulativeSumv2WithRowKey(t *testing.T) {
	TestBasicCumulativeSumv2(t)

	out := assertRowKeysLikeV1(t, test.UAT2TestDataFormatted, []*types.TransformationStep{
		stepOf(types.CumulativeSum, `{"column":"Quantity","newColumnName":"Test Column"}`),
	}, nil)
	defer out.Release()
	for _, r := range rowsOf(t, out).Rows {
		if r.Key == nil {
			continue // a row the input gave no key
		}
		assert.Regexp(t, `^row-\d+$`, *r.Key)
	}
	assert.True(t, out.HasRowKeys())
}
