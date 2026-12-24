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

func TestRenameColumnv2(t *testing.T) {
	data, err := filtrify.ConvertToTypedDatav2(test.UAT1TestDataFormatted, true, true, true)
	if err != nil {
		assert.NoError(t, err, "basic data conversion failed")
	}

	conf := &operatorv2.RenameColumnConfiguration{
		Columns: map[string]string{"Quantity": "renamedQuantity"},
	}
	b1, err := json.Marshal(conf)
	if err != nil {
		panic(err.Error())
	}
	step := &types.TransformationStep{
		Operator:      types.RenameColumn,
		Configuration: string(b1),
	}

	newDatav2, err := filtrify.Transformv2(data, []*types.TransformationStep{step}, nil)
	if err != nil {
		assert.NoError(t, err, "rename column operation failed")
	}
	assert.NotNil(t, newDatav2)

	newData := rowsOf(t, newDatav2)
	for _, row := range newData.Rows {
		for _, col := range row.Columns {
			for oldName := range conf.Columns {
				assert.NotEqual(t, col.ColumnName, oldName)
			}
		}
	}
}

// See the note on TestRemoveColumnv2WithRowKey: a v2 dataset has no per-row key,
// so the key half of v1's TestRenameColumnWithRowKey has nothing to assert on and
// the rest of it is TestRenameColumnv2.
// TestRenameColumnv2WithRowKey is v1's TestRenameColumnWithRowKey. That test is v1's TestRenameColumn with a
// key put on every input row and an assertion that every output row still has
// one; transformation and assertions are otherwise identical. A v2 table has no
// per-row keys (see rowsOf), so the key half has nothing to port and what is
// left is exactly TestRenameColumnv2.
// TestRenameColumnv2WithRowKey is v1's TestRenameColumnWithRowKey scenario: the same steps over the
// same keyed data, with every result row's key compared to v1's.
func TestRenameColumnv2WithRowKey(t *testing.T) {
	TestRenameColumnv2(t)

	out := assertRowKeysLikeV1(t, test.UAT1TestDataFormatted, []*types.TransformationStep{
		stepOf(types.RenameColumn, `{"columns":{"Quantity":"renamedQuantity"}}`),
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
