package operatorv2

import (
	"fmt"

	"github.com/liminaab/filtrify/types"
)

// Row keys (types.RowKeyColumnName) are invisible to the operators: each one
// runs on its input without the key column, through one of the two helpers
// below, so no configuration can name it and no user column comes out next to
// it. Filter and Sort are the exceptions - they choose rows, so they carry the
// key column through their query / their Take themselves.

// keepRowKeys runs transform on dataset without its row keys and gives the
// result dataset's keys back, row for row - for an operator whose output rows
// are its input rows, in their order (v1 copies DataRow.Key across in each of
// them). The dataset's kind columns come back the same way (see
// kindColumnPrefix). The result is the caller's to release.
func keepRowKeys(dataset *types.DataSetv2, transform func(*types.DataSetv2) (*types.DataSetv2, error)) (*types.DataSetv2, error) {
	return keepRowKeysExcept(dataset, nil, transform)
}

// keepRowKeysExcept is keepRowKeys for an operator that consumes the kind
// columns of the columns in consumed: those are not given back.
func keepRowKeysExcept(dataset *types.DataSetv2, consumed map[string]bool, transform func(*types.DataSetv2) (*types.DataSetv2, error)) (*types.DataSetv2, error) {
	out, err := dropRowKeys(dataset, transform)
	if err != nil {
		return nil, err
	}
	if hasRowKeys(dataset) {
		keyed, err := out.WithRowKeysOf(dataset)
		out.Release()
		if err != nil {
			return nil, err
		}
		out = keyed
	}
	if !hasKindColumns(dataset) {
		return out, nil
	}
	defer out.Release()
	return withKindColumnsOf(out, dataset, consumed)
}

// dropRowKeys runs transform on dataset without its row keys and kind columns,
// and returns its result as it is: without keys - for an operator whose output
// rows are not input rows (Aggregate, GroupBy), whose results v1 leaves without
// keys. The result is the caller's to release.
func dropRowKeys(dataset *types.DataSetv2, transform func(*types.DataSetv2) (*types.DataSetv2, error)) (*types.DataSetv2, error) {
	if hasRowKeys(dataset) {
		dataset = dataset.WithoutRowKeys()
		defer dataset.Release()
	}
	if hasKindColumns(dataset) {
		dataset = WithoutKindColumns(dataset)
		defer dataset.Release()
	}
	out, err := transform(dataset)
	if err != nil {
		return nil, err
	}
	if hasRowKeys(out) {
		out.Release()
		return nil, fmt.Errorf("column name %q is reserved for row keys", types.RowKeyColumnName)
	}
	return out, nil
}

func hasRowKeys(ds *types.DataSetv2) bool {
	return ds != nil && ds.Table != nil && ds.HasRowKeys()
}

// withoutRowKeysAll returns sets with every dataset's row keys left out, and a
// release func for the datasets it made, their kind columns left out as well. A lookup reads the right-hand side's
// columns only, and its keys are not the result's - the result rows are the
// left ones.
func withoutRowKeysAll(sets map[string]*types.DataSetv2) (map[string]*types.DataSetv2, func()) {
	out := make(map[string]*types.DataSetv2, len(sets))
	var made []*types.DataSetv2
	for name, ds := range sets {
		if !hasRowKeys(ds) && !hasKindColumns(ds) {
			out[name] = ds
			continue
		}
		withoutKeys := ds.WithoutRowKeys()
		plain := WithoutKindColumns(withoutKeys)
		withoutKeys.Release()
		made = append(made, plain)
		out[name] = plain
	}
	return out, func() {
		for _, ds := range made {
			ds.Release()
		}
	}
}
