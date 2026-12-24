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
// them). The result is the caller's to release.
func keepRowKeys(dataset *types.DataSetv2, transform func(*types.DataSetv2) (*types.DataSetv2, error)) (*types.DataSetv2, error) {
	out, err := dropRowKeys(dataset, transform)
	if err != nil || !hasRowKeys(dataset) {
		return out, err
	}
	defer out.Release()
	return out.WithRowKeysOf(dataset)
}

// dropRowKeys runs transform on dataset without its row keys and returns its
// result as it is: without keys - for an operator whose output rows are not
// input rows (Aggregate, GroupBy), whose results v1 leaves without keys. The
// result is the caller's to release.
func dropRowKeys(dataset *types.DataSetv2, transform func(*types.DataSetv2) (*types.DataSetv2, error)) (*types.DataSetv2, error) {
	if hasRowKeys(dataset) {
		dataset = dataset.WithoutRowKeys()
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
// release func for the datasets it made. A lookup reads the right-hand side's
// columns only, and its keys are not the result's - the result rows are the
// left ones.
func withoutRowKeysAll(sets map[string]*types.DataSetv2) (map[string]*types.DataSetv2, func()) {
	out := make(map[string]*types.DataSetv2, len(sets))
	var made []*types.DataSetv2
	for name, ds := range sets {
		if !hasRowKeys(ds) {
			out[name] = ds
			continue
		}
		plain := ds.WithoutRowKeys()
		made = append(made, plain)
		out[name] = plain
	}
	return out, func() {
		for _, ds := range made {
			ds.Release()
		}
	}
}
