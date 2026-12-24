package operatorv2

import (
	"encoding/json"
	"errors"
	"fmt"

	_ "github.com/araddon/qlbridge/qlbdriver"
	"github.com/liminaab/filtrify/types"
)

type RenameColumnOperator struct {
}

type RenameColumnConfiguration struct {
	Columns map[string]string `json:"columns"`
}

// Transform renames columns in one pass over the original names, as v1 does:
// every rename looks up the column's name before any rename happened, so a swap
// (a→b, b→a) and a chain (a→b, b→c) both mean the same thing whatever order the
// configuration's map is read in, and a name the dataset does not have is
// nothing to rename.
//
// Unlike v1, a rename may not produce a name another column ends up with -
// onto a column that is kept as it is, or two columns onto one name. v1 leaves
// two columns of that name, and every operator after it that resolves a column
// by name then picks one of them, not necessarily the one meant.
func (t *RenameColumnOperator) Transform(dataset *types.DataSetv2, config string, _ map[string]*types.DataSetv2) (*types.DataSetv2, error) {
	typedConfig, err := t.buildConfiguration(config)
	if err != nil {
		return nil, err
	}
	rename := func(name string) (string, bool) {
		if newName, ok := typedConfig.Columns[name]; ok {
			return newName, true
		}
		return name, true
	}
	return keepRowKeys(dataset, func(dataset *types.DataSetv2) (*types.DataSetv2, error) {
		if err := checkRenamedNamesAreUnique(dataset, typedConfig.Columns); err != nil {
			return nil, err
		}
		return rebuildColumns(dataset, rename), nil
	})
}

// checkRenamedNamesAreUnique fails when a renamed column would share its new
// name with any other column. Names the input already repeats are left alone:
// the conversion keeps a repeated header as it is, and this operator did not
// make it.
func checkRenamedNamesAreUnique(dataset *types.DataSetv2, renames map[string]string) error {
	count := make(map[string]int, dataset.NumCols())
	for i := range dataset.NumCols() {
		name := dataset.Column(int(i)).Name()
		if newName, ok := renames[name]; ok {
			name = newName
		}
		count[name]++
	}
	for i := range dataset.NumCols() {
		oldName := dataset.Column(int(i)).Name()
		if newName, ok := renames[oldName]; ok && count[newName] > 1 {
			return fmt.Errorf("cannot rename column “%s” to “%s”: another column already has that name", oldName, newName)
		}
	}
	return nil
}

func (t *RenameColumnOperator) buildConfiguration(config string) (*RenameColumnConfiguration, error) {
	if len(config) < 1 {
		return nil, errors.New("invalid configuration")
	}
	// config is a json declaration of our field configuration
	typedConfig := RenameColumnConfiguration{}
	err := json.Unmarshal([]byte(config), &typedConfig)
	if err != nil {
		return nil, err
	}

	if len(typedConfig.Columns) < 1 {
		return nil, errors.New("missing columns in removecolumn configuration")
	}

	return &typedConfig, nil
}

func (t *RenameColumnOperator) ValidateConfiguration(config string) (bool, error) {
	typedConfig, err := t.buildConfiguration(config)
	return typedConfig != nil, err
}
