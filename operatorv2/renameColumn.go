package operatorv2

import (
	"encoding/json"
	"errors"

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
// nothing to rename. Like v1, a rename onto the name of a column that is kept
// as it is leaves two columns of that name.
func (t *RenameColumnOperator) Transform(dataset *types.DataSetv2, config string, _ map[string]*types.DataSetv2) (*types.DataSetv2, error) {
	typedConfig, err := t.buildConfiguration(config)
	if err != nil {
		return nil, err
	}
	return keepRowKeys(dataset, func(dataset *types.DataSetv2) (*types.DataSetv2, error) {
		return rebuildColumns(dataset, func(name string) (string, bool) {
			if newName, ok := typedConfig.Columns[name]; ok {
				return newName, true
			}
			return name, true
		}), nil
	})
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
