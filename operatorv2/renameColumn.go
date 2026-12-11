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

func (t *RenameColumnOperator) Transform(dataset *types.DataSetv2, config string, _ map[string]*types.DataSetv2) (*types.DataSetv2, error) {
	typedConfig, err := t.buildConfiguration(config)
	if err != nil {
		return nil, err
	}
	// Each RenameColumn builds a new table, so every one but the last is an
	// intermediate this function owns and has to give back. The caller's
	// dataset is never released here.
	result := dataset.Share()
	for oldColName, newColName := range typedConfig.Columns {
		next, err := result.RenameColumn(oldColName, newColName)
		result.Release()
		if err != nil {
			return nil, err
		}
		result = next
	}
	return result, nil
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
