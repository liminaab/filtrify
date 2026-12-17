package operatorv2

import (
	"encoding/json"
	"errors"

	_ "github.com/araddon/qlbridge/qlbdriver"
	"github.com/liminaab/filtrify/types"
)

type RemoveColumnOperator struct {
}

type RemoveColumnConfiguration struct {
	Columns []string `json:"columns"`
}

// TransformWithConfig drops every column whose name is listed, in one pass
// over the columns, as v1 does: a listed name the dataset does not have, or one
// listed twice, is simply nothing to drop.
func (t *RemoveColumnOperator) TransformWithConfig(dataset *types.DataSetv2, typedConfig *RemoveColumnConfiguration, _ map[string]*types.DataSetv2) (*types.DataSetv2, error) {
	remove := make(map[string]bool, len(typedConfig.Columns))
	for _, c := range typedConfig.Columns {
		remove[c] = true
	}
	return keepRowKeys(dataset, func(dataset *types.DataSetv2) (*types.DataSetv2, error) {
		return rebuildColumns(dataset, func(name string) (string, bool) {
			return name, !remove[name]
		}), nil
	})
}

func (t *RemoveColumnOperator) Transform(dataset *types.DataSetv2, config string, _ map[string]*types.DataSetv2) (*types.DataSetv2, error) {
	typedConfig, err := t.buildConfiguration(config)
	if err != nil {
		return nil, err
	}
	return t.TransformWithConfig(dataset, typedConfig, nil)
}

func (t *RemoveColumnOperator) buildConfiguration(config string) (*RemoveColumnConfiguration, error) {
	if len(config) < 1 {
		return nil, errors.New("invalid configuration")
	}
	// config is a json declaration of our field configuration
	typedConfig := RemoveColumnConfiguration{}
	err := json.Unmarshal([]byte(config), &typedConfig)
	if err != nil {
		return nil, err
	}

	if len(typedConfig.Columns) < 1 {
		return nil, errors.New("missing columns in removecolumn configuration")
	}

	return &typedConfig, nil
}

func (t *RemoveColumnOperator) ValidateConfiguration(config string) (bool, error) {
	typedConfig, err := t.buildConfiguration(config)
	return typedConfig != nil, err
}
