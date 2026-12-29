//go:build duckdb_arrow

package filtrify

// The v2 entry points sit behind the duckdb_arrow tag that operatorv2 requires,
// so the package still builds without it: a consumer of the v1 Transform API
// does not need the tag, cgo or DuckDB's native libraries.

import (
	"errors"
	"fmt"

	"github.com/liminaab/filtrify/operator"
	"github.com/liminaab/filtrify/operatorv2"

	"github.com/liminaab/filtrify/types"
)

var injectedOperatorsv2 = make(map[types.TransformationOperatorType]types.TransformationOperatorv2)

func getOperatorv2(step *types.TransformationStep) (types.TransformationOperatorv2, error) {

	switch step.Operator {
	case types.Filter:
		return &operatorv2.FilterOperator{}, nil
	case types.NewColumn:
		return &operatorv2.NewColumnOperatorv2{}, nil
	case types.Aggregate:
		return &operatorv2.AggregateOperator{}, nil
	case types.GroupBy:
		return &operatorv2.GroupByOperator{}, nil
	case types.Lookup:
		return &operatorv2.LookupOperator{}, nil
	case types.MappedValue:
		return &operatorv2.MappedValueOperator{}, nil
	case types.Sort:
		return &operatorv2.SortOperator{}, nil
	case types.RemoveColumn:
		return &operatorv2.RemoveColumnOperator{}, nil
	case types.RenameColumn:
		return &operatorv2.RenameColumnOperator{}, nil
	case types.ChangeColumnType:
		return &operatorv2.ChangeColumnTypeOperator{}, nil
	case types.JSON:
		return &operatorv2.JSONOperator{}, nil
	case types.CumulativeSum:
		return &operatorv2.CumulativeSumOperator{}, nil
	default:
		injectedOp, ok := injectedOperatorsv2[step.Operator]
		if !ok {
			return nil, fmt.Errorf("unknown operator %s", step.Operator)
		}
		return injectedOp, nil
	}

	return nil, errors.New("unknown operator")
}

func validateStepv2(step *types.TransformationStep) error {
	op, err := getOperatorv2(step)
	if err != nil {
		return err
	}
	state, err := op.ValidateConfiguration(step.Configuration)
	if err != nil {
		return err
	}
	if !state {
		return errors.New("invalid configuration")
	}

	return nil
}

func processTransformationv2(dataset *types.DataSetv2, step *types.TransformationStep, otherSets map[string]*types.DataSetv2, inRun bool) (*types.DataSetv2, error) {
	op, err := getOperatorv2(step)
	if err != nil {
		return nil, err
	}
	if newColumn, ok := op.(*operatorv2.NewColumnOperatorv2); ok {
		newColumn.InRun = inRun
		newColumn.WithKinds = true
	}
	state, err := op.ValidateConfiguration(step.Configuration)
	if err != nil {
		return nil, err
	}
	if !state {
		return nil, errors.New("invalid configuration")
	}
	if dataset.NumRows() == 0 {
		return dataset.Share(), nil
	}
	if _, injected := injectedOperatorsv2[step.Operator]; injected {
		// an injected operator sees the user's columns only
		dataset = operatorv2.WithoutKindColumns(dataset)
		defer dataset.Release()
	}
	transformedData, err := op.Transform(dataset, step.Configuration, otherSets)
	if err != nil {
		return nil, err
	}

	return transformedData, nil
}

func InjectOperatorv2(operatorCode types.TransformationOperatorType, operator types.TransformationOperatorv2) {
	injectedOperatorsv2[operatorCode] = operator
}

// InjectSQLFunctionv2 makes a Go function callable by name from the NewColumn
// statements Transformv2 runs - the v2 counterpart of InjectSQLFunction, which
// injects a qlbridge function into v1. It is registered with DuckDB as a scalar
// UDF (duckdb-go's RegisterScalarUDF) on every connection a NewColumn query
// opens. See operatorv2.SQLFunction for how arguments and the result are typed.
func InjectSQLFunctionv2(name string, f operatorv2.SQLFunction) error {
	return operatorv2.RegisterSQLFunction(name, f)
}

// Transformv2 applies transformations to dataset in order and returns the
// result, which the caller owns and must Release - including when it is the
// input itself, handed back unchanged (an empty dataset, no steps): the caller
// releases dataset and the result independently. Neither dataset nor otherSets
// is released here.
//
// Each step's output is the next step's input and is released as soon as that
// step has run, so a pipeline holds at most two tables at a time rather than
// one per step. An injected operator has to follow the same contract as the
// built-in ones (see types.DataSetv2): never release its input, and return a
// reference the caller owns.
//
// Row keys (types.RowKeyColumnName, set with DataSetv2.WithRowKeys) go through
// the built-in operators the way v1 carries DataRow.Key - see RowKeyColumnName
// for which keep them. An injected operator gets the dataset with its key
// column as it is and decides for itself.
func Transformv2(dataset *types.DataSetv2, transformations []*types.TransformationStep, otherSets map[string]*types.DataSetv2) (*types.DataSetv2, error) {
	if dataset == nil || dataset.Table == nil {
		return nil, errors.New("cannot transform a nil dataset")
	}
	newData := dataset.Share()
	if dataset.NumRows() == 0 {
		return newData, nil
	}

	// v1 runs consecutive plain NewColumn steps as one query, which checks the new
	// names differently (see NewColumnOperatorv2.InRun); runLeft counts down the
	// steps of such a run.
	runLeft := 0
	for i, ts := range transformations {
		if runLeft == 0 && ts.Operator == types.NewColumn {
			if _, statements := operator.CollectNewColumnBatch(transformations[i:]); len(statements) > 1 {
				runLeft = len(statements)
			}
		}
		next, err := processTransformationv2(newData, ts, otherSets, runLeft > 0)
		runLeft = max(runLeft-1, 0)
		newData.Release()
		if err != nil {
			return nil, fmt.Errorf("could not apply transformation: %s (%s operator, step %d)", err.Error(), ts.Operator.String(), i)
		}
		newData = next
	}

	// Kind columns are operatorv2's own and never leave a run (see
	// operatorv2.WithoutKindColumns).
	defer newData.Release()
	return operatorv2.WithoutKindColumns(newData), nil
}

func ValidateConfigurationv2(transformations []*types.TransformationStep) error {
	var err error
	for i, ts := range transformations {
		err = validateStepv2(ts)
		if err != nil {
			return fmt.Errorf("could not apply transformation: %s (%s operator, step %d)", err.Error(), ts.Operator.String(), i)
		}
	}

	return nil
}
