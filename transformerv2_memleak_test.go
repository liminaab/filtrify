//go:build duckdb_arrow

package filtrify_test

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/liminaab/filtrify"
	"github.com/liminaab/filtrify/test"
	"github.com/liminaab/filtrify/types"
)

// TestTransformv2DoesNotLeak runs whole pipelines through Transformv2 with a
// checked allocator and requires that releasing the input, the other sets and
// the result gives back every byte: Transformv2 releases each step's output once
// the next step has consumed it, and the operators follow the ownership contract
// on types.DataSetv2. See operatorv2/memleak_test.go for the per-operator cases.
func TestTransformv2DoesNotLeak(t *testing.T) {
	step := func(op types.TransformationOperatorType, config string) *types.TransformationStep {
		return &types.TransformationStep{Operator: op, Configuration: config}
	}
	pipeline := []*types.TransformationStep{
		step(types.Filter, `{"filterCriteria":{"criteria":{"field":"Quantity","operator":">","value":"0"}}}`),
		step(types.NewColumn, "{\"statement\": \"MULTIPLY(`Quantity`, 2) AS `Double`\"}"),
		step(types.NewColumn, "{\"statement\": \"CONCAT(`Instrument name`, '-', `Instrument Type`) AS `Label`\"}"),
		step(types.Sort, `{"orderBy":[{"columnName":"Double","ascending":false}]}`),
		step(types.Lookup, `{"targetDataset":"right","columns":[{"left":"Instrument name","right":"Instrument name"}],"targetDatasetFilters":{"Region":{"value":"Europe","filter":"{\"filterCriteria\":{\"criteria\":{\"field\":\"Region\",\"operator\":\"=\",\"value\":\"Europe\"}}}"}}}`),
		step(types.MappedValue, `{"mappedColumnName":"Instrument Type","newColumnName":"Mapped","targetData":[["Equity","EQ"],["Bill","BL"]]}`),
		step(types.CumulativeSum, `{"column":"Quantity","newColumnName":"Running"}`),
		step(types.JSON, `{"fields":["Label","Mapped"],"targetFieldName":"Obj"}`),
		step(types.ChangeColumnType, `{"columns":{"Double":{"targetType":3}}}`),
		step(types.RenameColumn, `{"columns":{"Double":"Twice","Running":"Total"}}`),
		step(types.RemoveColumn, `{"columns":["Exposure %","Twice"]}`),
		step(types.Aggregate, `{"groupby":["Instrument Type"],"select":[{"columns":["Quantity"],"method":"sumx"},{"columns":["Total"],"method":"last"}]}`),
	}

	for name, tc := range map[string]struct {
		steps   []*types.TransformationStep
		empty   bool
		wantErr bool
	}{
		"full pipeline":       {steps: pipeline},
		"group by pipeline":   {steps: []*types.TransformationStep{pipeline[1], step(types.GroupBy, `{"groupby":["Instrument Type"],"select":[{"columns":["Double"],"method":"sumx"}]}`)}},
		"no steps":            {steps: nil},
		"empty dataset":       {steps: pipeline, empty: true},
		"failing step midway": {steps: append(append([]*types.TransformationStep{}, pipeline[:4]...), step(types.NewColumn, "{\"statement\": \"`Quantity` AS `Quantity`\"}")), wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
			previous := types.Allocator
			types.Allocator = mem
			defer func() { types.Allocator = previous }()

			data := test.UAT1TestDataFormatted
			if tc.empty {
				data = data[:1]
			}
			in, err := filtrify.ConvertToTypedDatav2(data, true, true, true)
			if err != nil {
				t.Fatal(err)
			}
			right, err := filtrify.ConvertToTypedDatav2([][]string{
				{"Instrument name", "Region"},
				{"ERIC B SS Equity", "Europe"},
				{"AMZN US Equity", "America"},
			}, true, true, true)
			if err != nil {
				t.Fatal(err)
			}

			out, err := filtrify.Transformv2(in, tc.steps, map[string]*types.DataSetv2{"right": right})
			if tc.wantErr != (err != nil) {
				t.Fatalf("error = %v, want error %v", err, tc.wantErr)
			}
			if out != nil {
				out.Release()
			}
			in.Release()
			right.Release()
			mem.AssertSize(t, 0)
		})
	}
}

// TestTransformv2RowKeysDoNotLeak is TestTransformv2DoesNotLeak over keyed
// inputs, plus the row key API itself.
func TestTransformv2RowKeysDoNotLeak(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	previous := types.Allocator
	types.Allocator = mem
	defer func() { types.Allocator = previous }()

	in := keyedv2(t, test.UAT1TestDataFormatted, "row")
	right := keyedv2(t, keyedRight, "right")
	others := map[string]*types.DataSetv2{"right": right}

	for _, steps := range [][]*types.TransformationStep{
		keyedPipeline,
		append(append([]*types.TransformationStep{}, keyedPipeline...),
			stepOf(types.GroupBy, `{"groupby":["Instrument Type"],"select":[{"columns":["Quantity"],"method":"sumx"}]}`)),
		{stepOf(types.Aggregate, `{"groupby":["Instrument Type"],"select":[{"columns":["Quantity"],"method":"sumx"}]}`)},
		{stepOf(types.RenameColumn, `{"columns":{"Quantity":"`+types.RowKeyColumnName+`"}}`)}, // fails
	} {
		out, err := filtrify.Transformv2(in, steps, others)
		if err == nil {
			out.Release()
		}
	}

	user := in.WithoutRowKeys()
	again, err := user.WithRowKeysOf(in)
	if err != nil {
		t.Fatal(err)
	}
	b, err := again.SerializeToParquet()
	if err != nil {
		t.Fatal(err)
	}
	back, err := types.NewDataSetFromParquet(b)
	if err != nil {
		t.Fatal(err)
	}
	back.Release()
	again.Release()
	user.Release()

	in.Release()
	right.Release()
	mem.AssertSize(t, 0)
}
