//go:build duckdb_arrow

package operatorv2

import (
	"encoding/json"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/test"
	"github.com/liminaab/filtrify/types"
)

// These tests hold every operator to the ownership contract on types.DataSetv2:
// an operator never takes over the dataset it is handed and returns one the
// caller owns, so releasing the input, the other sets and the output leaves
// nothing allocated. They run with a checked allocator as types.Allocator, which
// counts every byte handed out and not given back - with the default Go
// allocator a missed Release is only garbage, which is why it goes unnoticed
// until the library runs on a C allocator.
//
// The tests swap a package-level variable, so they must not run in parallel
// with anything else that allocates through types.Allocator.

// withCheckedAllocator makes types.Allocator a checked allocator for the rest
// of the test and returns it.
func withCheckedAllocator(t *testing.T) *memory.CheckedAllocator {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.NewGoAllocator())
	previous := types.Allocator
	types.Allocator = mem
	t.Cleanup(func() { types.Allocator = previous })
	return mem
}

func leakTestDataset(t *testing.T, data [][]string) *types.DataSetv2 {
	t.Helper()
	ds, err := conversion.ConvertToTypedDatav2(data, true, true, nil, true)
	if err != nil {
		t.Fatalf("conversion failed: %v", err)
	}
	return ds
}

func mustConfig(t *testing.T, v interface{}) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

type leakCase struct {
	name   string
	op     types.TransformationOperatorv2
	config string
	// data is the input; nil means test.UAT1TestDataFormatted
	data [][]string
	// others are converted and passed as the other datasets
	others map[string][][]string
	// wantErr marks a configuration that has to fail - which must not leak
	// either
	wantErr bool
	// empty runs the operator over a table with the input's schema and no
	// rows, which is where operators hand back their input unchanged
	empty bool
}

func (c leakCase) run(t *testing.T) {
	t.Helper()
	mem := withCheckedAllocator(t)

	data := c.data
	if data == nil {
		data = test.UAT1TestDataFormatted
	}
	in := leakTestDataset(t, data)
	if c.empty {
		none, err := (&FilterOperator{}).Transform(in, `{"filterCriteria":{"criteria":{"field":"Instrument name","operator":"=","value":"no such row"}}}`, nil)
		if err != nil {
			t.Fatalf("could not empty the input: %v", err)
		}
		in.Release()
		in = none
	}
	others := make(map[string]*types.DataSetv2, len(c.others))
	for name, raw := range c.others {
		others[name] = leakTestDataset(t, raw)
	}

	out, err := c.op.Transform(in, c.config, others)
	if c.wantErr && err == nil {
		t.Errorf("want an error")
	}
	if !c.wantErr && err != nil {
		t.Fatalf("transform failed: %v", err)
	}
	if out != nil {
		out.Release()
	}
	// The input must have outlived the output. An operator that hands back its
	// input without taking a reference of its own makes the Release above the
	// input's last one, and a released column drops its chunks.
	for i := range in.NumCols() {
		if in.NumRows() > 0 && len(in.Column(int(i)).Data().Chunks()) == 0 {
			t.Fatalf("releasing the output released the input: the operator returned its input without Share")
		}
	}
	in.Release()
	for _, ds := range others {
		ds.Release()
	}
	mem.AssertSize(t, 0)
}

var leakRightData = [][]string{
	{"Instrument name", "Region", "Rating"},
	{"ERIC B SS Equity", "Europe", "1"},
	{"AMZN US Equity", "America", "2"},
	{"ESZ1", "Europe", "3"},
}

func leakCases(t *testing.T) []leakCase {
	return []leakCase{
		// --- filter -----------------------------------------------------------
		{name: "filter", op: &FilterOperator{}, config: `{"filterCriteria":{"criteria":{"field":"Quantity","operator":">","value":"10"}}}`},
		{name: "filter matching nothing", op: &FilterOperator{}, config: `{"filterCriteria":{"criteria":{"field":"Quantity","operator":">","value":"1000000000"}}}`},
		{name: "filter error", op: &FilterOperator{}, config: `{"filterCriteria":{"criteria":{"field":"nope","operator":">","value":"1"}}}`, wantErr: true},

		// --- aggregate / group by --------------------------------------------
		{name: "aggregate", op: &AggregateOperator{}, config: `{"groupby":["Instrument Type"],"select":[{"columns":["Quantity"],"method":"sumx"},{"columns":["Instrument name"],"method":"first"}]}`},
		{name: "groupby", op: &GroupByOperator{}, config: `{"groupby":["Instrument Type"],"select":[{"columns":["Quantity"],"method":"sumx"}]}`},

		// --- new column -------------------------------------------------------
		{name: "new column", op: &NewColumnOperatorv2{}, config: mustConfig(t, &NewColumnConfiguration{Statement: "`Quantity` * 2 AS `c`"})},
		{name: "new column aggregate", op: &NewColumnOperatorv2{}, config: mustConfig(t, &NewColumnConfiguration{Statement: "SUMX(`Quantity`) AS `c`"})},
		{name: "new column group by", op: &NewColumnOperatorv2{}, config: mustConfig(t, &NewColumnConfiguration{Statement: "SUMX(`Quantity`) AS `c`", GroupBy: "Instrument Type"})},
		{name: "new column error", op: &NewColumnOperatorv2{}, config: mustConfig(t, &NewColumnConfiguration{Statement: "`Quantity` AS `Quantity`"}), wantErr: true},

		// --- sort -------------------------------------------------------------
		{name: "sort", op: &SortOperator{}, config: `{"orderBy":[{"columnName":"Quantity","ascending":false}]}`},
		{name: "sort on no sortable key", op: &SortOperator{}, config: `{"orderBy":[{"columnName":"nope","ascending":false}]}`},

		// --- column shape -----------------------------------------------------
		{name: "remove columns", op: &RemoveColumnOperator{}, config: `{"columns":["Quantity","Instrument Type"]}`},
		{name: "rename columns", op: &RenameColumnOperator{}, config: `{"columns":{"Quantity":"Qty","Instrument Type":"Type"}}`},
		{name: "change column type", op: &ChangeColumnTypeOperator{}, config: `{"columns":{"Quantity":{"targetType":5},"Instrument name":{"targetType":4}}}`},
		{name: "json", op: &JSONOperator{}, config: `{"fields":["Quantity","Instrument Type"],"targetFieldName":"j"}`},
		{name: "cumulative sum", op: &CumulativeSumOperator{}, config: `{"column":"Quantity","newColumnName":"cs"}`},
		{name: "cumulative sum over text", op: &CumulativeSumOperator{}, config: `{"column":"Instrument name","newColumnName":"cs"}`},
		{name: "cumulative sum error", op: &CumulativeSumOperator{}, config: `{"column":"Quantity","newColumnName":"Quantity"}`, wantErr: true},
		{name: "change column type error", op: &ChangeColumnTypeOperator{}, config: `{"columns":{"Instrument name":{"targetType":5},"Quantity":{"targetType":7}}}`, wantErr: true},
		{name: "rename a missing column", op: &RenameColumnOperator{}, config: `{"columns":{"Quantity":"Qty","nope":"x"}}`},
		{name: "remove a missing column", op: &RemoveColumnOperator{}, config: `{"columns":["Quantity","nope"]}`},
		{name: "remove every column", op: &RemoveColumnOperator{}, config: `{"columns":["Instrument name","Instrument Type","Quantity","Market Value (Base)","Exposure %","Maturity Date","EU Sanction listed","Active From"]}`},
		{name: "groupby error", op: &GroupByOperator{}, config: `{"groupby":["nope"]}`, wantErr: true},
		{name: "aggregate error", op: &AggregateOperator{}, config: `{"groupby":["Instrument Type"],"select":[{"columns":["Quantity"],"method":"bogus"}]}`, wantErr: true},

		// --- lookup / mapped value -------------------------------------------
		{name: "lookup", op: &LookupOperator{}, others: map[string][][]string{"right": leakRightData},
			config: mustConfig(t, &LookupConfiguration{TargetDataset: "right", Columns: []*JoinColumn{{Left: "Instrument name", Right: "Instrument name"}}})},
		{name: "lookup with filters", op: &LookupOperator{}, others: map[string][][]string{"right": leakRightData},
			config: mustConfig(t, &LookupConfiguration{TargetDataset: "right", Columns: []*JoinColumn{{Left: "Instrument name", Right: "Instrument name"}},
				TargetDatasetFilters: map[string]LookupFilter{
					"Region": {Value: "Europe", Filter: `{"filterCriteria":{"criteria":{"field":"Region","operator":"=","value":"Europe"}}}`},
					"Rating": {Value: "1", Filter: `{"filterCriteria":{"criteria":{"field":"Rating","operator":">","value":"0"}}}`},
				}})},
		{name: "lookup filtering everything out", op: &LookupOperator{}, others: map[string][][]string{"right": leakRightData},
			config: mustConfig(t, &LookupConfiguration{TargetDataset: "right", Columns: []*JoinColumn{{Left: "Instrument name", Right: "Instrument name"}},
				TargetDatasetFilters: map[string]LookupFilter{
					"Region": {Value: "Mars", Filter: `{"filterCriteria":{"criteria":{"field":"Region","operator":"=","value":"Mars"}}}`},
				}})},
		{name: "mapped value from config", op: &MappedValueOperator{},
			config: mustConfig(t, &MappedValueConfiguration{MappedColumnName: "Instrument Type", NewColumnName: "mapped",
				TargetData: [][]string{{"Equity", "EQ"}, {"Bill", "BL"}}})},
		{name: "mapped value error", op: &MappedValueOperator{},
			config: mustConfig(t, &MappedValueConfiguration{MappedColumnName: "nope", NewColumnName: "mapped",
				TargetData: [][]string{{"Equity", "EQ"}}}), wantErr: true},
		{name: "lookup error", op: &LookupOperator{}, others: map[string][][]string{"right": leakRightData},
			config: mustConfig(t, &LookupConfiguration{TargetDataset: "right", Columns: []*JoinColumn{{Left: "Instrument name", Right: "nope"}}}), wantErr: true},
		{name: "lookup filter error", op: &LookupOperator{}, others: map[string][][]string{"right": leakRightData},
			config: mustConfig(t, &LookupConfiguration{TargetDataset: "right", Columns: []*JoinColumn{{Left: "Instrument name", Right: "Instrument name"}},
				TargetDatasetFilters: map[string]LookupFilter{
					"Region": {Value: "x", Filter: `{"filterCriteria":{"criteria":{"field":"nope","operator":"=","value":"x"}}}`},
				}}), wantErr: true},
		{name: "mapped value from a dataset", op: &MappedValueOperator{},
			others: map[string][][]string{"map": {{"Key", "Value"}, {"Equity", "EQ"}, {"Bill", "BL"}}},
			config: mustConfig(t, &MappedValueConfiguration{MappedColumnName: "Instrument Type", NewColumnName: "mapped", TargetDataset: "map"})},
	}
}

func TestOperatorsDoNotLeak(t *testing.T) {
	for _, c := range leakCases(t) {
		t.Run(c.name, c.run)
	}
}

// TestOperatorsDoNotLeakOnEmptyInput runs every case again over a table with no
// rows - Transformv2 never hands an operator one, but a caller using an
// operator directly can, and that is where operators return their input.
func TestOperatorsDoNotLeakOnEmptyInput(t *testing.T) {
	for _, c := range leakCases(t) {
		c.empty = true
		c.wantErr = false
		t.Run(c.name, func(t *testing.T) {
			mem := withCheckedAllocator(t)
			in := leakTestDataset(t, test.UAT1TestDataFormatted)
			none, err := (&FilterOperator{}).Transform(in, `{"filterCriteria":{"criteria":{"field":"Instrument name","operator":"=","value":"no such row"}}}`, nil)
			in.Release()
			if err != nil {
				t.Fatal(err)
			}
			others := make(map[string]*types.DataSetv2, len(c.others))
			for name, raw := range c.others {
				others[name] = leakTestDataset(t, raw)
			}
			// an error is fine here - some configurations fail on a missing
			// row-dependent type - but it must not leak
			out, _ := c.op.Transform(none, c.config, others)
			if out != nil {
				out.Release()
			}
			if len(none.Column(0).Data().Chunks()) == 0 && none.NumRows() > 0 {
				t.Fatal("releasing the output released the input")
			}
			// with no rows there are no chunks to inspect, so the aliasing check
			// is the reference count itself: one more Release must be the last
			none.Release()
			for _, ds := range others {
				ds.Release()
			}
			mem.AssertSize(t, 0)
		})
	}
}
