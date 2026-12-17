//go:build duckdb_arrow

package operatorv2

import (
	"strings"
	"testing"

	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/operator"
	"github.com/liminaab/filtrify/types"
)

// These tests pin RemoveColumn and RenameColumn to v1: both run over the same
// data and configuration, and the result has to have the same columns, in the
// same order, under the same names, holding the same values.

var columnShapeData = [][]string{
	{"a", "b", "c", "d"},
	{"1", "x", "1.5", "true"},
	{"2", "y", "", "false"},
	{"3", "", "3.5", ""},
}

// columnShapeV1 renders a v1 result as one "name=value" list per row, in the
// row's column order.
func columnShapeV1(ds *types.DataSet) []string {
	out := make([]string, len(ds.Rows))
	for i, r := range ds.Rows {
		parts := make([]string, len(r.Columns))
		for j, c := range r.Columns {
			text, isNull := v1TextOf(c)
			if isNull {
				text = "<null>"
			}
			parts[j] = c.ColumnName + "=" + text
		}
		out[i] = strings.Join(parts, "|")
	}
	return out
}

func columnShapeV2(ds *types.DataSetv2) []string {
	out := make([]string, ds.NumRows())
	for r := range ds.NumRows() {
		parts := make([]string, ds.NumCols())
		for c := range ds.NumCols() {
			col := ds.Column(int(c))
			flat := newFlatColumn(col)
			arr, idx, _ := flat.at(r)
			text, isNull := v2TextOf(arr, idx)
			if isNull {
				text = "<null>"
			}
			parts[c] = col.Name() + "=" + text
		}
		out[r] = strings.Join(parts, "|")
	}
	return out
}

func assertSameColumnShape(t *testing.T, v1Op types.TransformationOperator, v2Op types.TransformationOperatorv2, config string) {
	t.Helper()
	v1In, err := conversion.ConvertToTypedData(columnShapeData, true, true, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	v2In, err := conversion.ConvertToTypedDatav2(columnShapeData, true, true, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	defer v2In.Release()

	outV1, errV1 := v1Op.Transform(v1In, config, nil)
	outV2, errV2 := v2Op.Transform(v2In, config, nil)
	if (errV1 == nil) != (errV2 == nil) {
		t.Fatalf("v1 error %v, v2 error %v", errV1, errV2)
	}
	if errV1 != nil {
		return
	}
	defer outV2.Release()

	want, got := columnShapeV1(outV1), columnShapeV2(outV2)
	if strings.Join(want, "\n") != strings.Join(got, "\n") {
		t.Errorf("config %s\nv1:\n  %s\nv2:\n  %s", config, strings.Join(want, "\n  "), strings.Join(got, "\n  "))
	}
	if int64(len(outV1.Rows)) != outV2.NumRows() {
		t.Errorf("row count: v1 %d, v2 %d", len(outV1.Rows), outV2.NumRows())
	}
}

func TestRemoveColumnMatchesV1(t *testing.T) {
	for name, config := range map[string]string{
		"one column":        `{"columns":["b"]}`,
		"several columns":   `{"columns":["d","a"]}`,
		"a missing column":  `{"columns":["nope"]}`,
		"missing and real":  `{"columns":["nope","c"]}`,
		"repeated":          `{"columns":["a","a"]}`,
		"every column":      `{"columns":["a","b","c","d"]}`,
		"no columns listed": `{"columns":[]}`,
		"empty config":      ``,
	} {
		t.Run(name, func(t *testing.T) {
			assertSameColumnShape(t, &operator.RemoveColumnOperator{}, &RemoveColumnOperator{}, config)
		})
	}
}

func TestRenameColumnMatchesV1(t *testing.T) {
	for name, config := range map[string]string{
		"one column":        `{"columns":{"a":"A"}}`,
		"several columns":   `{"columns":{"a":"A","c":"C"}}`,
		"a swap":            `{"columns":{"a":"b","b":"a"}}`,
		"a chain":           `{"columns":{"a":"b","b":"c","c":"d"}}`,
		"a missing column":  `{"columns":{"nope":"x"}}`,
		"missing and real":  `{"columns":{"nope":"x","d":"D"}}`,
		"onto a kept name":  `{"columns":{"a":"b"}}`,
		"to its own name":   `{"columns":{"a":"a"}}`,
		"two onto one name": `{"columns":{"a":"z","b":"z"}}`,
		"no columns listed": `{"columns":{}}`,
		"empty config":      ``,
	} {
		t.Run(name, func(t *testing.T) {
			assertSameColumnShape(t, &operator.RenameColumnOperator{}, &RenameColumnOperator{}, config)
		})
	}
}

// TestRenameColumnIsDeterministic runs a chain of renames many times: they are
// read from a Go map, whose order changes between runs, and the result must not.
func TestRenameColumnIsDeterministic(t *testing.T) {
	ds := duckTestDataset(t, columnShapeData)
	defer ds.Release()
	for run := 0; run < 50; run++ {
		out, err := (&RenameColumnOperator{}).Transform(ds, `{"columns":{"a":"b","b":"c","c":"d","d":"a"}}`, nil)
		if err != nil {
			t.Fatal(err)
		}
		names := make([]string, out.NumCols())
		for i := range names {
			names[i] = out.Column(i).Name()
		}
		out.Release()
		if got := strings.Join(names, ","); got != "b,c,d,a" {
			t.Fatalf("run %d: got %s", run, got)
		}
	}
}
