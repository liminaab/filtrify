//go:build duckdb_arrow

package operatorv2

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/liminaab/filtrify/operator"
)

// MappedValue, CumulativeSum and RenameColumn run through v1 and v2 over the
// same input (cdRunSteps) and have to give v1's columns, cells and types.

var cdMapData = [][]string{
	{"Country", "Code", "Qty", "Amount", "Label"},
	{"SE", "1", "10", "1.5", "a"},
	{"se", "2", "20", "", "b"},
	{"DE", "1", "", "2.5", "c"},
	{"", "3", "40", "-1", ""},
	{"NO", "", "50", "abc", "e"},
	{"SE", "1", "60", "3", "f"},
}

func cdMapped(column, newColumn string, mapping [][]string) cdStep {
	b, err := json.Marshal(&MappedValueConfiguration{MappedColumnName: column, NewColumnName: newColumn, TargetData: mapping})
	if err != nil {
		panic(err)
	}
	return cdStep{v1: &operator.MappedValueOperator{}, v2: &MappedValueOperator{}, config: string(b)}
}

func TestMappedValueV1Compat(t *testing.T) {
	t.Parallel()
	countries := [][]string{{"SE", "Sweden"}, {"DE", "Germany"}, {"NO", "Norway"}}
	for name, step := range map[string]cdStep{
		"text to text":                         cdMapped("Country", "CountryName", countries),
		"no match and empty key":               cdMapped("Country", "CountryName", [][]string{{"SE", "Sweden"}, {"", "blank"}}),
		"a key listed twice":                   cdMapped("Country", "CountryName", [][]string{{"SE", "first"}, {"SE", "second"}}),
		"keys differ in case":                  cdMapped("Country", "CountryName", [][]string{{"se", "lower"}, {"SE", "upper"}}),
		"number column, text keys":             cdMapped("Code", "CodeName", [][]string{{"1", "one"}, {"2", "two"}}),
		"number values":                        cdMapped("Country", "Rate", [][]string{{"SE", "1.5"}, {"DE", "2"}, {"NO", ""}}),
		"date values":                          cdMapped("Country", "Since", [][]string{{"SE", "2024-03-05T00:00:00Z"}, {"DE", "2025-01-01T00:00:00Z"}}),
		"onto a column named Value":            cdMapped("Country", "Value", countries),
		"from a column named Key":              cdMapped("Label", "Key", [][]string{{"a", "A"}}),
		"a missing column":                     cdMapped("Missing", "CountryName", countries),
		"one mapping":                          cdMapped("Country", "CountryName", [][]string{{"SE", "Sweden"}}),
		"many mappings":                        cdMapped("Code", "CodeName", [][]string{{"1", "a"}, {"2", "b"}, {"3", "c"}, {"4", "d"}, {"5", "e"}, {"6", "f"}, {"7", "g"}, {"8", "h"}, {"9", "i"}, {"10", "j"}, {"11", "k"}, {"12", "l"}, {"13", "m"}, {"14", "n"}, {"15", "o"}, {"16", "p"}, {"17", "q"}, {"18", "r"}, {"19", "s"}, {"20", "t"}, {"21", "u"}}),
		"a mapping row with one cell":          cdMapped("Country", "CountryName", [][]string{{"SE"}, {"DE", "Germany"}}),
		"mapped value with a separator inside": cdMapped("Country", "CountryName", [][]string{{"SE", "Sweden, Kingdom of"}}),
	} {
		for _, convertNumbers := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/convertNumbers=%v", name, convertNumbers), func(t *testing.T) {
				t.Parallel()
				outV1, outV2, errV1, errV2 := cdRunSteps(t, cdMapData, convertNumbers, step)
				cdAssertSame(t, outV1, outV2, errV1, errV2)
			})
		}
	}

	// the map table's own columns are Key and Value: an input column named
	// Value collides with it
	withValue := [][]string{{"Country", "Value"}, {"SE", "1"}, {"DE", "2"}}
	outV1, outV2, errV1, errV2 := cdRunSteps(t, withValue, true, cdMapped("Country", "CountryName", countries))
	cdAssertSame(t, outV1, outV2, errV1, errV2)
}

// TestDuplicateNewColumnNamesAreRefused pins where v2 departs from v1 on
// purpose: a MappedValue or CumulativeSum whose new column takes a name the data
// already has is refused, where v1 leaves two columns of that name. Renames are
// pinned by TestRenameColumnRejectsDuplicateNames.
func TestDuplicateNewColumnNamesAreRefused(t *testing.T) {
	t.Parallel()
	countries := [][]string{{"SE", "Sweden"}}
	for name, step := range map[string]cdStep{
		"MappedValue onto an existing column":   cdMapped("Country", "Label", countries),
		"MappedValue in place":                  cdMapped("Country", "Country", countries),
		"CumulativeSum onto an existing column": cdCumulativeSum("Qty", "Label"),
		"CumulativeSum in place":                cdCumulativeSum("Qty", "Qty"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, _, errV1, errV2 := cdRunSteps(t, cdMapData, true, step)
			if errV1 != nil {
				t.Fatalf("v1 failed: %v", errV1)
			}
			if errV2 == nil {
				t.Fatal("v2 accepted a duplicate column name")
			}
		})
	}
}
