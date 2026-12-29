//go:build duckdb_arrow

package operatorv2

import (
	"encoding/json"
	"fmt"
	"testing"

	"github.com/liminaab/filtrify/operator"
)

func cdCumulativeSum(column, newColumn string) cdStep {
	b, err := json.Marshal(&CumulativeSumConfiguration{Column: column, NewColumnName: newColumn})
	if err != nil {
		panic(err)
	}
	return cdStep{v1: &operator.CumulativeSumOperator{}, v2: &CumulativeSumOperator{}, config: string(b)}
}

// TestCumulativeSumV1Compat covers prod's use (a running total of a number
// column, G86 G87) and the configurations v1 accepts around it: numbers read
// from text and a missing column. A new name already taken is refused
// (TestDuplicateNewColumnNamesAreRefused).
func TestCumulativeSumV1Compat(t *testing.T) {
	t.Parallel()
	for name, step := range map[string]cdStep{
		"numbers with gaps": cdCumulativeSum("Qty", "Total"),
		"doubles and text":  cdCumulativeSum("Amount", "Total"),
		"integers":          cdCumulativeSum("Code", "Total"),
		"a text column":     cdCumulativeSum("Country", "Total"),
		"a missing column":  cdCumulativeSum("Missing", "Total"),
	} {
		for _, convertNumbers := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/convertNumbers=%v", name, convertNumbers), func(t *testing.T) {
				t.Parallel()
				outV1, outV2, errV1, errV2 := cdRunSteps(t, cdMapData, convertNumbers, step)
				cdAssertSame(t, outV1, outV2, errV1, errV2)
			})
		}
	}
}
