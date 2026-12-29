//go:build duckdb_arrow

package operatorv2

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// hsbcInstrumentStatement is step 4 of prod project 162 "HSBC - Equity Positions"
// (and 167), verbatim: 18 IFELs, nested up to 7 deep, with number branches next to
// text ones. v1 evaluates it in milliseconds.
const hsbcInstrumentStatement = "IFEL(`security_sub_type`=\"Equity Mutual Funds\",\n    IFEL(`position_ref_currency`=\"EUR\", 3935,\n        IFEL(`position_ref_currency`=\"USD\", 3939,\n            IFEL(`position_ref_currency`=\"GBP\", 3937,\n                IFEL(`position_ref_currency`=\"JPY\", 3933,\n                  IFEL(`position_ref_currency`=\"HKD\", \"4767\",\n                  \"Other Currency\")\n                )\n            )\n        )\n    ),\n    IFEL(`security_sub_type`=\"Fixed Income Mutual Funds\",\n        IFEL(`position_ref_currency`=\"EUR\", 3936,\n            IFEL(`position_ref_currency`=\"USD\", 3940,\n                IFEL(`position_ref_currency`=\"GBP\", 3938,\n                    IFEL(`position_ref_currency`=\"JPY\", 3934,\n                      IFEL(`position_ref_currency`=\"HKD\", \"We'll see\",\n                      \"Other Currency\")\n                    )\n                )\n            )\n        ),\n        IFEL(`security_sub_type`=\"Bonds\",\n          IFEL(`position_ref_currency`=\"EUR\", 3932,\n              IFEL(`position_ref_currency`=\"USD\", 3941,\n                  IFEL(`position_ref_currency`=\"GBP\", \"We'll see\",\n                      IFEL(`position_ref_currency`=\"JPY\", \"We'll see\",\n                        IFEL(`position_ref_currency`=\"HKD\", \"We'll see\",\n                        \"Other Currency\")\n                      )\n                  )\n              )\n          ),\n    \"Other Security Type\"))\n) AS `_instrument`"

// hsbcPositions is project 162's data after its Aggregate step, cut to the columns
// the statement reads.
var hsbcPositions = [][]string{
	{"security_sub_type", "position_ref_currency"},
	{"Equity Mutual Funds", "EUR"},
	{"Equity Mutual Funds", "HKD"},
	{"Fixed Income Mutual Funds", "JPY"},
	{"Bonds", "GBP"},
	{"Equities", "USD"},
}

// nestedIfelChain is IFEL(`position_ref_currency`="C1", 1, IFEL(... = "C2", 2, ...
// last)) nested depth deep.
func nestedIfelChain(depth int, last string) string {
	statement := last
	for i := depth; i >= 1; i-- {
		statement = fmt.Sprintf("IFEL(`position_ref_currency`=\"C%d\", %d, %s)", i, i, statement)
	}
	return statement + " AS `c`"
}

// nestedIfelCondition is IFEL(IFEL(IFEL(... = "C1", 1, 0) = 1, 1, 0) ... = 1, 1, 0)
// nested depth deep, every IFEL in the condition of the next.
func nestedIfelCondition(depth int) string {
	statement := "`position_ref_currency`=\"C1\""
	for i := 1; i <= depth; i++ {
		statement = fmt.Sprintf("IFEL(%s, 1, 0) = 1", statement)
	}
	return "IFEL(" + statement + ", 1, 0) AS `c`"
}

// TestNewColumnV2NestedIfelTime pins the time a nested IFEL takes. v1 evaluates
// the statements in milliseconds at any depth. v2's macros reference their
// arguments several times (ifel its else branch twice, the text renderer its
// value nine times), and DuckDB inlines a macro per reference while binding, so a
// nested IFEL grew exponentially with its depth: project 162's statement took
// over 20 s per call over five rows, an all-number chain doubled per level.
func TestNewColumnV2NestedIfelTime(t *testing.T) {
	const budget = 2 * time.Second
	tests := []struct {
		name      string
		statement string
	}{
		{name: "project 162 step 4", statement: hsbcInstrumentStatement},
		{name: "numbers only, 18 deep", statement: nestedIfelChain(18, "0")},
		{name: "numbers next to text, 4 deep", statement: nestedIfelChain(4, "\"Other\"")},
		{name: "numbers next to text, 18 deep", statement: nestedIfelChain(18, "\"Other\"")},
		{name: "a number chain next to text", statement: "IFEL(`security_sub_type`=\"Bonds\", \"text\", " +
			strings.TrimSuffix(nestedIfelChain(18, "0"), " AS `c`") + ") AS `c`"},
		{name: "IFELs nested in the condition, 12 deep", statement: nestedIfelCondition(12)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start := time.Now()
			_, _, errV1, errV2 := runNewColumnBoth(t, hsbcPositions, tt.statement, "")
			elapsed := time.Since(start)
			if errV1 != nil || errV2 != nil {
				t.Fatalf("v1 error: %v, v2 error: %v", errV1, errV2)
			}
			if elapsed > budget {
				t.Fatalf("v1 and v2 took %v together, more than %v", elapsed, budget)
			}
			assertSameNewColumnOutcomeMixed(t, hsbcPositions, tt.statement)
		})
	}
}
