//go:build duckdb_arrow

package operatorv2

import (
	"encoding/json"
	"testing"
)

// These tests pin what Aggregate and GroupBy do with a selected column the data does
// not have. v1 builds its aggregates by walking the data's own columns, so a
// selection of a column that is not there is never reached: it is left out, and the
// rest are aggregated. Prod projects rely on that (a "last" over a column a later
// file no longer carries). When nothing is left to aggregate, or a group-by column
// is missing, v1 fails, and so does v2.

// aggregateMissingData groups on "Client Ref", as the prod projects do, and has no
// "Location". No group key is null: GroupBy treats a null key differently in v1 on
// purpose (see groupby.go), which is not what these tests are about.
var aggregateMissingData = [][]string{
	{"Client Ref", "Acct No", "Units", "Trade Date"},
	{"A1", "100", "10", "2026-06-19"},
	{"A1", "101", "5", "2026-06-20"},
	{"B2", "200", "", "2026-06-19"},
	{"C3", "300", "7", ""},
}

func TestAggregateMissingSelectColumn(t *testing.T) {
	t.Parallel()
	for _, config := range []string{
		`{"groupby":["Client Ref"],"select":[{"columns":["Acct No"],"method":"last"},{"columns":["Location"],"method":"last"}]}`,
		`{"groupby":["Client Ref"],"select":[{"columns":["Location"],"method":"last"},{"columns":["Acct No"],"method":"last"}]}`,
		`{"groupby":["Client Ref"],"select":[{"columns":["Acct No"],"method":"last"},{"columns":["Location"],"method":"last"},{"columns":["Units"],"method":"sumx"}]}`,
		`{"groupby":["Client Ref"],"select":[{"columns":["Location"],"method":"last"}]}`,
		`{"groupby":["Location"],"select":[{"columns":["Acct No"],"method":"last"}]}`,
		// projects 60 and 80 "SEB: Trades ...": a last over every column, Location among them
		`{"select":[{"columns":["Acct No"],"method":"last"},{"columns":["Location"],"method":"last"},{"columns":["Units"],"method":"last"},{"columns":["Trade Date"],"method":"last"}],"groupby":["Client Ref"]}`,
	} {
		t.Run(config, func(t *testing.T) {
			t.Parallel()
			_, _, errV1, errV2 := runAggregateBoth(t, aggregateMissingData, config)
			if errV1 != nil {
				if errV2 == nil {
					t.Fatalf("v1 fails (%v) but v2 succeeds", errV1)
				}
				return
			}
			var cfg AggregateConfiguration
			if err := json.Unmarshal([]byte(config), &cfg); err != nil {
				t.Fatal(err)
			}
			assertSameAggregateOutput(t, aggregateMissingData, &cfg)
		})
	}
}

func TestGroupByMissingSelectColumn(t *testing.T) {
	t.Parallel()
	for _, config := range []string{
		`{"groupby":["Client Ref"],"select":[{"columns":["Units"],"method":"sumx"},{"columns":["Location"],"method":"sumx"}]}`,
		`{"groupby":["Client Ref"],"select":[{"columns":["Location"],"method":"sumx"}]}`,
		`{"groupby":["Location"],"select":[{"columns":["Units"],"method":"sumx"}]}`,
	} {
		t.Run(config, func(t *testing.T) {
			t.Parallel()
			var cfg GroupByConfiguration
			if err := json.Unmarshal([]byte(config), &cfg); err != nil {
				t.Fatal(err)
			}
			_, _, errV1, errV2 := runGroupByBoth(t, aggregateMissingData, &cfg)
			if errV1 != nil {
				if errV2 == nil {
					t.Fatalf("v1 fails (%v) but v2 succeeds", errV1)
				}
				return
			}
			if errV2 != nil {
				t.Fatalf("v1 succeeds but v2 fails: %v", errV2)
			}
			assertSameGroupByRows(t, aggregateMissingData, &cfg)
		})
	}
}
