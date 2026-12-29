//go:build duckdb_arrow

package operatorv2

import (
	"testing"

	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These tests pin where the v2 lookup departs from v1 on purpose.

// TestLookupUnmatchedColumnTypes: no left row finds a match, so every looked-up
// cell is empty. v1 has no type for such a column (NilType); v2 keeps the right
// column's type. The values are the same either way.
func TestLookupUnmatchedColumnTypes(t *testing.T) {
	_, outV2, errV1, errV2 := lookupCase{
		left:  [][]string{{"id", "a"}, {"7", "x"}, {"8", "w"}},
		right: [][]string{{"id", "qty", "price", "name", "ts"}, {"1", "5", "1.5", "n", "2021-02-03T10:00:00Z"}},
		config: &LookupConfiguration{
			TargetDataset: "r",
			Columns:       []*JoinColumn{{Left: "id", Right: "id"}},
		},
	}.run(t)
	require.NoError(t, errV1)
	require.NoError(t, errV2)

	want := map[string]types.CellDataType{
		"r.qty":   types.IntType,
		"r.price": types.DoubleType,
		"r.name":  types.StringType,
		"r.ts":    types.TimestampType,
	}
	got := map[string]types.CellDataType{}
	for name := range want {
		col := outV2.GetColumn(name)
		require.NotNil(t, col, "v2 has no column %q", name)
		got[name] = conversion.FiltrifyType(col.DataType())
	}
	assert.Equal(t, want, got)
}

// TestLookupAmbiguousTimestampKeyIsUTC: timestamps are held in UTC, so the key
// column and the ambiguous-match message name the key in UTC where v1 kept the
// parsed offset.
func TestLookupAmbiguousTimestampKeyIsUTC(t *testing.T) {
	_, outV2, errV1, errV2 := lookupCase{
		left: [][]string{{"ts", "a"}, {"2021-02-03T12:00:00+02:00", "x"}, {"2021-02-04T08:00:00Z", "y"}},
		right: [][]string{{"ts", "b"},
			{"2021-02-03T12:00:00+02:00", "1"},
			{"2021-02-03T12:00:00+02:00", "2"},
			{"2021-02-04T08:00:00Z", "3"},
		},
		config: &LookupConfiguration{
			TargetDataset:          "r",
			Columns:                []*JoinColumn{{Left: "ts", Right: "ts"}},
			RemoveRightMatchColumn: true,
			RejectAmbiguousMatches: true,
		},
	}.run(t)
	require.NoError(t, errV1)
	require.NoError(t, errV2)

	got := map[string]string{
		"ts":                outV2.GetColumn("ts").Data().Chunk(0).ValueStr(0),
		"__lookup_error.ts": outV2.GetColumn("__lookup_error.ts").Data().Chunk(0).ValueStr(0),
	}
	want := map[string]string{
		"ts":                "2021-02-03T10:00:00Z",
		"__lookup_error.ts": "\"2021-02-03T10:00:00Z\" matches 2 rows in r on ts",
	}
	assert.Equal(t, want, got)
}
