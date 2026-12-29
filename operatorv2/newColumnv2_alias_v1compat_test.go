//go:build duckdb_arrow

package operatorv2

import "testing"

// TestNewColumnV2UnquotedAlias covers statements whose alias is written without
// backticks. v1's parser takes a bare identifier as the alias, so v2 has to
// accept the same statements and give the same rows.
func TestNewColumnV2UnquotedAlias(t *testing.T) {
	t.Parallel()
	data := [][]string{
		{"FX Quote Value", "n", "s"},
		{"1.1", "2", "abc"},
		{"", "3", ""},
	}
	statements := []string{
		"`FX Quote Value` AS rate",
		"`FX Quote Value` as rate",
		"`n` + 1 AS plusone",
		"CONCAT(`s`, \"-\", `n`) AS key",
		"IFEL(ISBLANK(`s`), 0, 1) AS flag",
	}
	for _, statement := range statements {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnRows(t, data, statement)
		})
	}
}
