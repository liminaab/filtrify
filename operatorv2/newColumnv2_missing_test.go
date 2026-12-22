//go:build duckdb_arrow

package operatorv2

import (
	"strings"
	"testing"
)

// These tests pin what a NewColumn statement does with a column the data does not
// have. v1 runs the statement through qlbridge, which evaluates an unknown column
// as nil instead of failing: CONCAT drops it, and everything else gets the null
// qlbridge's functions and operators give a nil operand. Prod projects rely on
// that - a key built with CONCAT over a column a later file or driver version no
// longer carries, or over a CSV header with a byte order mark the statement does
// not repeat - so v2 has to produce v1's values here rather than report the
// column, as DuckDB does on its own.

// newColumnMissingData has the columns the statements below read, none of the
// ones they miss, a header with a UTF-8 byte order mark (as a CSV export from
// Excel starts with), and a row of nulls.
var newColumnMissingData = [][]string{
	{"\ufeffentity", "legal_entities.Id", "currency", "Entity Name", "Entity ID", "n", "s", "b"},
	{"AD", "47", "AUD", "Fund A", "1", "7", "abc", "true"},
	{"AD", "47", "GBP", "Fund A", "1", "-7", "x", "false"},
	{"", "", "", "", "", "", "", ""},
	{"BC", "48", "EUR", "Fund B", "2", "0", " pad ", "true"},
}

// assertSameNewColumnOutcome requires v2 to do what v1 does with the statement:
// fail when v1 fails, and otherwise produce v1's rows and column type.
func assertSameNewColumnOutcome(t *testing.T, data [][]string, statement string) {
	t.Helper()
	_, _, errV1, errV2 := runNewColumnBoth(t, data, statement, "")
	if errV1 != nil {
		if errV2 == nil {
			t.Fatalf("v1 fails (%v) but v2 succeeds", errV1)
		}
		return
	}
	assertSameNewColumnRows(t, data, statement)
	assertSameNewColumnTypes(t, data, statement)
}

func TestNewColumnV2MissingColumn(t *testing.T) {
	for _, statement := range []string{
		// --- the prod statements ------------------------------------------------
		// the header is "\ufeffentity" (with a byte order mark), the statement reads `entity`
		"CONCAT(`entity`,\"-\",`legal_entities.Id`,\"-\",`currency`) AS `c`",
		// the file has no Polje_6
		"CONCAT(`entity`,\"-\",`legal_entities.Id`,\"-\",`Polje_6`) AS `c`",
		// the driver no longer returns Currency
		"CONCAT(`Entity Name`,\"-\",`Entity ID`,\"-\",`Currency`) AS `c`",

		// --- a missing column on its own and in expressions ----------------------
		"`missing` AS `c`",
		"CONCAT(`missing`, 'x') AS `c`",
		"`missing` + 1 AS `c`",
		"`n` + `missing` AS `c`",
		"`missing` / 100 AS `c`",
		"`missing` > 0 AS `c`",
		"`missing` = 'x' AS `c`",
		"`missing` && `b` AS `c`",
		"`b` || `missing` AS `c`",
		"IFEL(`missing` > 0, 'pos', 'not') AS `c`",
		"IFEL(`missing`, 1, 2) AS `c`",
		"IFEL(`b`, `missing`, `s`) AS `c`",
		"LOWER(`missing`) AS `c`",
		"LEFT(`missing`, 1) AS `c`",
		"TODATE(`missing`) AS `c`",
		"PLUS(`missing`, 1) AS `c`",
		"ROUND(`missing`, 1) AS `c`",

		// --- aggregates, which run as a separate scalar query ------------------
		"SUMX(`missing`) AS `c`",
		"FIRST(`missing`) AS `c`",

		// --- names that differ from a column only in case or whitespace ---------
		"`N` + 1 AS `c`",
		"`CURRENCY` AS `c`",
		"` currency` AS `c`",

		// --- a missing name that is also the alias -----------------------------
		"`missing` AS `missing`",
	} {
		t.Run(statement, func(t *testing.T) {
			assertSameNewColumnOutcome(t, newColumnMissingData, statement)
		})
	}
}

// TestNewColumnV2MissingColumnWithoutAlias covers a statement without an alias,
// which both generations name after the expression.
func TestNewColumnV2MissingColumnWithoutAlias(t *testing.T) {
	for _, statement := range []string{
		"CONCAT(`missing`, 'x')",
		"`missing`",
	} {
		t.Run(statement, func(t *testing.T) {
			outV1, outV2, errV1, errV2 := runNewColumnBoth(t, newColumnMissingData, statement, "")
			if errV1 != nil {
				if errV2 == nil {
					t.Fatalf("v1 fails (%v) but v2 succeeds", errV1)
				}
				return
			}
			if errV2 != nil {
				t.Fatalf("v2 failed: %v", errV2)
			}
			want, got := newColumnRowsV1(outV1), newColumnRowsV2(outV2)
			if strings.Join(want, "\n") != strings.Join(got, "\n") {
				t.Errorf("rows differ\nv1:\n  %s\nv2:\n  %s", strings.Join(want, "\n  "), strings.Join(got, "\n  "))
			}
		})
	}
}
