//go:build duckdb_arrow

package operatorv2

import (
	"strings"
	"testing"

	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/types"
)

// These tests extend the NewColumn parity sweep (newColumnv2_test.go) to the
// statements v1 accepts that the first DuckDB port did not: column names that
// look like function calls, values a function cannot read, qlbridge's integer
// division, IFEL over a non-boolean, double-quoted strings, statements without
// an alias, and qlbridge's own builtins. Every case runs v1 and v2 over the same
// data and requires the same values - and, through assertSameNewColumnTypes, the
// same column type.

// newColumnCompatData has column names that read like calls (first, date,
// left, round), text that is not a number, integers that divide unevenly, a
// zero divisor, a bool, a timestamp and a row of nulls.
var newColumnCompatData = [][]string{
	{"First (EUR)", "Date (Settle)", "left (cm)", "s", "n", "m", "f", "b", "Round (x)"},
	{"10", "2021-01-02T00:00:00Z", "5", "abc", "7", "2", "1.5", "true", "1.26"},
	{"20", "2021-01-03T10:30:00Z", "6", "x", "-7", "2", "-2.5", "false", "2.5"},
	{"", "", "", "", "", "", "", "", ""},
	{"40", "2021-01-05T00:00:00Z", "8", "0", "0", "0", "0", "true", "-3.5"},
	{"50", "1999-12-31T23:00:00Z", "9", " pad ", "9", "-4", "4", "false", "0"},
}

// assertSameNewColumnTypes requires the result column c to have v1's type,
// read off v1's first non-null cell. v1 widens an int it hands back to LongType
// in places v2 keeps it IntType, which is allowed, as everywhere else.
func assertSameNewColumnTypes(t *testing.T, data [][]string, statement string) {
	t.Helper()
	outV1, outV2, errV1, errV2 := runNewColumnBoth(t, data, statement, "")
	if errV1 != nil || errV2 != nil {
		return // assertSameNewColumnRows reports these
	}
	want := types.NilType
	for _, r := range outV1.Rows {
		for _, c := range r.Columns {
			if c.ColumnName == "c" && c.CellValue != nil && c.CellValue.DataType != types.NilType && want == types.NilType {
				want = c.CellValue.DataType
			}
		}
	}
	col := outV2.GetColumn("c")
	if col == nil || want == types.NilType {
		return
	}
	got := conversion.FiltrifyType(col.DataType())
	if got != want && !(want == types.LongType && got == types.IntType) {
		t.Errorf("column c: v1 %s, v2 %s", want, got)
	}
}

func TestNewColumnV2CompatParity(t *testing.T) {
	for _, statement := range []string{
		// --- column names that read like function calls --------------------
		"`First (EUR)` AS `c`",
		"`First (EUR)` + 1 AS `c`",
		"`left (cm)` * 2 AS `c`",
		"`Round (x)` AS `c`",
		"`Date (Settle)` AS `c`",
		"PLUSDAYS(`Date (Settle)`, 1) AS `c`",
		"ROUND(`Round (x)`, 1) AS `c`",
		"LEFT(`First (EUR)`, 1) AS `c`",
		"IFEL(`left (cm)` > 5, `First (EUR)`, `Round (x)`) AS `c`",
		"CONCAT(`First (EUR)`, '-', `left (cm)`) AS `c`",
		"SUMX(`First (EUR)`) AS `c`",
		"FIRST(`First (EUR)`) AS `c`",
		"MEDIAN(`left (cm)`) AS `c`",

		// --- a value a function cannot read is a null ------------------------
		"PLUS(`s`, 1) AS `c`",
		"MINUS(`s`, 1) AS `c`",
		"MULTIPLY(`s`, 2) AS `c`",
		"DIVIDE(`s`, 2) AS `c`",
		"ABS(`s`) AS `c`",
		"ROUND(`s`, 1) AS `c`",
		"FLOORX(`s`, 1) AS `c`",
		"MINX(`s`, 1) AS `c`",
		"MAXX(`s`, 1) AS `c`",
		"TODATE(`s`) AS `c`",
		"TOTIME(`s`) AS `c`",
		"LEFT(`s`, `s`) AS `c`",
		"RIGHT(`s`, 'x') AS `c`",
		"SPLIT(`s`, 'b', 'x') AS `c`",
		"DATE(2020, 13, 1) AS `c`",
		"DATE(2020, `n`, 1) AS `c`",
		"TIME(25, 0, 0) AS `c`",
		"TIME(`n`, 0, 0) AS `c`",
		"DATETIMEUTC(2020, 13, 1, 0, 0, 0) AS `c`",
		"DATETIMEUTC(2021, 2, 31, 25, 0, 0) AS `c`",
		"DATETIMEUTC(2020, 0, 0, 0, 0, 0) AS `c`",

		// --- integer division, and division by zero ------------------------
		"`n` / `m` AS `c`",
		"`n` / 2 AS `c`",
		"`f` / 2 AS `c`",
		"`n` / `f` AS `c`",
		"`n` / 0 AS `c`",
		"DIVIDE(`n`, `m`) AS `c`",
		"ABS(`n`) AS `c`",
		"ABS(`f`) AS `c`",

		// --- IFEL takes anything but null and false as true ----------------
		"IFEL(`s`, 1, 2) AS `c`",
		"IFEL(`n`, 1, 2) AS `c`",
		"IFEL(`f`, 1, 2) AS `c`",
		"IFEL(`b`, 1, 2) AS `c`",
		"IFEL(`Date (Settle)`, 1, 2) AS `c`",
		"IFEL('false', 1, 2) AS `c`",
		"IFEL('0', 1, 2) AS `c`",
		"IFEL(0, 1, 2) AS `c`",
		"IFEL(`n` > 0, 'pos', 'not') AS `c`",

		// --- boolean operators ---------------------------------------------
		// (a non-boolean column as a direct AND/OR operand is a known
		// difference, pinned in TestNewColumnV2CompatCorrections)
		"`b` && `n` > 0 AS `c`",
		"`b` || `b` AS `c`",
		"`n` > 0 AS `c`",
		"`n` >= 0 AS `c`",
		"`n` < `m` AS `c`",
		"`n` = 7 AS `c`",
		"`n` == `m` AS `c`",
		"`n` != 7 AS `c`",
		"`n` != `m` AS `c`",
		"`s` = 'x' AS `c`",
		"`s` != 'x' AS `c`",
		"`n` > 0 && `f` > 0 AS `c`",
		"IFEL(`n` != 7, 'a', 'b') AS `c`",
		"IFEL(`s` = 'x', 'a', 'b') AS `c`",
		"CONCAT(`s`, '=', 'x') AS `c`",
		"`n` = -7 AS `c`",
		"IFEL(`b` && `n` > 0, 'y', 'n') AS `c`",
		"IFEL(`s` == 'x' || `n` > 8, 'y', 'n') AS `c`",

		// --- double-quoted strings -----------------------------------------
		"CONCAT(`s`, \"_\", `n`) AS `c`",
		"\"lit\" AS `c`",
		"IFEL(`s` == \"x\", \"yes\", \"no\") AS `c`",
		"REPLACE(`s`, \"b\", \"B\") AS `c`",
		"CONCAT(`s`, \"it's\") AS `c`",

		// --- aliases --------------------------------------------------------
		"`n` + 1 as `c`",
		"SUMX(`n`) as `c`",
		"`n` + 1 As `c`",

		// --- qlbridge builtins ---------------------------------------------
		"TOLOWER(`s`) AS `c`",
		"TOLOWER(`n`) AS `c`",
		"STRING.LOWERCASE(`s`) AS `c`",
		"STRING.UPPERCASE(`s`) AS `c`",
		"STRING.TITLECASE(`s`) AS `c`",
		"STRING.TITLECASE('hello wide-world foo_bar') AS `c`",
		"STRIP(`s`) AS `c`",
		"STRING.STRIP(`s`) AS `c`",
		"STRIP(`n`) AS `c`",
		"TOINT(`f`) AS `c`",
		"TOINT(`s`) AS `c`",
		"TOINT(`b`) AS `c`",
		"TOINT(`Date (Settle)`) AS `c`",
		"TOINT('12') AS `c`",
		"TONUMBER(`s`) AS `c`",
		"TONUMBER(`n`) AS `c`",
		"TONUMBER('1.5') AS `c`",
		"TOSTRING(`n`) AS `c`",
		"TOSTRING(`f`) AS `c`",
		"TOSTRING(`b`) AS `c`",
		"TOBOOL(`s`) AS `c`",
		"TOBOOL('true') AS `c`",
		"TOBOOL(`n`) AS `c`",
		"TOBOOL(`b`) AS `c`",
		"LEN(`s`) AS `c`",
		"LEN(`n`) AS `c`",
		"CHAR_LENGTH(`s`) AS `c`",
		"HASPREFIX(`s`, 'a') AS `c`",
		"HASSUFFIX(`s`, 'c') AS `c`",
		"HASPREFIX(`s`, '') AS `c`",
		"CONTAINS(`s`, 'b') AS `c`",
		"CONTAINS(`n`, '7') AS `c`",
		"STRING.INDEX(`s`, 'b') AS `c`",
		"STRING.SUBSTR(`s`, 1, 2) AS `c`",
		"STRING.SUBSTR(`s`, 1) AS `c`",
		"JOIN(`s`, `n`, '-') AS `c`",
		"JOIN(`s`, `b`, `f`, '/') AS `c`",
		"ONEOF(`s`, `n`) AS `c`",
		"ONEOF(`n`, `m`) AS `c`",
		"ANY(`s`, `n`) AS `c`",
		"EXISTS(`s`) AS `c`",
		"POW(`n`, 2) AS `c`",
		"SQRT(`f`) AS `c`",
		"SQRT(`n`) AS `c`",
		"YY(`Date (Settle)`) AS `c`",
		"MM(`Date (Settle)`) AS `c`",
		"YYMM(`Date (Settle)`) AS `c`",
		"MONTHOFYEAR(`Date (Settle)`) AS `c`",
		"DAYOFWEEK(`Date (Settle)`) AS `c`",
		"HOUROFDAY(`Date (Settle)`) AS `c`",
		"STRFTIME(`Date (Settle)`, '%Y-%m') AS `c`",
		"EXTRACT(`Date (Settle)`, '%d') AS `c`",
		"YY('2021-06-01') AS `c`",
		"SECONDS(`n`) AS `c`",
		"EQ(`n`, 7) AS `c`",
		"NE(`n`, 7) AS `c`",
		"GT(`n`, 0) AS `c`",
		"LE(`n`, 0) AS `c`",
		"NOT(`b`) AS `c`",
		"HASH.MD5(`s`) AS `c`",
		"HASH.SHA256(`s`) AS `c`",
		"ENCODING.B64ENCODE(`s`) AS `c`",
		"ENCODING.B64DECODE(ENCODING.B64ENCODE(`s`)) AS `c`",
		"TODATETIME(`Date (Settle)`) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			assertSameNewColumnRows(t, newColumnCompatData, statement)
			assertSameNewColumnTypes(t, newColumnCompatData, statement)
		})
	}
}

// TestNewColumnV2UnaliasedNames covers a statement without an alias, which v1
// names the way qlbridge does - after the function and its first column - and
// which v2 now names the same.
func TestNewColumnV2UnaliasedNames(t *testing.T) {
	for statement, want := range map[string]string{
		"SUMX(`n`)":            "sumx_n",
		"PLUS(`n`, `m`)":       "plus_n",
		"CONCAT(`s`, '_')":     "concat_s",
		"LEFT(`left (cm)`, 1)": "left_left (cm)",
	} {
		t.Run(statement, func(t *testing.T) {
			outV1, outV2, errV1, errV2 := runNewColumnBoth(t, newColumnCompatData, statement, "")
			if errV1 != nil || errV2 != nil {
				t.Fatalf("v1: %v, v2: %v", errV1, errV2)
			}
			if outV2.GetColumn(want) == nil {
				t.Errorf("v2 has no column %q:\n%s", want, dumpDataSet(outV2))
			}
			found := false
			for _, c := range outV1.Rows[0].Columns {
				found = found || c.ColumnName == want
			}
			if !found {
				t.Errorf("v1 has no column %q either - the expectation is wrong", want)
			}
		})
	}
}

// TestNewColumnV2CompatCorrections pins the statements where v2 deliberately
// answers differently from v1, because v1's answer is corrupt or meaningless.
func TestNewColumnV2CompatCorrections(t *testing.T) {
	// A new column whose name - an alias in lower case, or the name qlbridge
	// derives for an unaliased statement - is an existing column's. v1 checks
	// only for an upper-case " AS `", so it lets these through and the new
	// values overwrite the old column's in its result. v2 refuses them the way
	// v1 refuses `n` + 1 AS `n`.
	for _, statement := range []string{"`n` + 1 as `n`", "SUMX(`n`) as `n`", "`n` + 1"} {
		t.Run(statement, func(t *testing.T) {
			_, _, _, errV2 := runNewColumnBoth(t, newColumnCompatData, statement, "")
			if errV2 == nil || !strings.Contains(errV2.Error(), "column already exists") {
				t.Errorf("want a column already exists error, got %v", errV2)
			}
		})
	}

	// A column whose name reads like an aggregate call is a column: v1 routes
	// the statement to its aggregate path and fails.
	t.Run("a column named like a call", func(t *testing.T) {
		assertNewColumnColumn(t, newColumnCompatData, "`n` AS `sumx(n)`", "sumx(n)",
			[]string{"7", "-7", "<null>", "0", "9"})
	})

	// A float divided by zero: v1 answers ±Inf, v2 a null (see
	// newColumnv2Macros for why).
	t.Run("a float divided by zero", func(t *testing.T) {
		assertNewColumnColumn(t, newColumnCompatData, "`f` / 0 AS `c`", "c",
			[]string{"<null>", "<null>", "<null>", "<null>", "<null>"})
		assertV1Column(t, newColumnCompatData, "`f` / 0 AS `c`", "c",
			[]string{"+Inf", "-Inf", "<null>", "<null>", "+Inf"})
	})

	// AND / OR over an operand that is not a boolean. qlbridge's evaluator
	// answers null for a text or number operand, and for AND over two null
	// booleans; v2 reads such an operand the way v1 reads an IFEL condition
	// (see duckTruthy). Reproducing qlbridge here would mean reproducing its
	// evaluator, which treats the left and right operand differently.
	t.Run("and over a text column", func(t *testing.T) {
		assertNewColumnColumn(t, newColumnCompatData, "`b` && `s` AS `c`", "c",
			[]string{"true", "false", "false", "true", "false"})
		assertV1Column(t, newColumnCompatData, "`b` && `s` AS `c`", "c",
			[]string{"<null>", "<null>", "<null>", "<null>", "<null>"})
	})
	t.Run("and over two nulls", func(t *testing.T) {
		assertNewColumnColumn(t, newColumnCompatData, "`b` && `b` AS `c`", "c",
			[]string{"true", "false", "false", "true", "false"})
		assertV1Column(t, newColumnCompatData, "`b` && `b` AS `c`", "c",
			[]string{"true", "false", "<null>", "true", "false"})
	})

	// tostring over a timestamp: v1 renders the Unix milliseconds in Go's %g
	// float form, v2 the timestamp.
	t.Run("tostring over a timestamp", func(t *testing.T) {
		assertNewColumnColumn(t, newColumnCompatData, "TOSTRING(`Date (Settle)`) AS `c`", "c", []string{
			"2021-01-02T00:00:00Z", "2021-01-03T10:30:00Z", "<null>", "2021-01-05T00:00:00Z", "1999-12-31T23:00:00Z",
		})
		assertV1Column(t, newColumnCompatData, "TOSTRING(`Date (Settle)`) AS `c`", "c", []string{
			"1.6095456e+12", "1.6096698e+12", "<null>", "1.6098048e+12", "9.466812e+11",
		})
	})
}
