//go:build duckdb_arrow

package operatorv2

import (
	"testing"

	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/types"
)

// These tests pin NewColumn statements that prod projects run and that v2 rejected
// where v1 computes a value. Every case runs v1 and v2 over the same data and
// requires v1's rows and type, or an error where v1 fails too
// (assertSameNewColumnOutcome).

// newColumnV1CompatData has a text column, numbers with gaps, a timestamp, dates
// kept as text (one of them a repeated header, one in a format v1 cannot read),
// currency codes, and the columns of the prod statements below.
var newColumnV1CompatData = [][]string{
	{"s", "n", "x", "y", "z", "InstrumentTyp", "Volym", "Värd.kurs (lokal valuta)", "Kontraktstorlek", "Price",
		"Currency", "FxRate", "InstrumentClass", "ExpiryDateTime", "CUSIP", "Ex Date"},
	{"abc", "1.5", "2", "3", "4", "TIND", "10", "2.5", "100", "7",
		"SEK", "0.0967", "Future", "2026-06-19T00:00:00Z", "G520AB674", "2026-06-19"},
	{"x", "", "", "3", "4", "AKT", "20", "", "1", "8",
		"USD", "10.5", "Equity", "", "", "EffectiveDate"},
	{"", "2", "5", "", "1", "TIND", "", "3", "50", "",
		"SEK", "", "Future", "", "928856301", ""},
	{"12", "7", "1", "1", "1", "AKT", "5", "1", "1", "2",
		"", "1", "", "2027-01-01T00:00:00Z", "", "19.06.2026"},
	{"pad", "3", "4", "2", "1", "AKT", "1", "1", "1", "1",
		"SEK", "1", "Equity", "2030-01-01T00:00:00Z", "", "2099-01-01"},
}

// assertSameNewColumnOutcomeMixed is assertSameNewColumnOutcome for a statement
// whose column v1 fills with values of different types (an IFEL whose branches
// differ: a Long 1 on some rows, text on others). An Arrow column has one type:
// a number type where v1 mixes number types, text otherwise, each value rendered
// as v1 renders it; the rows still have to read the same. Where v1's column has
// one type, v2's has to be that type.
func assertSameNewColumnOutcomeMixed(t *testing.T, data [][]string, statement string) {
	t.Helper()
	outV1, _, errV1, errV2 := runNewColumnBoth(t, data, statement, "")
	if errV1 != nil {
		if errV2 == nil {
			t.Fatalf("v1 fails (%v) but v2 succeeds", errV1)
		}
		return
	}
	assertSameNewColumnRows(t, data, statement)
	v1Types := map[types.CellDataType]bool{}
	for _, r := range outV1.Rows {
		if c := r.GetColumn("c"); c != nil && c.CellValue != nil && c.CellValue.DataType != types.NilType {
			v1Types[c.CellValue.DataType] = true
		}
	}
	if len(v1Types) < 2 {
		assertSameNewColumnTypes(t, data, statement)
		return
	}
	_, outV2, _, _ := runNewColumnBoth(t, data, statement, "")
	got := conversion.FiltrifyType(outV2.GetColumn("c").DataType())
	allNumbers := true
	for typ := range v1Types {
		allNumbers = allNumbers && isNumericCellType(typ)
	}
	switch {
	case allNumbers && !isNumericCellType(got):
		t.Errorf("v1 mixes number types %v in column c, so v2's has to be a number type, not %s", v1Types, got)
	case !allNumbers && got != types.StringType:
		t.Errorf("v1 mixes %v in column c, so v2's has to be text, not %s", v1Types, got)
	}
}

// TestNewColumnV2IfelBranchTypes covers IFEL over branches of different types,
// which v1 evaluates row by row and DuckDB's CASE cannot: an empty text next to a
// number or a time is a null in v1, and text next to a number or a time gives
// each row its own type.
func TestNewColumnV2IfelBranchTypes(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"IFEL(`s` == 'abc', `n`, \"\") AS `c`",
		"IFEL(`s` == 'abc', \"\", `n`) AS `c`",
		"IFEL(`s` == 'abc', `ExpiryDateTime`, \"\") AS `c`",
		"IFEL(`s` == 'abc', 1, `s`) AS `c`",
		"IFEL(`s` == 'abc', `s`, 1) AS `c`",
		"IFEL(`s` == 'abc', `n`, `s`) AS `c`",
		"IFEL(`s` == 'abc', 1, 'one') AS `c`",
		"IFEL(`s` == 'abc', `n`, IFEL(`s` == 'x', `x`, \"\")) AS `c`",
		// branches of one type stay as they were
		"IFEL(`s` == 'abc', `s`, \"\") AS `c`",
		"IFEL(`s` == 'abc', `n`, `x`) AS `c`",
		"IFEL(`s` == 'abc', 1, 2.5) AS `c`",
		// an empty branch next to text is compared as text
		"IFEL(IFEL(`s` == 'abc', `s`, \"\") == \"\", 'empty', 'not') AS `c`",
		// projects 92, 93, 94 "Morningstar: Price Check Avanza ..."
		"IFEL(`Currency`==\"SEK\",`FxRate`,\"\") AS `c`",
		// projects 148, 156 "Limina: Stamdatakontroll - ..."
		"IFEL(`InstrumentClass`==\"Future\",`ExpiryDateTime`,\"\") AS `c`",
		// project 128 "Limina: FX"
		"IFEL(`InstrumentClass`==\"Future\",`FxRate`,\nIFEL(`InstrumentClass`==\"Equity\",`n`,\"\")\n) AS `c`",
		// projects 81, 82 "... Trade Date Position T-1"
		"IFEL(ISBLANK(`s`),\nIFEL(ISBLANK(`CUSIP`)=TRUE,1,`CUSIP`),\n`s`) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcomeMixed(t, newColumnV1CompatData, statement)
		})
	}
}

// TestNewColumnV2NumberComparedWithText covers a number column compared with text
// that is not a number. v1's = gives a null, so IFEL takes the else branch for every
// row, and != is true only where the number is null; DuckDB would try to read the
// text as a number and fail. Text that is a number still compares as a number.
// (The comparison as the whole statement is not pinned: v1 leaves the cell out of
// some rows there.)
func TestNewColumnV2NumberComparedWithText(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"IFEL(`n` == \"JPY\", 1, 2) AS `c`",
		"IFEL(`n` = \"JPY\", 1, 2) AS `c`",
		"IFEL(\"JPY\" == `n`, 1, 2) AS `c`",
		"IFEL(`n` != \"JPY\", 1, 2) AS `c`",
		"IFEL(`n` == \"1.5\", 1, 2) AS `c`",
		"IFEL(`n` != \"2\", 1, 2) AS `c`",
		// projects 132, 135, 141 "WS: ... Utländska Indexfonder / Cash Accruals": a column of
		// currency codes changed to a number, so every value is null
		"IFEL(`n`==\"JPY\",\nDIVIDE(`Värd.kurs (lokal valuta)`,100),`Värd.kurs (lokal valuta)`) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcome(t, newColumnV1CompatData, statement)
		})
	}
}

// TestNewColumnV2TextComparedWithTime covers a text column compared with a time.
// v1 reads the text as a time the way qlbridge reads any value (value.ValueToTime)
// and compares; text it cannot read - a repeated header row, a format it does not
// know - does not compare, and a null on one side makes only != true. Text left of a
// date (TODAY, TODATE) does not compare at all. DuckDB cannot compare text with a
// time at all, or fails on the first value it cannot convert.
func TestNewColumnV2TextComparedWithTime(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"IFEL(`Ex Date` < PLUSDAYS(TODAY(), -6), 'lt', 'ge') AS `c`",
		"IFEL(`Ex Date` == TODAY(), 'eq', 'ne') AS `c`",
		"IFEL(`Ex Date` >= PLUSDAYS(TODAY(), 0), 'ge', 'lt') AS `c`",
		"IFEL(`Ex Date` != TODAY(), 'ne', 'eq') AS `c`",
		"IFEL(TODAY() > `Ex Date`, 'past', 'not') AS `c`",
		"IFEL(`Ex Date` < `ExpiryDateTime`, 'before', 'not') AS `c`",
		"IFEL(`Ex Date` <= TODATE('2026-07-01'), 'le', 'gt') AS `c`",
		"IFEL(`Ex Date` < TODAY(), 'lt', 'ge') AS `c`",
		"IFEL(TODATE('2026-07-01') >= `Ex Date`, 'ge', 'lt') AS `c`",
		"IFEL(`Ex Date` != NOW(), 'ne', 'eq') AS `c`",
		"IFEL(`Ex Date` <> PLUSDAYS(TODAY(), 0), 'ne', 'eq') AS `c`",
		"IFEL(TODAY() != `Ex Date`, 'ne', 'eq') AS `c`",
		"IFEL(`Ex Date` != `ExpiryDateTime`, 'ne', 'eq') AS `c`",
		"IFEL(`Ex Date` == `ExpiryDateTime`, 'eq', 'ne') AS `c`",
		"IFEL(TODATETIME('2026-07-01') >= `Ex Date`, 'ge', 'lt') AS `c`",
		// project 48 "SEB: Dividend Reconciliation TD-6", 125 "SEB: Auto FX"
		"IFEL(`Ex Date`==TODAY(),\"Ta bort\",\nIFEL(`Ex Date`<PLUSDAYS(TODAY(),-6),\"Ta bort\",\nIFEL(`Ex Date`>=PLUSDAYS(TODAY(),0),\"Ta bort\",\"Behåll\")))\n\n AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcome(t, newColumnV1CompatData, statement)
		})
	}
}

// TestNewColumnV2TextOperandOfLogic covers a text given to OR or AND as an
// operand, which reads like a second value to compare with but is not one: v1
// answers the whole OR or AND with nothing, even where the comparison next to it is
// true, so IFEL takes the else branch for every row. DuckDB cannot read the text as
// a bool and fails.
func TestNewColumnV2TextOperandOfLogic(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"IFEL(`s` == 'abc' OR 'x', 1, 2) AS `c`",
		"IFEL(`s` == 'abc' AND 'x', 1, 2) AS `c`",
		"IFEL(`s` == 'abc' or 'x', 1, 2) AS `c`",
		"IFEL(`s` == 'abc' OR 'x' OR `s` == 'x', 1, 2) AS `c`",
		"IFEL(`s` == 'abc' OR 'x' AND `s` == 'x', 1, 2) AS `c`",
		"IFEL(`s` == 'x' OR `s` == 'abc' AND 'x', 1, 2) AS `c`",
		"IFEL(`s` == 'x' AND `s` == 'abc' OR 'x', 1, 2) AS `c`",
		"IFEL(`s` == 'abc' OR `s` == 'x', 1, 2) AS `c`",
		"IFEL(`Currency`==\"SEK\" OR \"USD\", 1, 2) AS `c`",
		// projects 132, 135, 141 "WS: ... Utländska Indexfonder / Cash Accruals", over a
		// column of currency codes changed to a number
		"IFEL(`n`==\"GBP\" OR \"ZAR\",DIVIDE(`Värd.kurs (lokal valuta)`,100),`Värd.kurs (lokal valuta)`) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcome(t, newColumnV1CompatData, statement)
		})
	}
}

// TestNewColumnV2VariadicArithmetic covers MULTIPLY and PLUS over more than two
// arguments, which v1 folds over all of them (a null anywhere gives a null).
// MINUS and DIVIDE take exactly two in v1, which a parse error enforces.
func TestNewColumnV2VariadicArithmetic(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"MULTIPLY(`x`, `y`, `z`) AS `c`",
		"PLUS(`x`, `y`, `z`) AS `c`",
		"MULTIPLY(`x`, `y`, `z`, `x`) AS `c`",
		"PLUS(1, `x`, 2.5) AS `c`",
		"MULTIPLY(`x`, PLUS(`y`, `z`, 1), 2) AS `c`",
		"MINUS(`x`, `y`, `z`) AS `c`",
		"DIVIDE(`x`, `y`, `z`) AS `c`",
		// project 140 "WS: Avstämning inför NAV - Alla Fonder - Positions"
		"IFEL(`InstrumentTyp`=\"TIND\", \nMULTIPLY(`Volym`, `Värd.kurs (lokal valuta)`, `Kontraktstorlek`), \nMULTIPLY(`Price`,`Volym`)\n) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcome(t, newColumnV1CompatData, statement)
		})
	}
}
