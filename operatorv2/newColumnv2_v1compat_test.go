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

// newColumnTextNumbersData has a text column that holds numbers and a word, next to
// a number column and a timestamp, each with a gap.
var newColumnTextNumbersData = [][]string{
	{"s", "n", "t", "d"},
	{"abc", "-1.5", "2.5", "2026-06-19T00:00:00Z"},
	{"x", "", "-3", ""},
	{"", "2", "", "2020-01-01T00:00:00Z"},
	{"12", "7", "abc", "2030-01-01T00:00:00Z"},
}

// TestNewColumnV2TrailingComma covers a comma after a call's last argument, which
// v1 ignores. DuckDB takes one too, but not with a line break before the
// parenthesis.
func TestNewColumnV2TrailingComma(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"IFEL(`s` == 'abc', 1, 2,) AS `c`",
		"IFEL(ISBLANK(`n`), `s`, `t`,\n) AS `c`",
		"CONCAT(`s`, '-',\n   ) AS `c`",
		// projects 127, 202, 203, 209, 226, 228, ... "Positions - ..." building InstrumentId
		"IFEL(`s`==\"Cash Account\",\n     `s`,\n     IFEL(`s`==\"FX Forward\" OR `s`==\"FX Swap\",\n" +
			"         CONCAT(`s`,`t`, \"_\", `d`),\n         IFEL(ISBLANK(`n`),\n              IFEL(ISBLANK(`t`),\n" +
			"                   `s`,\n                   `t`\n                   ),\n              `s`,\n             )\n" +
			"         )\n     )\n\n\n\n AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcome(t, newColumnTextNumbersData, statement)
		})
	}
}

// TestNewColumnV2IsEmpty covers ISEMPTY, which is no function in v1: every call
// answers nothing, so an IFEL over it takes the else branch. DuckDB has no such
// function and fails.
func TestNewColumnV2IsEmpty(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"IFEL(ISEMPTY(`s`),0,1) AS `c`",
		// projects 154, 155 "Data Quality - Completeness - ..."
		"IFEL(ISEMPTY(`n`),0,1) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcome(t, newColumnTextNumbersData, statement)
		})
	}
}

// TestNewColumnV2AbsOfText covers ABS over text, which v1 answers with nothing,
// even where the text is a number; over an IFEL, each row by the branch it takes.
// DuckDB has no abs for text and fails.
func TestNewColumnV2AbsOfText(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"ABS(`t`) AS `c`",
		"ABS(\"-2.5\") AS `c`",
		"ABS(`n`) AS `c`",
		"ABS(IFEL(`s` == 'abc', `t`, `n`)) AS `c`",
		// projects 3, 5, 90 "ACA Mirabella Transactions"
		"ABS(IFEL(ISBLANK(`n`),\"0\",`n`))\n AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcome(t, newColumnTextNumbersData, statement)
		})
	}
}

// TestNewColumnV2ArithmeticWithText covers + - * / over a text column, which v1
// reads as a number next to a number - nothing where the text is not one - and
// answers with nothing next to another text. DuckDB has no arithmetic over text
// and fails.
func TestNewColumnV2ArithmeticWithText(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"`n` + `t` AS `c`",
		"`t` + `n` AS `c`",
		"`n` - `t` AS `c`",
		"`n` * `t` AS `c`",
		"`t` * 2 AS `c`",
		"`t` + `t` AS `c`",
		"MULTIPLY(`t`, 2) AS `c`",
		"PLUS(`n`, `t`) AS `c`",
		"MINUS(`t`, `t`) AS `c`",
		// projects 163, 166 "HSBC - Contract Positions"
		"`n`+`t`+`n` AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcome(t, newColumnTextNumbersData, statement)
		})
	}
}

// TestNewColumnV2IfelNumberAndText covers IFEL branches v1 gives a number on some
// rows and a text on others - including a branch that is a calculation, which is a
// number. An Arrow column has one type, so both are text there. A number next to a
// time is a number (TestNumberOrTimeColumnThroughAggregate).
func TestNewColumnV2IfelNumberAndText(t *testing.T) {
	t.Parallel()
	for _, statement := range []string{
		"IFEL(`s` == 'abc', MULTIPLY(`n`,2), `s`) AS `c`",
		"IFEL(`s` == 'abc', `n` * 2, `s`) AS `c`",
		// projects 4, 91 "ACA Mirabella Positions"
		"IFEL(`s`==\"abc\",`t`,IFEL(`s`!=\"x\" AND `s`=\"12\",`n`,MULTIPLY(`n`,0.01))) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcomeMixed(t, newColumnTextNumbersData, statement)
		})
	}
}

// TestNewColumnV2ConcatNumberText covers a number CONCAT joins, which v1 writes
// the way Go's %v does: from a million up, and below 0.0001, in exponent form
// (2932300 is 2.9323e+06). DuckDB writes it in full. A key built this way is often
// matched against other data, so it has to come out as v1's.
func TestNewColumnV2ConcatNumberText(t *testing.T) {
	t.Parallel()
	data := [][]string{
		{"s", "p", "q"},
		{"a", "29323", "2932300.5"},
		{"b", "2.5", "999999"},
		{"c", "0.000001", "1234567"},
		{"d", "", "12"},
	}
	for _, statement := range []string{
		"CONCAT(`s`, '_', `q`) AS `c`",
		"CONCAT(`s`, '_', `p`) AS `c`",
		"CONCAT(`s`, '_', MULTIPLY(`q`, 2)) AS `c`",
		// project 52, building the key of a trade
		"CONCAT(`s`,\"_\",ROUND(MULTIPLY(100,`p`),0)) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcome(t, data, statement)
		})
	}
}

// TestNewColumnV2DottedColumnName covers a dotted column name that is no column of
// the data: qlbridge reads it as table.column, splitting at the first dot, and so
// reads the column after it - `instruments.CurrencyBase` is CurrencyBase,
// `instruments.CustomClassification.RISK_CLASS` is CustomClassification.RISK_CLASS.
// A name that is a column is read as itself; where nothing after the first dot is a
// column, the column is missing (newColumnv2_missing_test.go). Projects written
// against a dataset with prefixed names run on one without them, as after a Lookup
// that removes the dataset prefix.
func TestNewColumnV2DottedColumnName(t *testing.T) {
	t.Parallel()
	data := [][]string{
		{"InstrumentType", "CurrencyBase", "CurrencyQuote", "CompanyName", "x.y", "y",
			"CustomClassification.RISK_CLASS", "RiskClassFromInstrumentType"},
		{"FX Forward", "EUR", "USD", "", "dotted", "plain", "", "Foreign Exchange"},
		{"Equity Option", "", "", "Cadence Design Systems Inc", "", "p2", "Equity", ""},
		{"Cash Account", "SEK", "", "", "d3", "", "", "Cash/Money Market"},
	}
	for _, statement := range []string{
		"`instruments.CurrencyBase` AS `c`",
		"`x.y` AS `c`",
		"`q.y` AS `c`",
		"`.y` AS `c`",
		"`a.b.y` AS `c`",
		"CONCAT(`instruments.CurrencyBase`,`instruments.CurrencyQuote`) AS `c`",
		"IFEL(ISBLANK(`InstrumentFields.CompanyName`), 'b', 'nb') AS `c`",
		"`y` AS `instruments.y`",
		"CONCAT(`q.x.y`, '-') AS `c`",
		"IFEL(ISBLANK(`instruments.x.y`), 'b', 'nb') AS `c`",
		"CONCAT(`a.b.y`, '-') AS `c`",
		// projects 202, 259-291 "Positions - ...", after a Lookup on instruments that drops the prefix
		"IFEL(ISBLANK(`instruments.CustomClassification.RISK_CLASS`),      `RiskClassFromInstrumentType`," +
			"      `instruments.CustomClassification.RISK_CLASS`) AS `c`",
		// project 233 "Export - Instruments", over the INSTRUMENTS driver's own names
		"IFEL(`InstrumentFields.InstrumentType`==\"Cash Account\",\n     `InstrumentFields.Currency`,\n" +
			"     IFEL(`InstrumentFields.InstrumentType`==\"FX Forward\" OR `InstrumentFields.InstrumentType`==\"FX Swap\",\n" +
			"          CONCAT(`instruments.CurrencyBase`,`instruments.CurrencyQuote`),\n" +
			"          IFEL(`InstrumentFields.InstrumentType`==\"Index Option\" OR `InstrumentFields.InstrumentType`==\"Future Option\",\n" +
			"              `instruments.BloombergIdentifier`,\n              IFEL(ISBLANK(`InstrumentFields.CompanyName`),\n" +
			"                   `InstrumentId`,\n                   `InstrumentFields.CompanyName`\n              )\n          )\n     )\n)\n AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnOutcome(t, data, statement)
		})
	}
}

// TestNewColumnV2Modulus covers %, which qlbridge takes over integers: a float
// operand is truncated first, so 1.5 % 2 is 1.
func TestNewColumnV2Modulus(t *testing.T) {
	t.Parallel()
	data := [][]string{
		{"f", "i"},
		{"1.5", "7"},
		{"2.5", "-5"},
		{"", "4"},
		{"-7.25", ""},
	}
	for _, statement := range []string{
		"`f` % 2 AS `c`",
		"`i` % 3 AS `c`",
		"`i` % `f` AS `c`",
		"IFEL(`f` % 2 == 1,1,0) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			t.Parallel()
			assertSameNewColumnRows(t, data, statement)
		})
	}
}
