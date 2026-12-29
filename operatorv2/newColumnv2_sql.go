//go:build duckdb_arrow

package operatorv2

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/araddon/qlbridge/value"
	"github.com/liminaab/filtrify/types"
)

// This file is the lmnqlbridge-to-DuckDB translation for a NewColumn statement.
//
// It is separate from translateToDuckSQL because the two translate different
// things. That one handles queries this package *builds* - the filter and
// group-by builders emit a small, known set of constructs - so it only needs to
// cover what those builders write. A NewColumn statement is written by whoever
// configured the transformation, so it can name any function in the lmnqlbridge
// vocabulary and combine them freely. What follows therefore covers the whole
// vocabulary (lmnqlbridge/common.go's operators map), and reproduces what each
// of those Go implementations computes rather than what its name suggests.
//
// Two mechanisms, chosen per function:
//
//   - A macro in newColumnv2Macros, when the semantics fit one expression. This
//     is the default; the macros carry a lmnfn_ prefix for the reason given
//     there.
//   - A rewrite below, when they do not - when the argument count varies
//     (concat), the expansion depends on a column's type (lmnagg), or DuckDB's
//     parser will not accept the form at all (the infix operators).

// newColumnFuncPrefix namespaces every compatibility macro.
//
// Prefixing is not cosmetic, it is what makes the macros work at all. A DuckDB
// macro cannot shadow a builtin it calls: `CREATE MACRO round(x, n) AS
// round(CAST(x AS DOUBLE), ...)` binds the inner round to itself and the query
// fails with "Max expression depth limit of 1000 exceeded". Several lmnqlbridge
// names (round, abs, trim, length, median, first, last, concat) are also DuckDB
// builtins whose behaviour differs, and some (left, right, date, time) are
// reserved words a macro cannot be named after at all. Renaming every function
// call to a prefixed macro sidesteps both problems uniformly, so no function
// needs to be special-cased for merely sharing a name with a builtin.
const newColumnFuncPrefix = "lmnfn_"

// duckValueText renders a value as text the way v1's CellValue.ToString does.
// It is the basis of concat and length, both of which are defined in terms of
// a value's text form, so the two disagreements with DuckDB's own CAST have to
// be fixed in one place:
//
//   - Floats. v1 uses strconv.FormatFloat(v, 'f', -1, 64), which writes a whole
//     number as "175000"; DuckDB's CAST writes "175000.0". A float with no
//     fractional part therefore goes through HUGEINT. The 1e15 bound keeps that
//     path to values where every digit is exact; past it strconv switches to
//     scientific notation anyway, so CAST already matches.
//   - Timestamps. v1 formats one with time.RFC3339; DuckDB's CAST writes
//     "2020-01-01 12:00:00+00". Date and time of day already agree
//     ("2006-01-02" and "15:04:05").
//
// Every branch is written to bind for any input type, not only the one the
// typeof() guard selects: DuckDB inlines a macro and binds all of its branches,
// so a strftime(x, ...) that only runs for a timestamp still has to type-check
// when x is a double. Hence the try_cast inside the timestamp branch - a plain
// cast there fails to bind the whole query. Same reason the numeric comparison
// is reached through CAST rather than being applied to x directly.
const duckValueText = `CREATE MACRO ` + newColumnFuncPrefix + `text(x) AS CASE
	WHEN x IS NULL THEN NULL
	WHEN typeof(x) IN ('TIMESTAMP', 'TIMESTAMP WITH TIME ZONE')
		THEN strftime(try_cast(x AS TIMESTAMP), '%Y-%m-%dT%H:%M:%SZ')
	WHEN typeof(x) IN ('DOUBLE', 'FLOAT')
		AND CAST(x AS DOUBLE) = floor(CAST(x AS DOUBLE))
		AND abs(CAST(x AS DOUBLE)) < 1e15
		THEN CAST(CAST(x AS HUGEINT) AS VARCHAR)
	ELSE CAST(x AS VARCHAR) END`

// duckAsTimestamp reads a value the way qlbridge's time builtins do (yy, mm,
// dayofweek, strftime, ...): a temporal value as itself, anything else as its
// text form parsed as a date, which fails to a null.
const duckAsTimestamp = `CREATE MACRO ` + newColumnFuncPrefix + `as_ts(x) AS CASE
	WHEN typeof(x) IN ('TIMESTAMP', 'TIMESTAMP WITH TIME ZONE', 'DATE') THEN try_cast(x AS TIMESTAMP)
	ELSE try_cast(CAST(x AS VARCHAR) AS TIMESTAMP) END`

// duckTruthy reproduces qlbridge's getArgBooleanValue, which is how v1 reads a
// non-boolean as a condition: a null is false, text is true when non-empty, a
// number when non-zero, and anything else - a timestamp, a date - is true. SQL
// has no such coercion (a null operand makes AND yield null rather than false),
// so the boolean operators are routed through this.
const duckTruthy = `CREATE MACRO ` + newColumnFuncPrefix + `truthy(x) AS CASE
	WHEN x IS NULL THEN false
	WHEN typeof(x) = 'BOOLEAN' THEN try_cast(x AS BOOLEAN)
	WHEN typeof(x) = 'VARCHAR' THEN CAST(x AS VARCHAR) <> ''
	WHEN try_cast(x AS DOUBLE) IS NOT NULL THEN try_cast(x AS DOUBLE) <> 0
	ELSE true END`

// duckEmptyToNull is the last thing applied to a statement's result.
//
// v1 stores a cell by scanning it into a qlbridge value and converting that, and
// an empty string arrives as a NilType cell rather than a StringType one holding
// it - so SPLIT past the end of its input, or a bare empty-string literal, is a
// null in v1's output. It is also how the conversion package reads an empty cell
// (appendData appends a null for a zero-length string), so a null is what the
// rest of the library means by an empty text value. DuckDB keeps the empty
// string, so it is mapped here.
//
// A NaN - 0.0 / 0, a weighted average over weights that sum to zero with
// nothing to weigh - is a null too: v1 stores a NaN float as no value.
//
// The typeof() guard is what keeps this from touching a non-text result: only a
// VARCHAR can be the empty string, and a numeric 0 must stay 0.
const duckEmptyToNull = `CREATE MACRO ` + newColumnFuncPrefix + `result(x) AS CASE
	WHEN typeof(x) = 'VARCHAR' AND CAST(x AS VARCHAR) = '' THEN NULL
	WHEN typeof(x) IN ('DOUBLE', 'FLOAT') AND isnan(try_cast(x AS DOUBLE)) THEN NULL
	ELSE x END`

// duckNumber reads a value the way v1's arithmetic functions do: a number as
// itself and anything else - text that happens to hold digits included - as no
// value. lmnqlbridge's PLUS, ROUND, MINX and the rest only accept a numeric
// qlbridge value, so PLUS('3', 1) is a null there.
const duckNumber = `CREATE MACRO ` + newColumnFuncPrefix + `num(x) AS CASE
	WHEN typeof(x) IN ('TINYINT', 'SMALLINT', 'INTEGER', 'BIGINT', 'HUGEINT', 'UTINYINT', 'USMALLINT', 'UINTEGER', 'UBIGINT', 'FLOAT', 'DOUBLE')
		OR typeof(x) LIKE 'DECIMAL%' THEN try_cast(x AS DOUBLE) END`

// newColumnv2Macros teaches DuckDB the lmnqlbridge function vocabulary, one
// macro per function, measured against the Go implementation in
// lmnqlbridge/operator rather than against the name.
//
// plusdays casts a TIMESTAMP WITH TIME ZONE through TIMESTAMP, which is only the
// identity it is meant to be because executeSQLQueryDuckWith pins the session
// timezone to UTC.
//
// The SET makes DuckDB's division v1's. qlbridge divides two integers as
// integers, truncating toward zero (7 / 2 is 3, -7 / 2 is -3), which is what
// integer_division turns `/` into for integer operands; an integer division by
// zero is a null in both. A float on either side still divides as floats.
//
// The one place the two still differ is a float divided by zero: qlbridge
// answers ±Inf, and with integer_division on DuckDB's `/` answers a null for
// every zero divisor. Telling the two apart would mean parsing the operands of
// every `/` in the statement; a null is the answer v1 gives for 0 / 0 and for an
// integer divisor of zero, and unlike ±Inf it survives a JSON export.
var newColumnv2Macros = append([]string{
	`SET integer_division = true`,
	duckValueText,
	duckNumber,
	duckAsTimestamp,
	duckTruthy,
	duckEmptyToNull,
	duckModulus,
}, buildNewColumnMacros()...)

// newColumnMacroBodies is each lmnqlbridge function's DuckDB expansion, keyed by
// the name it is called by. The comment on a line says what v1 does that the
// obvious spelling would not.
var newColumnMacroBodies = map[string]string{
	// --- arithmetic ------------------------------------------------------
	// v1 answers a null for a row whose value a function cannot read
	// (PLUS(`name`, 1), TODATE('abc'), LEFT(`s`, 'x')), where a plain CAST fails
	// the whole statement. The arithmetic functions read only numbers (see
	// duckNumber); the rest go through try_cast.
	//
	// v1's PLUS/MINUS/MULTIPLY/DIVIDE all compute in float64 and return a
	// NumberValue whatever they are given, so PLUS(3, 5) is 8.0 rather than the
	// integer 8 DuckDB's + would produce. Hence the casts.
	"plus(a, b)":     newColumnFuncPrefix + `num(a) + ` + newColumnFuncPrefix + `num(b)`,
	"minus(a, b)":    newColumnFuncPrefix + `num(a) - ` + newColumnFuncPrefix + `num(b)`,
	"multiply(a, b)": newColumnFuncPrefix + `num(a) * ` + newColumnFuncPrefix + `num(b)`,
	// v1 returns nil for a zero divisor rather than an error or an infinity.
	"divide(a, b)": `CASE WHEN ` + newColumnFuncPrefix + `num(b) = 0 THEN NULL
		ELSE ` + newColumnFuncPrefix + `num(a) / ` + newColumnFuncPrefix + `num(b) END`,
	// v1's ABS returns an int for an int and a float otherwise. This is the
	// float form; rewriteAbs points a call over an integer column at abs_int.
	"abs(x)":     `abs(` + newColumnFuncPrefix + `num(x))`,
	"abs_int(x)": `abs(x)`,
	// round and floorx take a digit count, which v1 applies as
	// math.Round(x*10^n)/10^n. DuckDB's round(x, n) is the same thing; floor has
	// no two-argument form, so it is written out.
	"round(x, n)":  `round(` + newColumnFuncPrefix + `num(x), try_cast(n AS INTEGER))`,
	"floorx(x, u)": `floor(` + newColumnFuncPrefix + `num(x) * pow(10, try_cast(u AS DOUBLE))) / pow(10, try_cast(u AS DOUBLE))`,
	// minx/maxx are the two-argument forms. v1 answers a null when either
	// argument is not a number; DuckDB's least/greatest skip a null argument
	// instead, so the null is checked for first.
	"minx(a, b)": `CASE WHEN ` + newColumnFuncPrefix + `num(a) IS NULL OR ` + newColumnFuncPrefix + `num(b) IS NULL THEN NULL
		ELSE least(` + newColumnFuncPrefix + `num(a), ` + newColumnFuncPrefix + `num(b)) END`,
	"maxx(a, b)": `CASE WHEN ` + newColumnFuncPrefix + `num(a) IS NULL OR ` + newColumnFuncPrefix + `num(b) IS NULL THEN NULL
		ELSE greatest(` + newColumnFuncPrefix + `num(a), ` + newColumnFuncPrefix + `num(b)) END`,

	// --- text ------------------------------------------------------------
	// v1's length is len(string) in Go - a byte count, not a character count -
	// and returns 0 rather than nil for a null input. encode() gives the byte
	// count; strlen() would count characters and disagree on any non-ASCII text.
	// It measures the value's v1 text form, not DuckDB's, so LENGTH over a float
	// column counts the digits v1 would have rendered.
	"length(x)": `COALESCE(octet_length(encode(` + newColumnFuncPrefix + `text(x))), 0)`,
	// v1 trims with strings.TrimSpace, whose set is wider than the single space
	// DuckDB's trim() defaults to.
	"trim(x)": `trim(CAST(x AS VARCHAR), chr(32) || chr(9) || chr(10) || chr(13) || chr(11) || chr(12))`,
	// left/right are byte-exact in DuckDB for ASCII and character-based beyond
	// it, same as v1's s[:n] on a byte slice for ASCII. The cast is what lets
	// them apply to a non-text column, which v1 allows via ValueToString.
	"left(s, n)":  `left(CAST(s AS VARCHAR), try_cast(n AS BIGINT))`,
	"right(s, n)": `right(CAST(s AS VARCHAR), try_cast(n AS BIGINT))`,
	// v1's split is 1-indexed and returns "" when the index is past the end.
	// DuckDB's list indexing is also 1-based but yields NULL out of range, and a
	// 0 or negative index means something else entirely there, so both are
	// folded to the empty string.
	"split(s, sep, n)": `CASE WHEN try_cast(n AS BIGINT) IS NULL THEN NULL
		WHEN try_cast(n AS BIGINT) < 1 THEN ''
		ELSE COALESCE(str_split(CAST(s AS VARCHAR), CAST(sep AS VARCHAR))[try_cast(n AS BIGINT)], '') END`,
	"replace(s, a, b)": `replace(CAST(s AS VARCHAR), CAST(a AS VARCHAR), CAST(b AS VARCHAR))`,
	// containsx/notcontainsx answer false/true for an empty needle or haystack
	// rather than letting contains() decide (it calls every string a substring
	// of itself, so '' would match everything).
	"containsx(a, b)": `CASE WHEN a IS NULL OR b IS NULL
		OR CAST(a AS VARCHAR) = '' OR CAST(b AS VARCHAR) = '' THEN false
		ELSE contains(CAST(a AS VARCHAR), CAST(b AS VARCHAR)) END`,
	"notcontainsx(a, b)": `CASE WHEN a IS NULL OR b IS NULL
		OR CAST(a AS VARCHAR) = '' OR CAST(b AS VARCHAR) = '' THEN true
		ELSE NOT contains(CAST(a AS VARCHAR), CAST(b AS VARCHAR)) END`,
	// v1's isblank is true for a null, and for text that is empty after
	// TrimSpace; anything non-text and non-null is false. The typeof guard is
	// what keeps a numeric 0 from being called blank.
	"isblank(x)": `CASE WHEN x IS NULL THEN true
		WHEN typeof(x) IN ('VARCHAR', 'BLOB') THEN trim(CAST(x AS VARCHAR)) = ''
		ELSE false END`,

	// --- conditional -----------------------------------------------------
	// v1's IFEL takes the else branch for a null and for the boolean false, and
	// the then branch for anything else - including 0, '0', '' and the text
	// 'false', which are values rather than false. try_cast only runs for an
	// actual boolean, so a text or number condition never has to convert.
	// Each argument appears once in the expansion: DuckDB inlines a macro argument
	// at every reference, so an argument written twice doubles a nested IFEL's size
	// per level. The condition is read once, through a lambda over a one-element
	// list.
	"ifel(c, a, b)": `CASE WHEN list_transform([c], lambda v: v IS NULL OR (typeof(v) = 'BOOLEAN' AND NOT try_cast(v AS BOOLEAN)))[1]
		THEN b ELSE a END`,
	// v1's EVAL returns its argument untouched; it exists only to group a
	// condition in the qlbridge parser.
	"eval(x)": `x`,

	// --- temporal --------------------------------------------------------
	// todate/totime parse text into a date / time of day, matching v1's
	// civil.ParseDate and its ParseTime (which accepts 15:04:05.999999999,
	// 15:04:05 and 15:04 - all three of which DuckDB's TIME cast also takes).
	"todate(x)": `try_cast(CAST(x AS VARCHAR) AS DATE)`,
	"totime(x)": `try_cast(CAST(x AS VARCHAR) AS TIME)`,
	// date/time build a value from numeric parts, and v1 answers a null for
	// parts out of range (month 13, hour 25); try() turns DuckDB's error into
	// that null.
	"date(y, m, d)": `try(make_date(try_cast(y AS BIGINT), try_cast(m AS BIGINT), try_cast(d AS BIGINT)))`,
	// time reads each part as a number truncated to an int, and anything else -
	// a null included - as 0.
	"time(h, m, s)": `try(make_time(CAST(trunc(COALESCE(` + newColumnFuncPrefix + `num(h), 0)) AS BIGINT),
		CAST(trunc(COALESCE(` + newColumnFuncPrefix + `num(m), 0)) AS BIGINT),
		trunc(COALESCE(` + newColumnFuncPrefix + `num(s), 0))))`,
	// datetimeutc is Go's time.Date, which normalises out-of-range parts rather
	// than rejecting them: month 13 of 2020 is January 2021, day 0 the last day
	// of the month before. Adding each part to the first instant of the year
	// does the same carrying.
	"datetimeutc(y, mo, d, h, mi, se)": `try(make_timestamp(try_cast(y AS BIGINT), 1, 1, 0, 0, 0)
		+ to_months(try_cast(mo AS INTEGER) - 1) + to_days(try_cast(d AS INTEGER) - 1)
		+ to_hours(try_cast(h AS BIGINT)) + to_minutes(try_cast(mi AS BIGINT))
		+ to_microseconds(CAST(try_cast(se AS DOUBLE) * 1000000 AS BIGINT)))`,
	"today()": `current_date`,
	// v1's plusdays returns a TimeValue - a timestamp - whatever it was handed,
	// including for a date column, so the cast to TIMESTAMP is deliberate and
	// not a widening of what DuckDB would do with date + integer. It is a
	// try_cast because v1 rejects a time of day here (plusDaysEval only accepts
	// TimeType, StringType and DateType) and returns nil for it; a plain cast
	// would instead fail to bind, since DuckDB has no TIME -> TIMESTAMP cast.
	"plusdays(d, n)": `try_cast(d AS TIMESTAMP) + to_days(CAST(n AS INTEGER))`,

	// --- aggregates ------------------------------------------------------
	// Every numeric aggregate reads its argument through try_cast rather than
	// relying on DuckDB's implicit conversion. v1's aggregators take any column
	// and ignore the values they cannot read as a number - sumx over a text
	// column is 0 there, not an error - whereas sum(VARCHAR) does not bind in
	// DuckDB and would fail the whole query. try_cast keeps the statement valid
	// and yields NULL for the values that are not numbers, which is this
	// package's reading of "nothing to add up" (see the note on
	// NewColumnOperatorv2).
	// COALESCE is v1's zero seed: a column with nothing to add up sums to 0.
	"sumx(x)": `COALESCE(sum(try_cast(x AS DOUBLE)), 0)`,
	// v1's average counts every row it is handed and only adds the ones that
	// carry a number, so [null, 5, 2] averages to 7/3. SQL's avg() divides by
	// the non-null count instead.
	"average(x)": `( COALESCE(sum(try_cast(x AS DOUBLE)), 0) / count(*) )`,
	// lmnqlbridge rounds the weighted average to two decimals. It divides in
	// float64, so weights that sum to zero give ±Inf. The division is written as
	// divide(): the session's `/` answers a null for any zero divisor (see
	// newColumnv2Macros), while the function keeps IEEE semantics.
	"weighted_average(v, w)": `round(divide(sum(try_cast(v AS DOUBLE) * try_cast(w AS DOUBLE)), sum(try_cast(w AS DOUBLE))), 2)`,
	// mincol/maxcol are DuckDB's min/max, NOT v1's - see the note on
	// NewColumnOperatorv2 for why this one difference is deliberate. They are
	// still restricted to numbers, which is what v1's accumulators read.
	"mincol(x)": `min(try_cast(x AS DOUBLE))`,
	"maxcol(x)": `max(try_cast(x AS DOUBLE))`,

	// --- qlbridge builtins -------------------------------------------------
	// v1 also resolves qlbridge's own builtins (expr/builtins), so statements
	// written against them have to keep working. The dotted ones (string.*,
	// hash.*, encoding.*) are renamed to an underscore form by
	// rewriteDottedFuncNames. Each body follows the Go implementation; a builtin
	// that answers "not ok" there yields a null in v1's output.
	"tolower(x)":          `lower(` + newColumnFuncPrefix + `text(x))`,
	"string_lowercase(x)": `lower(` + newColumnFuncPrefix + `text(x))`,
	"string_uppercase(x)": `upper(` + newColumnFuncPrefix + `text(x))`,
	// string.titlecase is strings.Title: the first letter of every word upper
	// cased and the rest left alone, a word starting after anything that is not
	// a letter, a digit or an underscore.
	"string_titlecase(x)": `CASE WHEN x IS NULL THEN NULL ELSE array_to_string([
		CASE WHEN i = 1 OR NOT regexp_matches(substr(` + newColumnFuncPrefix + `text(x), i - 1, 1), '[\p{L}\p{N}_]')
			THEN upper(substr(` + newColumnFuncPrefix + `text(x), i, 1)) ELSE substr(` + newColumnFuncPrefix + `text(x), i, 1) END
		FOR i IN range(1, length(` + newColumnFuncPrefix + `text(x)) + 1)], '') END`,
	"tostring(x)":     newColumnFuncPrefix + `text(x)`,
	"strip(x)":        `CASE WHEN typeof(x) = 'VARCHAR' THEN trim(CAST(x AS VARCHAR), ' ' || chr(10) || chr(9) || chr(13)) END`,
	"string_strip(x)": `CASE WHEN typeof(x) = 'VARCHAR' THEN trim(CAST(x AS VARCHAR), ' ' || chr(10) || chr(9) || chr(13)) END`,
	// toint reads a timestamp as Unix milliseconds and truncates a float.
	"toint(x)": `CASE WHEN typeof(x) = 'BOOLEAN' THEN NULL
		WHEN typeof(x) IN ('TIMESTAMP', 'TIMESTAMP WITH TIME ZONE') THEN epoch_ms(try_cast(x AS TIMESTAMP))
		ELSE CAST(trunc(try_cast(x AS DOUBLE)) AS BIGINT) END`,
	"tonumber(x)": `CASE WHEN typeof(x) = 'BOOLEAN' THEN NULL ELSE try_cast(x AS DOUBLE) END`,
	// tobool is strconv.ParseBool over the value's text.
	"tobool(x)": `CASE WHEN ` + newColumnFuncPrefix + `text(x) IN ('1', 't', 'T', 'TRUE', 'true', 'True') THEN true
		WHEN ` + newColumnFuncPrefix + `text(x) IN ('0', 'f', 'F', 'FALSE', 'false', 'False') THEN false END`,
	// len counts the bytes of a string and answers 0 for anything else.
	"len(x)": `CASE WHEN x IS NULL THEN NULL
		WHEN typeof(x) = 'VARCHAR' THEN octet_length(encode(CAST(x AS VARCHAR))) ELSE 0 END`,
	// hasprefix/hassuffix read a null subject as the empty string and give up
	// on an empty affix.
	"hasprefix(s, p)": `CASE WHEN COALESCE(` + newColumnFuncPrefix + `text(p), '') = '' THEN NULL
		ELSE starts_with(COALESCE(` + newColumnFuncPrefix + `text(s), ''), ` + newColumnFuncPrefix + `text(p)) END`,
	"hassuffix(s, p)": `CASE WHEN COALESCE(` + newColumnFuncPrefix + `text(p), '') = '' THEN NULL
		ELSE ends_with(COALESCE(` + newColumnFuncPrefix + `text(s), ''), ` + newColumnFuncPrefix + `text(p)) END`,
	// contains answers false, not null, when either side is missing or empty.
	"contains(a, b)": `CASE WHEN COALESCE(` + newColumnFuncPrefix + `text(a), '') = ''
		OR COALESCE(` + newColumnFuncPrefix + `text(b), '') = '' THEN false
		ELSE contains(` + newColumnFuncPrefix + `text(a), ` + newColumnFuncPrefix + `text(b)) END`,
	// string.index is strings.Index: a 0-based byte offset, null when absent.
	"string_index(s, sub)": `CASE WHEN s IS NULL THEN NULL
		WHEN strpos(` + newColumnFuncPrefix + `text(s), COALESCE(` + newColumnFuncPrefix + `text(sub), '')) = 0 THEN NULL
		ELSE strpos(` + newColumnFuncPrefix + `text(s), COALESCE(` + newColumnFuncPrefix + `text(sub), '')) - 1 END`,
	// string.substr is s[a:] or s[a:b]: null for a bound past the end.
	"string_substr(s, a, b := NULL)": `CASE WHEN s IS NULL OR try_cast(a AS BIGINT) IS NULL OR try_cast(a AS BIGINT) < 0
		OR octet_length(encode(` + newColumnFuncPrefix + `text(s))) < try_cast(a AS BIGINT) THEN NULL
		WHEN b IS NULL THEN substr(` + newColumnFuncPrefix + `text(s), try_cast(a AS BIGINT) + 1)
		WHEN try_cast(b AS BIGINT) < try_cast(a AS BIGINT)
			OR octet_length(encode(` + newColumnFuncPrefix + `text(s))) < try_cast(b AS BIGINT) THEN NULL
		ELSE substr(` + newColumnFuncPrefix + `text(s), try_cast(a AS BIGINT) + 1, try_cast(b AS BIGINT) - try_cast(a AS BIGINT)) END`,
	// sqrt of a negative is NaN in Go, which v1 stores as a null.
	"sqrt(x)": `CASE WHEN try_cast(x AS DOUBLE) < 0 THEN NULL ELSE sqrt(try_cast(x AS DOUBLE)) END`,
	// The time builtins parse their argument (see duckAsTimestamp). yy is the
	// two-digit year for 1900-2099, the full year otherwise.
	"yy(x)": `CASE WHEN year(` + newColumnFuncPrefix + `as_ts(x)) >= 2000 THEN year(` + newColumnFuncPrefix + `as_ts(x)) - 2000
		WHEN year(` + newColumnFuncPrefix + `as_ts(x)) >= 1900 THEN year(` + newColumnFuncPrefix + `as_ts(x)) - 1900
		ELSE year(` + newColumnFuncPrefix + `as_ts(x)) END`,
	"mm(x)":          `month(` + newColumnFuncPrefix + `as_ts(x))`,
	"monthofyear(x)": `month(` + newColumnFuncPrefix + `as_ts(x))`,
	"yymm(x)":        `strftime(` + newColumnFuncPrefix + `as_ts(x), '%y%m')`,
	// Go's Weekday and DuckDB's dayofweek both count from Sunday = 0.
	"dayofweek(x)": `dayofweek(` + newColumnFuncPrefix + `as_ts(x))`,
	"hourofday(x)": `hour(` + newColumnFuncPrefix + `as_ts(x))`,
	"exists(x)":    `x IS NOT NULL`,
	// seconds reads a number as itself and text as a date's Unix time; v1 has
	// no case for a timestamp value and answers null for one.
	"seconds(x)": `CASE WHEN typeof(x) IN ('INTEGER', 'BIGINT', 'DOUBLE') THEN try_cast(x AS DOUBLE)
		WHEN typeof(x) = 'VARCHAR' THEN epoch(try_cast(CAST(x AS VARCHAR) AS TIMESTAMP)) END`,
	// eq/ne compare values, a null equal to nothing but a null; gt/ge/lt/le
	// compare numbers and answer a null when either side is not one.
	"eq(a, b)":              `a IS NOT DISTINCT FROM b`,
	"ne(a, b)":              `a IS DISTINCT FROM b`,
	"gt(a, b)":              `try_cast(a AS DOUBLE) > try_cast(b AS DOUBLE)`,
	"ge(a, b)":              `try_cast(a AS DOUBLE) >= try_cast(b AS DOUBLE)`,
	"lt(a, b)":              `try_cast(a AS DOUBLE) < try_cast(b AS DOUBLE)`,
	"le(a, b)":              `try_cast(a AS DOUBLE) <= try_cast(b AS DOUBLE)`,
	"hash_md5(x)":           `md5(` + newColumnFuncPrefix + `text(x))`,
	"hash_sha1(x)":          `sha1(` + newColumnFuncPrefix + `text(x))`,
	"hash_sha256(x)":        `sha256(` + newColumnFuncPrefix + `text(x))`,
	"encoding_b64encode(x)": `to_base64(encode(` + newColumnFuncPrefix + `text(x)))`,
	"encoding_b64decode(x)": `try(decode(from_base64(` + newColumnFuncPrefix + `text(x))))`,
}

// buildNewColumnMacros renders newColumnMacroBodies as CREATE MACRO statements.
func buildNewColumnMacros() []string {
	out := make([]string, 0, len(newColumnMacroBodies)+len(newColumnOrderedAggs))
	for signature, body := range newColumnMacroBodies {
		out = append(out, fmt.Sprintf("CREATE MACRO %s%s AS %s", newColumnFuncPrefix, signature, body))
	}
	return append(out, newColumnOrderedAggs...)
}

// newColumnOrderedAggs are the aggregates whose result depends on the order the
// rows arrive in, which a macro body cannot express - an ORDER BY inside an
// aggregate call is syntax, not an argument, so these are written as macros over
// an explicit row position rather than built by the loop above. rewriteOrderedAggs
// supplies that argument at the call site.
//
// Why each needs pinning (all measured against v1's aggregators):
//
//	first / last  DuckDB's take whichever row the hash aggregate reached first
//	              and the plan is free to vary between queries. v1 is fed rows
//	              in table order, so first is the first NON-null value ("if
//	              m.val == nil" only assigns once something non-null arrives)
//	              and last is the last value, null included.
//
//	median        v1 sorts the non-nulls and takes index floor(n/2) - the UPPER
//	              of the two middles on an even count - except for numbers,
//	              where it averages the two middles, and integers, where that
//	              average is a truncating integer division. DuckDB's median()
//	              interpolates and so disagrees on every even-sized group. The
//	              three forms are separate macros because the expansion depends
//	              on the column's type; rewriteOrderedAggs picks one.
var newColumnOrderedAggs = []string{
	`CREATE MACRO ` + newColumnFuncPrefix + `first_ord(x, rid) AS first(x ORDER BY ( x IS NULL ), rid)`,
	`CREATE MACRO ` + newColumnFuncPrefix + `last_ord(x, rid) AS last(x ORDER BY rid)`,
	// The index arithmetic uses // rather than /: DuckDB's / is float division,
	// so count/2 + 1 over a one-element group is 1.5, which a cast rounds up to
	// 2 - one past the end of the list, yielding NULL for the median of a single
	// value. // is integer division and floors, which is what the 0-based
	// len(data)/2 in v1 does.
	//
	// array_agg keeps nulls and v1 drops them before sorting (median.Do returns
	// early on a nil), so they are filtered out rather than sorted to one end.
	// count(x) then counts exactly the elements of the sorted list.
	`CREATE MACRO ` + newColumnFuncPrefix + `median_other(x) AS
		CASE WHEN count(x) = 0 THEN NULL
		ELSE list_sort(array_agg(x) FILTER ( WHERE x IS NOT NULL ))[count(x) // 2 + 1] END`,
	`CREATE MACRO ` + newColumnFuncPrefix + `median_double(x) AS
		CASE WHEN count(x) = 0 THEN NULL
		WHEN count(x) % 2 = 1
			THEN list_sort(array_agg(x) FILTER ( WHERE x IS NOT NULL ))[count(x) // 2 + 1]
		ELSE ( ( list_sort(array_agg(x) FILTER ( WHERE x IS NOT NULL ))[count(x) // 2]
			+ list_sort(array_agg(x) FILTER ( WHERE x IS NOT NULL ))[count(x) // 2 + 1] ) / 2.0 ) END`,
	// v1 averages the two middles with Go integer division on int64, which
	// truncates toward zero - (-7 + -4)/2 is -5, not -6 - and so does // on
	// integers. The sum is taken in HUGEINT so two large middles cannot
	// overflow.
	`CREATE MACRO ` + newColumnFuncPrefix + `median_int(x) AS
		CASE WHEN count(x) = 0 THEN NULL
		WHEN count(x) % 2 = 1
			THEN list_sort(array_agg(x) FILTER ( WHERE x IS NOT NULL ))[count(x) // 2 + 1]
		ELSE CAST( ( CAST(list_sort(array_agg(x) FILTER ( WHERE x IS NOT NULL ))[count(x) // 2] AS HUGEINT)
			+ CAST(list_sort(array_agg(x) FILTER ( WHERE x IS NOT NULL ))[count(x) // 2 + 1] AS HUGEINT) ) // 2 AS BIGINT) END`,
}

// newColumnFuncs is every function name the macros above define, so the rewrite
// can tell a call it must rename from one it must leave alone. Built from the
// same table that builds the macros, so the two cannot drift apart.
var newColumnFuncs = buildNewColumnFuncSet()

func buildNewColumnFuncSet() map[string]bool {
	out := make(map[string]bool, len(newColumnMacroBodies)+8)
	for signature := range newColumnMacroBodies {
		name := signature
		if i := strings.IndexByte(signature, '('); i >= 0 {
			name = signature[:i]
		}
		out[name] = true
	}
	// The functions handled by a rewrite rather than a macro body still have to
	// be recognised as lmnqlbridge calls.
	for _, name := range []string{"concat", "lmnagg", "first", "last", "median", "join", "oneof", "any"} {
		out[name] = true
	}
	return out
}

var (
	// duckFuncCallRe matches a function call's name and opening parenthesis.
	// Anchoring on the parenthesis is what distinguishes a call from a bare
	// identifier, and the leading guard keeps it from matching the tail of a
	// qualified name or a longer identifier.
	duckFuncCallRe = regexp.MustCompile(`(?i)\b([A-Za-z_][A-Za-z0-9_]*)\s*\(`)

	// duckInfixAndRe / duckInfixOrRe rewrite qlbridge's C-style boolean
	// operators, which DuckDB's parser rejects outright.
	duckInfixAndRe = regexp.MustCompile(`&&`)
	duckInfixOrRe  = regexp.MustCompile(`\|\|`)

	// duckDoubleEqRe rewrites `==`, which qlbridge accepts as equality. DuckDB
	// happens to accept it too, but normalising it keeps the emitted SQL in one
	// dialect.
	duckDoubleEqRe = regexp.MustCompile(`==`)

	// duckQuotedIdentRe matches a double-quoted identifier, which after
	// extractSQLLiterals is what every column reference in the statement looks
	// like.
	duckQuotedIdentRe = regexp.MustCompile(`"(?:[^"]|"")*"`)
)

// translateNewColumnStatement rewrites one NewColumn statement from the
// lmnqlbridge dialect into DuckDB's.
//
// The order of the steps matters: literals are pulled out first so that none of
// the rewrites can mistake the contents of a string for syntax - a statement
// comparing a column against the text '&&' or 'contains' is data, not operators -
// and are put back last.
func translateNewColumnStatement(statement string, columnTypeMap map[string]types.CellDataType) (string, error) {
	translated, _, err := translateNewColumn(statement, columnTypeMap, false)
	return translated, err
}

// translateNewColumnKinds translates a statement into the expression of its kind
// column (see kindColumnPrefix): the statement's IFEL tree with every branch
// replaced by the kind label of the type v1 gives it, under the same conditions.
// It reports false when the statement needs none - it is not an IFEL, or every
// branch it can type has the same kind.
func translateNewColumnKinds(statement string, columnTypeMap map[string]types.CellDataType) (string, bool, error) {
	return translateNewColumn(statement, columnTypeMap, true)
}

func translateNewColumn(statement string, columnTypeMap map[string]types.CellDataType, kinds bool) (string, bool, error) {
	statement, err := doubleQuotedToLiterals(statement)
	if err != nil {
		return "", false, err
	}
	skeleton, literals, err := extractSQLLiterals(statement)
	if err != nil {
		return "", false, err
	}
	columns := columnTypeMap
	skeleton, idents, columnTypeMap := hideIdentifiers(skeleton, columnTypeMap)

	// `||` is string concatenation in DuckDB and logical OR in qlbridge, so this
	// has to happen before anything else looks at the operators.
	skeleton = duckInfixOrRe.ReplaceAllString(skeleton, " OR ")
	skeleton = duckInfixAndRe.ReplaceAllString(skeleton, " AND ")
	skeleton = duckDoubleEqRe.ReplaceAllString(skeleton, "=")

	// CONTAINS / NOT CONTAINS as infix operators, and `x = NULL` as a null test,
	// are the same in a NewColumn statement as in a filter, so the shared rules
	// apply. NOT CONTAINS goes first or the CONTAINS rule claims the tail of it
	// and leaves a dangling NOT.
	skeleton = duckNotContainsRe.ReplaceAllString(skeleton, `NOT contains(CAST($1 AS VARCHAR), CAST($2 AS VARCHAR))`)
	skeleton = duckContainsRe.ReplaceAllString(skeleton, `contains(CAST($1 AS VARCHAR), CAST($2 AS VARCHAR))`)
	skeleton = duckEqNullRe.ReplaceAllString(skeleton, `$1 IS NULL`)
	skeleton = duckNotEqNullRe.ReplaceAllString(skeleton, `$1 IS NOT NULL`)

	skeleton = trailingCommaRe.ReplaceAllString(skeleton, ")")
	skeleton = replaceFuncCall(skeleton, "isempty", func(string) string { return "CAST(NULL AS BOOLEAN)" })
	skeleton = wideIntegerRe.ReplaceAllString(skeleton, "${1}${2}e0")

	skeleton, literals = rewriteTextOrderings(skeleton, columnTypeMap, literals)
	skeleton = rewriteTextLogicOperands(skeleton)
	skeleton = rewriteTextTimeComparisons(skeleton, columnTypeMap)
	skeleton = rewriteTextNumberComparisons(skeleton, columnTypeMap, literals)
	skeleton = rewriteNumberTextComparisons(skeleton, columnTypeMap, literals)
	skeleton = rewriteNullSafeEquality(skeleton)
	skeleton = rewriteDottedFuncNames(skeleton)
	skeleton = rewriteLmnAgg(skeleton, columnTypeMap)
	skeleton = rewriteNewColumnConcat(skeleton)
	skeleton = rewriteVariadicArithmetic(skeleton)
	skeleton = rewriteTextArithmetic(skeleton, columnTypeMap)
	skeleton = rewriteModulus(skeleton, columnTypeMap)
	skeleton = rewriteAbsOfText(skeleton, columnTypeMap, literals)
	skeleton = rewriteIfelBranches(skeleton, columnTypeMap, literals)
	if kinds {
		var mixed bool
		skeleton, literals, mixed = ifelKindSkeleton(skeleton, columnTypeMap, literals)
		if !mixed {
			return "", false, nil
		}
	}
	skeleton = rewriteJoin(skeleton)
	skeleton = rewriteVariadicBuiltins(skeleton, columnTypeMap)
	skeleton = rewriteAbs(skeleton, columnTypeMap)
	skeleton = rewriteStrftime(skeleton)
	skeleton = rewriteOrderedAggs(skeleton, columnTypeMap)
	skeleton = rewriteBoolOperands(skeleton)
	skeleton = rewriteNewColumnFuncNames(skeleton)

	return restoreSQLLiterals(restoreColumnReferences(skeleton, idents, columns), literals), true, nil
}

var (
	// trailingCommaRe matches a comma after a call's last argument, which v1
	// ignores. DuckDB takes one too, but not with a line break before the
	// parenthesis.
	trailingCommaRe = regexp.MustCompile(`,\s*\)`)

	// wideIntegerRe matches an integer literal too wide for 64 bits. v1 reads every
	// number literal as a float, so 9999999999999999999999999 is 1e25 there (and
	// renders as 10000000000000000000000000); DuckDB would read it as a HUGEINT.
	wideIntegerRe = regexp.MustCompile(`(^|[^\w.\x00])(\d{19,})\b`)
)

// aliasBeforeRe matches the AS an alias identifier follows.
var aliasBeforeRe = regexp.MustCompile(`(?i)\bAS\s*$`)

// restoreColumnReferences puts back the identifiers hideIdentifiers took out,
// except that a column the data does not have becomes a NULL: qlbridge
// evaluates a column it cannot find as nil, so v1 computes the statement over a
// null there rather than failing (where v1 does fail, v1MissingColumnError has
// already reported it). The rewrites have run by now and took the placeholder
// for a column - an AND/OR operand goes through the truthy macro, which reads
// the NULL as false the way qlbridge reads a nil. A name is looked up exactly,
// as qlbridge does: `Currency` does not read a column called currency, which
// DuckDB would bind to. An alias is a name the statement gives, not one it
// reads, and is kept. So is the row key column: it is not user data and not a
// column a statement can read, and a reference to it keeps failing as an
// unknown column rather than reading a NULL.
func restoreColumnReferences(skeleton string, idents []string, columns map[string]types.CellDataType) string {
	var out strings.Builder
	last := 0
	for _, m := range identPlaceholderRe.FindAllStringSubmatchIndex(skeleton, -1) {
		out.WriteString(skeleton[last:m[0]])
		last = m[1]
		idx, err := strconv.Atoi(skeleton[m[2]:m[3]])
		if err != nil || idx < 0 || idx >= len(idents) {
			out.WriteString(skeleton[m[0]:m[1]])
			continue
		}
		ident := idents[idx]
		name := unquoteDuckIdentifier(ident)
		if _, isColumn := columns[name]; !isColumn && name != types.RowKeyColumnName && !aliasBeforeRe.MatchString(skeleton[:m[0]]) {
			out.WriteString("NULL")
			continue
		}
		out.WriteString(ident)
	}
	out.WriteString(skeleton[last:])
	return out.String()
}

// identPlaceholderFmt stands in for a column name while the rewrites run. It
// keeps the double quotes, so every rule that anchors on a quoted identifier
// still finds the column, and replaces the name itself with something no rule
// can read as SQL: a column called `First (EUR)` or `Date (Settle)` would
// otherwise look like a call to first() or date() to the function rewrites.
const identPlaceholderFmt = "\"\x00I%d\x00\""

var identPlaceholderRe = regexp.MustCompile(`"\x00I(\d+)\x00"`)

// hideIdentifiers swaps every quoted identifier in skeleton for a placeholder
// and returns the identifiers in placeholder order, each one that reads a column
// under the name of the column it reads (resolveColumnName). The returned type map is
// columnTypeMap with each placeholder added under its column's type, so the
// rewrites that pick an expansion by column type still can.
func hideIdentifiers(skeleton string, columnTypeMap map[string]types.CellDataType) (string, []string, map[string]types.CellDataType) {
	idents := make([]string, 0, 8)
	typeMap := make(map[string]types.CellDataType, len(columnTypeMap)+8)
	for k, v := range columnTypeMap {
		typeMap[k] = v
	}
	var out strings.Builder
	last := 0
	for _, m := range duckQuotedIdentRe.FindAllStringIndex(skeleton, -1) {
		ident := skeleton[m[0]:m[1]]
		if !aliasBeforeRe.MatchString(skeleton[:m[0]]) {
			ident = quoteDuckIdentifier(resolveColumnName(unquoteDuckIdentifier(ident), columnTypeMap))
		}
		placeholder := fmt.Sprintf(identPlaceholderFmt, len(idents))
		if colType, ok := columnTypeMap[unquoteDuckIdentifier(ident)]; ok {
			typeMap[unquoteDuckIdentifier(placeholder)] = colType
		}
		idents = append(idents, ident)
		out.WriteString(skeleton[last:m[0]])
		out.WriteString(placeholder)
		last = m[1]
	}
	out.WriteString(skeleton[last:])
	return out.String(), idents, typeMap
}

// resolveColumnName returns the column a statement's name reads, the way qlbridge
// finds it: the column of that name, or - for a dotted name that is no column,
// which qlbridge reads as table.column split at the first dot - the column after
// that dot, so `instruments.CurrencyBase` reads CurrencyBase and
// `instruments.CustomClassification.RISK_CLASS` reads CustomClassification.RISK_CLASS.
// Otherwise the name is returned as it is, and is a missing column.
func resolveColumnName(name string, columns map[string]types.CellDataType) string {
	dot := strings.Index(name, ".")
	if _, ok := columns[name]; ok || dot < 0 {
		return name
	}
	column := name[dot+1:]
	if _, ok := columns[column]; ok && column != "" {
		return column
	}
	return name
}

// doubleQuotedToLiterals rewrites qlbridge's double-quoted strings as SQL's
// single-quoted ones. qlbridge reads "_" as a string - CONCAT(`a`, "_", `b`)
// joins with an underscore - where DuckDB would read it as a column name. A
// NewColumn statement is written by whoever configured the transformation in
// qlbridge's dialect, and column names in it are always backtick-quoted, so a
// double quote there can only ever be a string.
func doubleQuotedToLiterals(statement string) (string, error) {
	var out strings.Builder
	runes := []rune(statement)
	for i := 0; i < len(runes); i++ {
		switch runes[i] {
		case '\'', '`':
			// copy a single-quoted literal or a backtick identifier through
			// whole, so a double quote inside one is left alone
			quote := runes[i]
			out.WriteRune(quote)
			for i++; i < len(runes); i++ {
				out.WriteRune(runes[i])
				if runes[i] == quote {
					break
				}
			}
		case '"':
			start := i
			i++
			for i < len(runes) && runes[i] != '"' {
				i++
			}
			if i >= len(runes) {
				return "", fmt.Errorf("unterminated string literal in statement: %s", statement)
			}
			content := strings.ReplaceAll(string(runes[start+1:i]), "'", "''")
			out.WriteString("'" + content + "'")
		default:
			out.WriteRune(runes[i])
		}
	}
	return out.String(), nil
}

// wrapNewColumnResult puts a translated statement's value through the result
// macro, which maps an empty text result to a null (see duckEmptyToNull).
//
// The wrapper has to go inside the alias, so the alias is split off first: a
// translated statement is "<expr> AS <name>" whenever the configuration supplied
// a name, and the column has to keep that name rather than be called after the
// macro. aliasSplitRe finds the trailing AS, which is unambiguous because the
// alias is always a quoted identifier at the very end.
func wrapNewColumnResult(translated string) string {
	expr, alias := splitNewColumnAlias(translated)
	wrapped := fmt.Sprintf("%sresult(%s)", newColumnFuncPrefix, expr)
	if alias == "" {
		return wrapped
	}
	return wrapped + " AS " + alias
}

// aliasSplitRe matches the " AS <quoted identifier>" a translated statement ends
// with. Anchored at the end so a nested alias - inside a subquery, say - is not
// mistaken for the statement's own.
var aliasSplitRe = regexp.MustCompile(`(?i)\s+AS\s+("(?:[^"]|"")*")\s*$`)

func splitNewColumnAlias(translated string) (expr string, alias string) {
	m := aliasSplitRe.FindStringSubmatchIndex(translated)
	if m == nil {
		return translated, ""
	}
	return translated[:m[0]], translated[m[2]:m[3]]
}

// rewriteBoolOperands routes a column used directly as an AND/OR operand through
// the truthy macro, so a null behaves as false the way qlbridge's
// getArgBooleanValue makes it - `col AND true` over a null col is false in v1
// and would be null in plain SQL. See duckTruthy.
// A column is an operand only when it is a *whole* side of the operator, which
// means looking at what sits on the other side of it as well: in
// `"a" OR "b" > 3` the "b" is the left side of a comparison, not an operand of
// the OR, and wrapping it would turn the comparison into truthy("b") > 3. So
// each identifier is examined with its immediate neighbours, and wrapped only
// when an AND/OR is adjacent on one side and nothing that binds tighter is
// adjacent on the other.
func rewriteBoolOperands(skeleton string) string {
	var out strings.Builder
	last := 0
	for _, m := range duckQuotedIdentRe.FindAllStringIndex(skeleton, -1) {
		before := strings.TrimRight(skeleton[last:m[0]], " ")
		after := strings.TrimLeft(skeleton[m[1]:], " ")

		// An operand has a boolean operator on at least one side...
		touchesBool := hasBoolKeywordSuffix(before) || hasBoolKeywordPrefix(after)
		// ...and an operator that binds tighter on neither, since that one
		// consumes the column and yields the boolean itself.
		isOperand := touchesBool &&
			!endsWithTighterOperator(before) && !startsWithTighterOperator(after)

		out.WriteString(skeleton[last:m[0]])
		if isOperand {
			out.WriteString(fmt.Sprintf("%struthy(%s)", newColumnFuncPrefix, skeleton[m[0]:m[1]]))
		} else {
			out.WriteString(skeleton[m[0]:m[1]])
		}
		last = m[1]
	}
	out.WriteString(skeleton[last:])
	return out.String()
}

// boolKeywords are the operators whose operands need the truthy coercion. NOT is
// included for the same reason: qlbridge reads `NOT col` through the same
// getArgBooleanValue.
var boolKeywords = []string{"AND", "OR", "NOT"}

func hasBoolKeywordSuffix(before string) bool {
	upper := strings.ToUpper(before)
	for _, kw := range boolKeywords {
		if strings.HasSuffix(upper, " "+kw) || upper == kw {
			return true
		}
	}
	return false
}

func hasBoolKeywordPrefix(after string) bool {
	upper := strings.ToUpper(after)
	for _, kw := range boolKeywords {
		if strings.HasPrefix(upper, kw+" ") || upper == kw {
			return true
		}
	}
	return false
}

// tighterOperators bind more tightly than AND/OR, so a column next to one of
// them belongs to that operator rather than being a boolean operand itself.
// "IS" covers `col IS NULL`, which the null-test rewrite produces.
var tighterOperators = []string{"=", "!=", "<>", "<", ">", "<=", ">=", "+", "-", "*", "/", "%", "||"}

func endsWithTighterOperator(before string) bool {
	for _, op := range tighterOperators {
		if strings.HasSuffix(before, op) {
			return true
		}
	}
	// A column directly inside a call - concat("a", "b") - is an argument, not
	// an operand; the comma and the open parenthesis are what say so.
	return strings.HasSuffix(before, "(") || strings.HasSuffix(before, ",")
}

func startsWithTighterOperator(after string) bool {
	for _, op := range tighterOperators {
		if strings.HasPrefix(after, op) {
			return true
		}
	}
	upper := strings.ToUpper(after)
	if strings.HasPrefix(upper, "IS ") {
		return true
	}
	return strings.HasPrefix(after, ")") || strings.HasPrefix(after, ",")
}

// rewriteNewColumnFuncNames points every lmnqlbridge function call at its
// prefixed macro, leaving calls to anything else - DuckDB's own builtins, and
// the expansions the rewrites above have already produced - alone.
func rewriteNewColumnFuncNames(skeleton string) string {
	return duckFuncCallRe.ReplaceAllStringFunc(skeleton, func(match string) string {
		groups := duckFuncCallRe.FindStringSubmatch(match)
		name := strings.ToLower(groups[1])
		if !newColumnFuncs[name] {
			return match
		}
		return newColumnFuncPrefix + name + "("
	})
}

// rewriteOrderedAggs expands first, last and median, whose macros need either a
// row ordering or the argument's type - see newColumnOrderedAggs.
func rewriteOrderedAggs(skeleton string, columnTypeMap map[string]types.CellDataType) string {
	for _, name := range []string{"first", "last", "median"} {
		skeleton = replaceFuncCall(skeleton, name, func(arg string) string {
			switch name {
			case "first", "last":
				// the row's position in the table, which is the order v1's
				// aggregator is fed rows in
				return fmt.Sprintf("%s%s_ord(%s, %s)", newColumnFuncPrefix, name, arg, duckRowPosition)
			default:
				suffix := "other"
				switch columnTypeMap[unquoteDuckIdentifier(strings.TrimSpace(arg))] {
				case types.IntType, types.LongType:
					suffix = "int"
				case types.DoubleType:
					suffix = "double"
				}
				return fmt.Sprintf("%smedian_%s(%s)", newColumnFuncPrefix, suffix, arg)
			}
		})
	}
	return skeleton
}

// duckSimpleOperand is a column, a string literal or a number - the operands
// rewriteNullSafeEquality knows the whole extent of.
const duckSimpleOperand = `(?:"\x00I\d+\x00"|\x00L\d+\x00|-?\d+(?:\.\d+)?)`

var duckEqualityRe = regexp.MustCompile(`(` + duckSimpleOperand + `)\s*(!=|<>|=)\s*(` + duckSimpleOperand + `)`)

// rewriteNullSafeEquality gives = and != qlbridge's answer for a null operand
// instead of SQL's null: a value equals nothing but another null, and is unequal
// to everything else - so `n` = 7 over a null n is false, `n` != 7 true. Only a
// comparison between two simple operands is rewritten, and only when neither
// is also the operand of something that binds tighter (`a` + 1 = 2), since
// that is the extent of what a regex can see; a comparison of two expressions
// keeps SQL's null.
func rewriteNullSafeEquality(skeleton string) string {
	var out strings.Builder
	last := 0
	for _, m := range duckEqualityRe.FindAllStringSubmatchIndex(skeleton, -1) {
		before := strings.TrimRight(skeleton[:m[0]], " ")
		after := strings.TrimLeft(skeleton[m[1]:], " ")
		if bindsTighterThanComparison(before, after) {
			continue
		}
		left, op, right := skeleton[m[2]:m[3]], skeleton[m[4]:m[5]], skeleton[m[6]:m[7]]
		out.WriteString(skeleton[last:m[0]])
		if op == "=" {
			out.WriteString(fmt.Sprintf("( %s IS NOT DISTINCT FROM %s )", left, right))
		} else {
			out.WriteString(fmt.Sprintf("COALESCE(%s <> %s, true)", left, right))
		}
		last = m[1]
	}
	out.WriteString(skeleton[last:])
	return out.String()
}

// arithmeticOperators bind tighter than a comparison, so an operand next to one
// belongs to the arithmetic rather than to the comparison.
var arithmeticOperators = []string{"+", "-", "*", "/", "%", "||"}

func bindsTighterThanComparison(before string, after string) bool {
	for _, op := range arithmeticOperators {
		if strings.HasSuffix(before, op) || strings.HasPrefix(after, op) {
			return true
		}
	}
	return false
}

// duckDottedFuncRe matches a call to one of qlbridge's dotted builtins.
var duckDottedFuncRe = regexp.MustCompile(`(?i)\b(string|hash|encoding)\.([a-z0-9]+)\s*\(`)

// rewriteDottedFuncNames points a call to a dotted qlbridge builtin -
// string.uppercase(...) - at its macro, whose name cannot hold the dot. A dotted
// name this file has no macro for is left as it is, and fails in DuckDB the way
// any unknown function does.
func rewriteDottedFuncNames(skeleton string) string {
	return duckDottedFuncRe.ReplaceAllStringFunc(skeleton, func(match string) string {
		groups := duckDottedFuncRe.FindStringSubmatch(match)
		name := strings.ToLower(groups[1] + "_" + groups[2])
		if !newColumnFuncs[name] {
			return match
		}
		return newColumnFuncPrefix + name + "("
	})
}

// rewriteJoin expands qlbridge's join(a, b, ..., sep), which like concat takes
// any number of arguments. It joins the text of every string or number argument
// with the last argument, skipping empty ones and anything else (a bool, a
// timestamp, a null), and answers null when nothing is left.
func rewriteJoin(skeleton string) string {
	return replaceFuncCall(skeleton, "join", func(args string) string {
		parts := splitStatements(args)
		if len(parts) < 2 {
			return "NULL"
		}
		sep := strings.TrimSpace(parts[len(parts)-1])
		rendered := make([]string, 0, len(parts)-1)
		for _, p := range parts[:len(parts)-1] {
			p = strings.TrimSpace(p)
			rendered = append(rendered, fmt.Sprintf(
				`CASE WHEN typeof(%s) IN ('VARCHAR', 'INTEGER', 'BIGINT', 'DOUBLE', 'FLOAT', 'HUGEINT', 'SMALLINT', 'TINYINT') OR typeof(%s) LIKE 'DECIMAL%%' THEN %stext(%s) END`,
				p, p, newColumnFuncPrefix, p))
		}
		list := fmt.Sprintf("list_filter([%s], y -> y IS NOT NULL AND y <> '')", strings.Join(rendered, ", "))
		// array_length rather than len: len is a qlbridge builtin this file
		// renames, and rewritten output still passes through that rename.
		return fmt.Sprintf("CASE WHEN array_length(%s) = 0 THEN NULL ELSE array_to_string(%s, %stext(%s)) END",
			list, list, newColumnFuncPrefix, sep)
	})
}

// rewriteVariadicBuiltins expands the qlbridge builtins that, like concat, take
// any number of arguments: oneof answers the first non-null argument, any
// whether there is one.
//
// oneof hands back the argument itself, so its type is the argument's. When the
// arguments are columns of one type that is what COALESCE yields; otherwise
// DuckDB has no common type to give the result, and the arguments are taken as
// text.
func rewriteVariadicBuiltins(skeleton string, columnTypeMap map[string]types.CellDataType) string {
	skeleton = replaceFuncCall(skeleton, "oneof", func(args string) string {
		parts := splitStatements(args)
		sameType := true
		var first types.CellDataType
		for i, p := range parts {
			colType, isColumn := columnTypeMap[unquoteDuckIdentifier(strings.TrimSpace(p))]
			if !isColumn || (i > 0 && colType != first) {
				sameType = false
				break
			}
			first = colType
		}
		if sameType {
			return "COALESCE(" + args + ")"
		}
		texts := make([]string, len(parts))
		for i, p := range parts {
			texts[i] = newColumnFuncPrefix + "text(" + strings.TrimSpace(p) + ")"
		}
		return "COALESCE(" + strings.Join(texts, ", ") + ")"
	})
	return replaceFuncCall(skeleton, "any", func(args string) string {
		parts := splitStatements(args)
		tests := make([]string, len(parts))
		for i, p := range parts {
			tests[i] = "( " + strings.TrimSpace(p) + " ) IS NOT NULL"
		}
		return "( " + strings.Join(tests, " OR ") + " )"
	})
}

// rewriteStrftime expands qlbridge's strftime(x, format) and its alias
// extract. DuckDB's strftime only accepts a constant format, which a macro
// parameter is not, so the call is written out with the format in place. The
// output calls DuckDB's own strftime, which is not a name the function rewrite
// below renames.
func rewriteStrftime(skeleton string) string {
	for _, name := range []string{"strftime", "extract"} {
		skeleton = replaceFuncCall(skeleton, name, func(args string) string {
			parts := splitStatements(args)
			if len(parts) != 2 {
				return "NULL"
			}
			return fmt.Sprintf("strftime(%sas_ts(%s), %s)", newColumnFuncPrefix,
				strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1]))
		})
	}
	return skeleton
}

// rewriteAbs points abs over an integer column at the macro that keeps it an
// integer: v1's ABS returns an int for an int.
func rewriteAbs(skeleton string, columnTypeMap map[string]types.CellDataType) string {
	return replaceFuncCall(skeleton, "abs", func(arg string) string {
		switch columnTypeMap[unquoteDuckIdentifier(strings.TrimSpace(arg))] {
		case types.IntType, types.LongType:
			return fmt.Sprintf("%sabs_int(%s)", newColumnFuncPrefix, arg)
		}
		return fmt.Sprintf("%sabs(%s)", newColumnFuncPrefix, arg)
	})
}

// rewriteNewColumnConcat expands concat, whose argument count varies and so
// cannot be a macro - DuckDB has no variadic macros.
//
// DuckDB's own concat would be close but not equal: v1's drops an argument that
// renders as the empty string, which is why callers write a trailing ” as a
// no-op, and writes a float the way Go's %v does - from a million up in exponent
// form, 2932300 as 2.9323e+06 - where DuckDB writes it in full. list_filter
// removes the empty arguments, v1NumberTextFunc writes a float and lmnfn_text
// anything else; a null is dropped by both implementations.
func rewriteNewColumnConcat(skeleton string) string {
	return replaceFuncCall(skeleton, "concat", func(args string) string {
		parts := splitStatements(args)
		rendered := make([]string, 0, len(parts))
		for _, p := range parts {
			p = strings.TrimSpace(p)
			if p == "" {
				continue
			}
			rendered = append(rendered, fmt.Sprintf(
				"CASE WHEN typeof(%s) IN ('DOUBLE', 'FLOAT') OR typeof(%s) LIKE 'DECIMAL%%' THEN %s(try_cast(%s AS DOUBLE)) ELSE %stext(%s) END",
				p, p, v1NumberTextFunc, p, newColumnFuncPrefix, p))
		}
		if len(rendered) == 0 {
			return "''"
		}
		return fmt.Sprintf(
			`list_aggregate(list_filter([%s], y -> y IS NOT NULL AND y <> ''), 'string_agg', '')`,
			strings.Join(rendered, ", "))
	})
}

// variadicArithmeticFuncs are the arithmetic functions v1 folds over any number of
// arguments - MULTIPLY(a, b, c) is a*b*c, and a null anywhere makes the result null.
// MINUS and DIVIDE are not among them: v1 takes exactly two, and fails otherwise.
var variadicArithmeticFuncs = []string{"multiply", "plus"}

// rewriteVariadicArithmetic turns a call to one of variadicArithmeticFuncs with
// more than two arguments into nested two-argument calls, left to right, which is
// how v1 folds them; the two-argument macros then compute each step, with v1's
// rule for a null. Arguments are rewritten first, so a nested call is folded too.
func rewriteVariadicArithmetic(skeleton string) string {
	for _, name := range variadicArithmeticFuncs {
		skeleton = replaceFuncCall(skeleton, name, func(args string) string {
			parts := splitStatements(rewriteVariadicArithmetic(args))
			if len(parts) <= 2 {
				return name + "(" + strings.Join(parts, ",") + ")"
			}
			folded := strings.TrimSpace(parts[0])
			for _, p := range parts[1:] {
				folded = name + "(" + folded + ", " + strings.TrimSpace(p) + ")"
			}
			return folded
		})
	}
	return skeleton
}

// valueKind is what the translator can tell about the type of an operand before
// DuckDB binds it: enough to see that two IFEL branches cannot share one type.
type valueKind int

const (
	// kindUnknown is anything the translator cannot type: a function call, a
	// column the data does not have. Nothing is rewritten on its account.
	kindUnknown valueKind = iota
	kindNull
	kindEmptyText // the literal ''
	kindText
	kindNumber
	kindTemporal
	kindBool
)

// isTyped says whether a kind is a non-text value: one that DuckDB cannot put in a
// column together with text.
func (k valueKind) isTyped() bool {
	return k == kindNumber || k == kindTemporal || k == kindBool
}

var (
	literalOperandRe = regexp.MustCompile("^\x00L(\\d+)\x00$")
	numberOperandRe  = regexp.MustCompile(`^-?\d+(?:\.\d+)?(?:e0)?$`)
	identOperandRe   = regexp.MustCompile("^\"\x00I\\d+\x00\"$")
)

func cellKind(t types.CellDataType) valueKind {
	switch t {
	case types.StringType:
		return kindText
	case types.IntType, types.LongType, types.DoubleType:
		return kindNumber
	case types.TimestampType, types.DateType, types.TimeOfDayType:
		return kindTemporal
	case types.BoolType:
		return kindBool
	}
	return kindUnknown
}

// operandKind types one operand of the skeleton: a literal, a column, NULL, a value
// already rendered as text, a calculation, or an IFEL (by its branches).
func operandKind(operand string, columnTypeMap map[string]types.CellDataType, literals []string) valueKind {
	operand = strings.TrimSpace(operand)
	lower := strings.ToLower(operand)
	switch {
	case lower == "null":
		return kindNull
	case lower == "true" || lower == "false":
		return kindBool
	case numberOperandRe.MatchString(operand):
		return kindNumber
	case strings.HasPrefix(lower, newColumnFuncPrefix+"text("):
		return kindText
	case isCalculation(operand):
		return kindNumber
	}
	if m := literalOperandRe.FindStringSubmatch(operand); m != nil {
		idx, err := strconv.Atoi(m[1])
		if err != nil || idx >= len(literals) {
			return kindUnknown
		}
		if literals[idx] == "''" {
			return kindEmptyText
		}
		return kindText
	}
	if identOperandRe.MatchString(operand) {
		if t, ok := columnTypeMap[unquoteDuckIdentifier(operand)]; ok {
			return cellKind(t)
		}
		return kindUnknown
	}
	if strings.HasPrefix(lower, "ifel(") && strings.HasSuffix(operand, ")") {
		if closing, ok := matchParen(operand, len("ifel")); ok && closing == len(operand)-1 {
			parts := splitStatements(operand[len("ifel(") : len(operand)-1])
			if len(parts) == 3 {
				a, b := operandKind(parts[1], columnTypeMap, literals), operandKind(parts[2], columnTypeMap, literals)
				switch {
				case a == b:
					return a
				case a == kindNull || a == kindEmptyText:
					return b
				case b == kindNull || b == kindEmptyText:
					return a
				}
			}
		}
	}
	return kindUnknown
}

// arithmeticFuncs are the statement functions that compute a number.
var arithmeticFuncs = map[string]bool{
	"plus": true, "minus": true, "multiply": true, "divide": true, "abs": true, "round": true,
	"floorx": true, "sumx": true, "average": true, "weighted_average": true,
}

// isCalculation says whether operand is a number computed from others: a call to
// one of arithmeticFuncs, or + - * / at its top level with no comparison or logic
// next to them.
func isCalculation(operand string) bool {
	if m := funcCallStartRe.FindStringSubmatchIndex(operand); m != nil {
		if closing, ok := matchParen(operand, m[1]-1); ok && closing == len(operand)-1 {
			return arithmeticFuncs[strings.ToLower(operand[m[2]:m[3]])]
		}
	}
	if strings.HasPrefix(strings.ToUpper(operand), "TRY_CAST(") && strings.HasSuffix(strings.ToUpper(operand), " AS DOUBLE)") {
		return true
	}
	depth, arithmetic := 0, false
	for i := 0; i < len(operand); i++ {
		switch c := operand[i]; c {
		case '(':
			depth++
		case ')':
			depth--
		case '\x00':
			// a placeholder: skip to its end
			if end := strings.IndexByte(operand[i+1:], '\x00'); end >= 0 {
				i += end + 1
			}
		case '+', '*', '/', '-':
			if depth == 0 && i > 0 {
				arithmetic = true
			}
		case '<', '>', '=', '!', '|':
			if depth == 0 {
				return false
			}
		}
	}
	return arithmetic && logicKeywordRe.FindString(operand) == ""
}

var logicKeywordRe = regexp.MustCompile(`(?i)\b(?:OR|AND|NOT|IS)\b`)

// rewriteTextArithmetic reads a text column given to + - * / as a number, the way v1
// does next to a number - a text that is not one gives a null - and answers with a
// null where both operands are text. DuckDB has no arithmetic over text and fails.
// The functions (PLUS, MULTIPLY, ...) already convert their arguments.
func rewriteTextArithmetic(skeleton string, columnTypeMap map[string]types.CellDataType) string {
	isText := func(ident string) bool { return columnTypeMap[unquoteDuckIdentifier(ident)] == types.StringType }
	var out strings.Builder
	last := 0
	for _, m := range identPlaceholderRe.FindAllStringIndex(skeleton, -1) {
		ident := skeleton[m[0]:m[1]]
		if !isText(ident) {
			continue
		}
		before := strings.TrimRight(skeleton[:m[0]], " \t\n")
		after := strings.TrimLeft(skeleton[m[1]:], " \t\n")
		var partners []string
		if op := arithmeticOpBeforeRe.FindString(before); op != "" {
			partners = append(partners, identPlaceholderSuffixRe.FindString(strings.TrimRight(before[:len(before)-len(op)], " \t\n")))
		}
		if op := arithmeticOpAfterRe.FindString(after); op != "" {
			partners = append(partners, identPlaceholderPrefixRe.FindString(strings.TrimLeft(after[len(op):], " \t\n")))
		}
		if len(partners) == 0 {
			continue
		}
		allText := true
		for _, p := range partners {
			allText = allText && p != "" && isText(p)
		}
		out.WriteString(skeleton[last:m[0]])
		if allText {
			out.WriteString("CAST(NULL AS DOUBLE)")
		} else {
			out.WriteString("TRY_CAST(" + ident + " AS DOUBLE)")
		}
		last = m[1]
	}
	out.WriteString(skeleton[last:])
	return out.String()
}

var (
	arithmeticOpBeforeRe = regexp.MustCompile(`[-+*/]$`)
	arithmeticOpAfterRe  = regexp.MustCompile(`^[-+*/]`)
)

// rewriteAbsOfText answers ABS over text with a null, the way v1 does - even a
// text that is a number - and over an IFEL row by row, by the branch the row takes:
// ABS goes into both branches, before the branches are given one type. DuckDB has
// no abs for text and fails.
func rewriteAbsOfText(skeleton string, columnTypeMap map[string]types.CellDataType, literals []string) string {
	return replaceFuncCall(skeleton, "abs", func(arg string) string {
		arg = strings.TrimSpace(rewriteAbsOfText(arg, columnTypeMap, literals))
		if strings.HasPrefix(strings.ToLower(arg), "ifel(") {
			if closing, ok := matchParen(arg, len("ifel")); ok && closing == len(arg)-1 {
				if parts := splitStatements(arg[len("ifel(") : len(arg)-1]); len(parts) == 3 {
					return "ifel(" + parts[0] + ", " +
						rewriteAbsOfText("abs("+parts[1]+")", columnTypeMap, literals) + ", " +
						rewriteAbsOfText("abs("+parts[2]+")", columnTypeMap, literals) + ")"
				}
			}
		}
		if k := operandKind(arg, columnTypeMap, literals); k == kindText || k == kindEmptyText {
			return "CAST(NULL AS DOUBLE)"
		}
		return "abs(" + arg + ")"
	})
}

// rewriteIfelBranches gives IFEL's branches one type where v1 evaluates them row by
// row and DuckDB's CASE needs a common one:
//   - an empty text next to a number, a time or a boolean is a NULL: v1's empty
//     branch comes out as a null there. Next to text it stays the empty text, which
//     v1 compares as one;
//   - a number next to a time: v1 gives each row its own type, an Arrow column
//     cannot, so both become a number, the time as Unix milliseconds - which is
//     how v1's aggregators and arithmetic read a time. A statement giving a
//     placeholder number on some rows and a time on others is written for an
//     aggregate over it (a mincol, then a ChangeColumnType from milliseconds);
//   - text next to a number, a time or a boolean, or a boolean next to a number
//     or a time: both branches become text, rendered as v1 renders them (a
//     timestamp branch so loses the formatter's date format, a number its decimal
//     settings).
//
// Branches the translator cannot type are left as they are. Nested IFELs are
// rewritten first, so an outer one sees what an inner one gives.
func rewriteIfelBranches(skeleton string, columnTypeMap map[string]types.CellDataType, literals []string) string {
	return replaceFuncCall(skeleton, "ifel", func(args string) string {
		parts := splitStatements(rewriteIfelBranches(args, columnTypeMap, literals))
		if len(parts) != 3 {
			return "ifel(" + strings.Join(parts, ",") + ")"
		}
		cond, a, b := parts[0], strings.TrimSpace(parts[1]), strings.TrimSpace(parts[2])
		ka, kb := operandKind(a, columnTypeMap, literals), operandKind(b, columnTypeMap, literals)
		if ka == kindEmptyText && kb.isTyped() {
			a, ka = "NULL", kindNull
		}
		if kb == kindEmptyText && ka.isTyped() {
			b, kb = "NULL", kindNull
		}
		if (ka == kindNumber && kb == kindTemporal) || (ka == kindTemporal && kb == kindNumber) {
			return "ifel(" + cond + ", " + asV1Number(a, ka) + ", " + asV1Number(b, kb) + ")"
		}
		if (ka == kindText && kb.isTyped()) || (kb == kindText && ka.isTyped()) || (ka.isTyped() && kb.isTyped() && ka != kb) {
			// A branch that is already text is left as it is: wrapping it again
			// would nest the text renderer once per level of a nested IFEL.
			if ka != kindText {
				a = newColumnFuncPrefix + "text(" + a + ")"
			}
			if kb != kindText {
				b = newColumnFuncPrefix + "text(" + b + ")"
			}
		}
		return "ifel(" + cond + ", " + a + ", " + b + ")"
	})
}

// asV1Number reads an IFEL branch of kind as a number, the way v1's aggregators and
// arithmetic read a value: a time as its Unix milliseconds.
func asV1Number(branch string, kind valueKind) string {
	if kind == kindTemporal {
		return "CAST(epoch_ms(CAST(" + branch + " AS TIMESTAMP)) AS DOUBLE)"
	}
	return "CAST(" + branch + " AS DOUBLE)"
}

// v1TimeFunc is the internal function that reads a text as a time the way v1 does
// when it compares the text with one (see rewriteTextTimeComparisons). It is
// registered with the functions of RegisterSQLFunction, under the reserved prefix
// no caller can register.
const v1TimeFunc = newColumnFuncPrefix + "v1time"

func init() {
	f := SQLFunction{
		Args:   []types.CellDataType{types.StringType},
		Result: types.TimestampType,
		Fn: func(args []any) (any, error) {
			text, ok := args[0].(string)
			if !ok {
				return nil, nil
			}
			// qlbridge's own conversion, which v1's comparison operators use
			t, ok := value.ValueToTime(value.NewStringValue(text))
			if !ok || t.IsZero() {
				return nil, nil
			}
			return t.UTC(), nil
		},
	}
	if err := checkSQLFunction(v1TimeFunc, f); err != nil {
		panic(err)
	}
	sqlFunctions[v1TimeFunc] = f
}

// v1NumberTextFunc is the internal function that writes a float the way v1's
// CONCAT does (qlbridge's NumberValue.ToString, Go's %v).
const v1NumberTextFunc = newColumnFuncPrefix + "v1num"

func init() {
	f := SQLFunction{
		Args:   []types.CellDataType{types.DoubleType},
		Result: types.StringType,
		Fn: func(args []any) (any, error) {
			v, ok := args[0].(float64)
			if !ok {
				return nil, nil
			}
			return fmt.Sprintf("%v", v), nil
		},
	}
	if err := checkSQLFunction(v1NumberTextFunc, f); err != nil {
		panic(err)
	}
	sqlFunctions[v1NumberTextFunc] = f
}

// temporalFuncs are the statement functions whose result is a time. v1 holds the
// result of dateFuncs as a date, which a text left of it does not compare with.
var (
	temporalFuncs = map[string]bool{
		"today": true, "now": true, "plusdays": true, "plusbusdays": true,
		"todate": true, "todatetime": true, "datetimeutc": true,
	}
	dateFuncs = map[string]bool{"today": true, "todate": true}
)

// comparisonOpRe matches a comparison operator at the start of a text.
var comparisonOpRe = regexp.MustCompile(`^\s*(<=|>=|!=|<>|=|<|>)\s*`)

// comparisonOpBeforeRe matches a comparison operator at the end of a text.
var comparisonOpBeforeRe = regexp.MustCompile(`\s*(<=|>=|!=|<>|=|<|>)\s*$`)

// rewriteTextTimeComparisons compares a text column with a time the way v1 does.
// qlbridge reads the text as a time (value.ValueToTime) and compares; text it cannot
// read - a repeated header row in a file, a format it does not know - does not
// compare (a null here, so an IFEL over it takes the else branch). A null on one
// side makes != true and every other comparison false. A text left of a date - a
// date or time-of-day column, TODAY(), TODATE() - is not read at all, so only !=
// over a null compares. DuckDB cannot compare text with a time, or fails on the
// first value it cannot convert. The other side is a time when it is a time column
// or a call to one of temporalFuncs; the text column is known by its type.
func rewriteTextTimeComparisons(skeleton string, columnTypeMap map[string]types.CellDataType) string {
	var out strings.Builder
	last := 0
	for _, m := range identPlaceholderRe.FindAllStringIndex(skeleton, -1) {
		ident := skeleton[m[0]:m[1]]
		if m[0] < last || columnTypeMap[unquoteDuckIdentifier(ident)] != types.StringType {
			continue
		}
		asTime := v1TimeFunc + "(" + ident + ")"
		if op := comparisonOpRe.FindStringSubmatch(skeleton[m[1]:]); op != nil {
			operandStart := m[1] + len(op[0])
			if n, isDate := temporalOperandAt(skeleton[operandStart:], columnTypeMap); n > 0 {
				if isDate {
					asTime = "CAST(NULL AS TIMESTAMP)"
				}
				operand := skeleton[operandStart : operandStart+n]
				out.WriteString(skeleton[last:m[0]])
				out.WriteString(v1TimeComparison(ident, asTime, op[1], operand, false))
				last = operandStart + n
				continue
			}
		}
		if op := comparisonOpBeforeRe.FindStringSubmatch(skeleton[:m[0]]); op != nil {
			operandEnd := m[0] - len(op[0])
			if start := temporalOperandEndingAt(skeleton[:operandEnd], columnTypeMap); start >= last {
				out.WriteString(skeleton[last:start])
				out.WriteString(v1TimeComparison(ident, asTime, op[1], skeleton[start:operandEnd], true))
				last = m[1]
			}
		}
	}
	out.WriteString(skeleton[last:])
	return out.String()
}

// v1TimeComparison renders the comparison of the text column ident, read as asTime,
// with a time operand; textRight puts the text on the right of op. v1 hands a null
// cell to qlbridge as a nil value, which is unequal to anything and equal to another
// nil, and orders against nothing. It compares only from the side of the nil, so a
// time left of a null text answers nothing, not even to !=.
func v1TimeComparison(ident, asTime, op, operand string, textRight bool) string {
	left, right := asTime, operand
	if textRight {
		left, right = operand, asTime
	}
	nullSide := ident + " IS NULL OR " + operand + " IS NULL"
	if textRight {
		nullSide = operand + " IS NULL"
	}
	switch op {
	case "!=", "<>":
		return fmt.Sprintf("(CASE WHEN %s THEN true ELSE %s <> %s END)", nullSide, left, right)
	case "=":
		return fmt.Sprintf("(CASE WHEN %s THEN %s IS NULL AND %s IS NULL ELSE %s = %s END)",
			nullSide, ident, operand, left, right)
	}
	return left + " " + op + " " + right
}

var (
	identPlaceholderPrefixRe = regexp.MustCompile("^\"\x00I\\d+\x00\"")
	identPlaceholderSuffixRe = regexp.MustCompile("\"\x00I\\d+\x00\"$")
	funcCallStartRe          = regexp.MustCompile(`^([A-Za-z_][A-Za-z0-9_.]*)\s*\(`)
	funcNameEndRe            = regexp.MustCompile(`([A-Za-z_][A-Za-z0-9_.]*)\s*$`)
)

// temporalOperandAt returns the length of the time operand text starts with - a
// time column or a call to one of temporalFuncs - or 0, and whether v1 holds it as
// a date.
func temporalOperandAt(text string, columnTypeMap map[string]types.CellDataType) (int, bool) {
	if m := identPlaceholderPrefixRe.FindString(text); m != "" {
		t := columnTypeMap[unquoteDuckIdentifier(m)]
		if cellKind(t) != kindTemporal {
			return 0, false
		}
		return len(m), t != types.TimestampType
	}
	m := funcCallStartRe.FindStringSubmatchIndex(text)
	if m == nil {
		return 0, false
	}
	name := strings.ToLower(text[m[2]:m[3]])
	if !temporalFuncs[name] {
		return 0, false
	}
	closing, ok := matchParen(text, m[1]-1)
	if !ok {
		return 0, false
	}
	return closing + 1, dateFuncs[name]
}

// temporalOperandEndingAt returns where the time operand text ends with starts, or
// -1.
func temporalOperandEndingAt(text string, columnTypeMap map[string]types.CellDataType) int {
	if m := identPlaceholderSuffixRe.FindStringIndex(text); m != nil {
		if cellKind(columnTypeMap[unquoteDuckIdentifier(text[m[0]:])]) != kindTemporal {
			return -1
		}
		return m[0]
	}
	if !strings.HasSuffix(text, ")") {
		return -1
	}
	depth := 0
	for i := len(text) - 1; i >= 0; i-- {
		switch text[i] {
		case ')':
			depth++
		case '(':
			depth--
			if depth > 0 {
				continue
			}
			m := funcNameEndRe.FindStringSubmatchIndex(text[:i])
			if m == nil || !temporalFuncs[strings.ToLower(text[m[2]:m[3]])] {
				return -1
			}
			return m[2]
		}
	}
	return -1
}

// rewriteTextLogicOperands answers an OR or AND with a text operand the way v1 does:
// with nothing, whatever the other operand is - an IFEL over it takes the else
// branch, and an OR or AND around it reads it as false. A text there reads like a
// second value to compare with (`c` == "GBP" OR "ZAR"), and DuckDB would try to
// read it as a bool and fail. The null stands for that one OR or AND, with both its
// operands, since TRUE OR NULL would still be true; AND binds tighter than OR, and
// a run of either is read from the left, as in qlbridge. A text is an operand of OR
// or AND when it stands on its own next to one: `c` == "GBP" OR ... compares it.
func rewriteTextLogicOperands(skeleton string) string {
	for {
		start, end, ok := textLogicNode(skeleton)
		if !ok {
			return skeleton
		}
		skeleton = skeleton[:start] + " CAST(NULL AS BOOLEAN) " + skeleton[end:]
	}
}

// textLogicNode returns the span of the first OR or AND in skeleton that has a
// string literal for an operand, from its left operand to its right one.
func textLogicNode(skeleton string) (int, int, bool) {
	for _, m := range duckPlaceholderRe.FindAllStringIndex(skeleton, -1) {
		before := strings.TrimRight(skeleton[:m[0]], " \t\n")
		after := strings.TrimLeft(skeleton[m[1]:], " \t\n")
		afterStart := len(skeleton) - len(after)
		keywordBefore, keywordAfter := "", ""
		if len(before) >= 3 && logicKeywordAt(skeleton, len(before)-3) == "AND" {
			keywordBefore = "AND"
		} else if len(before) >= 2 && logicKeywordAt(skeleton, len(before)-2) == "OR" {
			keywordBefore = "OR"
		}
		keywordAfter = logicKeywordAt(skeleton, afterStart)
		aloneBefore := keywordBefore != "" || before == "" || strings.HasSuffix(before, "(") || strings.HasSuffix(before, ",")
		aloneAfter := keywordAfter != "" || after == "" || strings.HasPrefix(after, ")") ||
			strings.HasPrefix(after, ",") || aliasAtRe.MatchString(" "+after)
		if !aloneBefore || !aloneAfter {
			continue
		}
		switch {
		case keywordAfter == "AND" && keywordBefore != "AND", keywordAfter != "" && keywordBefore == "":
			return m[0], logicOperandEnd(skeleton, afterStart+len(keywordAfter), keywordAfter), true
		case keywordBefore != "":
			return logicOperandStart(skeleton, len(before)-len(keywordBefore), keywordBefore), m[1], true
		}
	}
	return 0, 0, false
}

// logicKeywordAt returns the OR or AND that is the whole word at skeleton[i:], or "".
func logicKeywordAt(skeleton string, i int) string {
	for _, keyword := range []string{"OR", "AND"} {
		end := i + len(keyword)
		if i < 0 || end > len(skeleton) || !strings.EqualFold(skeleton[i:end], keyword) {
			continue
		}
		if (i == 0 || !isIdentByte(skeleton[i-1])) && (end == len(skeleton) || !isIdentByte(skeleton[end])) {
			return keyword
		}
	}
	return ""
}

// logicOperandStart returns where the left operand of the keyword at skeleton[at:]
// starts: after the comma or parenthesis around it, or - for an AND - after an OR.
func logicOperandStart(skeleton string, at int, keyword string) int {
	depth := 0
	for i := at - 1; i >= 0; i-- {
		switch skeleton[i] {
		case ')':
			depth++
		case '(', ',':
			if depth == 0 {
				return i + 1
			}
			if skeleton[i] == '(' {
				depth--
			}
		default:
			if depth == 0 && keyword == "AND" && logicKeywordAt(skeleton, i) == "OR" {
				return i + len("OR")
			}
		}
	}
	return 0
}

// logicOperandEnd returns where the right operand of a keyword, starting at
// skeleton[from:], ends: at the comma or parenthesis around it, the statement's
// alias, the next OR, or - for an AND - the next AND.
func logicOperandEnd(skeleton string, from int, keyword string) int {
	depth := 0
	for i := from; i < len(skeleton); i++ {
		switch skeleton[i] {
		case '(':
			depth++
		case ')', ',':
			if depth == 0 {
				return i
			}
			if skeleton[i] == ')' {
				depth--
			}
		default:
			if depth > 0 {
				continue
			}
			next := logicKeywordAt(skeleton, i)
			if next == "OR" || (keyword == "AND" && next == "AND") || aliasAtRe.MatchString(skeleton[i:]) {
				return i
			}
		}
	}
	return len(skeleton)
}

// aliasAtRe matches the alias of a statement at the start of a text.
var aliasAtRe = regexp.MustCompile(`(?i)^\s+AS\s`)

// numberTextComparisonRe matches a comparison of two simple operands, as
// rewriteNullSafeEquality does.
var numberTextComparisonRe = regexp.MustCompile(`(` + duckSimpleOperand + `)\s*(!=|<>|=)\s*(` + duckSimpleOperand + `)`)

// rewriteNumberTextComparisons answers a number column compared with text that is
// not a number the way v1 does: = is a null for every row (an IFEL over it takes the
// else branch), and != is true where the number is null and a null otherwise -
// DuckDB would instead try to read the text as a number and fail. Text that reads as
// a number is left to compare as a number.
func rewriteNumberTextComparisons(skeleton string, columnTypeMap map[string]types.CellDataType, literals []string) string {
	isNonNumericText := func(operand string) bool {
		m := literalOperandRe.FindStringSubmatch(operand)
		if m == nil {
			return false
		}
		idx, err := strconv.Atoi(m[1])
		if err != nil || idx >= len(literals) {
			return false
		}
		text := strings.ReplaceAll(strings.Trim(literals[idx], "'"), "''", "'")
		_, err = strconv.ParseFloat(strings.TrimSpace(text), 64)
		return err != nil
	}
	var out strings.Builder
	last := 0
	for _, m := range numberTextComparisonRe.FindAllStringSubmatchIndex(skeleton, -1) {
		before := strings.TrimRight(skeleton[:m[0]], " ")
		after := strings.TrimLeft(skeleton[m[1]:], " ")
		if bindsTighterThanComparison(before, after) {
			continue
		}
		left, op, right := skeleton[m[2]:m[3]], skeleton[m[4]:m[5]], skeleton[m[6]:m[7]]
		column := ""
		switch {
		case operandKind(left, columnTypeMap, literals) == kindNumber && identOperandRe.MatchString(left) && isNonNumericText(right):
			column = left
		case operandKind(right, columnTypeMap, literals) == kindNumber && identOperandRe.MatchString(right) && isNonNumericText(left):
			column = right
		default:
			continue
		}
		out.WriteString(skeleton[last:m[0]])
		if op == "=" {
			out.WriteString("CAST(NULL AS BOOLEAN)")
		} else {
			out.WriteString("( " + column + " IS NULL OR NULL )")
		}
		last = m[1]
	}
	out.WriteString(skeleton[last:])
	return out.String()
}

// replaceFuncCall rewrites every call to name through expand, which is handed
// the call's argument text. It is a scan rather than a regex because a call's
// arguments can contain nested calls and parenthesised expressions, which a
// regex cannot match to the right closing parenthesis.
//
// A match is only a call when the name is a whole word followed by '(' - so a
// column called `median value` is not one - and a name inside a string literal
// never reaches here, those having been replaced by placeholders upstream.
func replaceFuncCall(skeleton string, name string, expand func(args string) string) string {
	var out strings.Builder
	lowered := strings.ToLower(skeleton)
	i := 0
	for i < len(skeleton) {
		idx := strings.Index(lowered[i:], name)
		if idx < 0 {
			out.WriteString(skeleton[i:])
			break
		}
		start := i + idx
		end := start + len(name)

		// The name has to stand alone: neither preceded nor followed by a
		// character that would make it part of a longer identifier. An
		// underscore counts, so lmnfn_median is not a median call - which is
		// what keeps this from rewriting its own output.
		prevOk := start == 0 || !isIdentByte(skeleton[start-1])
		argStart := end
		for argStart < len(skeleton) && skeleton[argStart] == ' ' {
			argStart++
		}
		if !prevOk || argStart >= len(skeleton) || skeleton[argStart] != '(' {
			out.WriteString(skeleton[i:end])
			i = end
			continue
		}

		closing, ok := matchParen(skeleton, argStart)
		if !ok {
			out.WriteString(skeleton[i:])
			break
		}
		out.WriteString(skeleton[i:start])
		out.WriteString(expand(skeleton[argStart+1 : closing]))
		i = closing + 1
	}
	return out.String()
}

// matchParen returns the index of the parenthesis closing the one at open,
// skipping over nested pairs, and whether there was one.
func matchParen(s string, open int) (int, bool) {
	depth := 0
	for i := open; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i, true
			}
		}
	}
	return 0, false
}

func isIdentByte(b byte) bool {
	return b == '_' ||
		(b >= '0' && b <= '9') ||
		(b >= 'a' && b <= 'z') ||
		(b >= 'A' && b <= 'Z')
}
