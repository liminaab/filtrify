//go:build duckdb_arrow

package operatorv2

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/operator"
	"github.com/liminaab/filtrify/types"
)

// These tests run ChangeColumnType, MappedValue, CumulativeSum and RenameColumn
// through v1 and v2 over the same input and require v1's result: the same
// columns in the same order, the same text in every cell (as exportmanager
// writes it to a file) and, per column, v1's cell type.

// cdStep is one operator configuration, run by both generations. v1Config, when
// set, is the configuration v1 runs instead: the v1 result v2 is held to.
type cdStep struct {
	v1       types.TransformationOperator
	v2       types.TransformationOperatorv2
	config   string
	v1Config string
}

// cdCCTDateInZone is a text to Date conversion in zone, held to v1's result
// without the zone. v1 keeps the zone's midnight in the Date cell, which a later
// conversion reads in UTC (east of UTC a day earlier); v2 holds the calendar
// date, as timestamps are always UTC (prod-compat-findings.md, Decisions).
func cdCCTDateInZone(column string, format string, zone string) cdStep {
	conf := func(zone string) string {
		return fmt.Sprintf(`{"stringDateConfiguration":{"dateFormat":%q,"timezone":%q},"targetType":8}`, format, zone)
	}
	step := cdCCT(column, conf(zone))
	step.v1Config = fmt.Sprintf(`{"columns":{%q:%s}}`, column, conf(""))
	return step
}

func cdCCT(column string, conf string) cdStep {
	return cdStep{
		v1:     &operator.ChangeColumnTypeOperator{},
		v2:     &ChangeColumnTypeOperator{},
		config: fmt.Sprintf(`{"columns":{%q:%s}}`, column, conf),
	}
}

func cdNewColumn(statement string) cdStep {
	b, err := json.Marshal(&NewColumnConfiguration{Statement: statement})
	if err != nil {
		panic(err)
	}
	return cdStep{v1: &operator.NewColumnOperator{}, v2: &NewColumnOperatorv2{WithKinds: true}, config: string(b)}
}

// cdRunSteps converts data for both generations and runs the steps in order on
// each; a side stops at its first error. As in Transformv2, NewColumn adds kind
// columns, which the steps carry and v2's result leaves out.
func cdRunSteps(t *testing.T, data [][]string, convertNumbers bool, steps ...cdStep) (*types.DataSet, *types.DataSetv2, error, error) {
	t.Helper()
	v1, err := conversion.ConvertToTypedData(data, true, true, nil, convertNumbers)
	if err != nil {
		t.Fatalf("v1 conversion failed: %v", err)
	}
	v2, err := conversion.ConvertToTypedDatav2(data, true, true, nil, convertNumbers)
	if err != nil {
		t.Fatalf("v2 conversion failed: %v", err)
	}
	t.Cleanup(v2.Release)

	var errV1, errV2 error
	for i, s := range steps {
		if errV1 == nil {
			var out *types.DataSet
			out, errV1 = cdTransformV1(s, v1)
			if errV1 != nil {
				errV1 = fmt.Errorf("step %d: %w", i, errV1)
			} else {
				v1 = out
			}
		}
		if errV2 == nil {
			var out *types.DataSetv2
			out, errV2 = s.v2.Transform(v2, s.config, map[string]*types.DataSetv2{})
			if errV2 != nil {
				errV2 = fmt.Errorf("step %d: %w", i, errV2)
			} else {
				t.Cleanup(out.Release)
				v2 = out
			}
		}
	}
	if errV2 == nil {
		v2 = WithoutKindColumns(v2)
		t.Cleanup(v2.Release)
	}
	return v1, v2, errV1, errV2
}

// cdV1Panic is v1 crashing on a configuration: whatever v2 does there is no
// regression.
type cdV1Panic struct{ value any }

func (p cdV1Panic) Error() string { return fmt.Sprintf("v1 panicked: %v", p.value) }

func cdTransformV1(s cdStep, in *types.DataSet) (out *types.DataSet, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = cdV1Panic{r}
		}
	}()
	config := s.config
	if s.v1Config != "" {
		config = s.v1Config
	}
	return s.v1.Transform(in, config, map[string]*types.DataSet{})
}

// cdV1Text renders a v1 cell as exportmanager writes it, except a timestamp,
// which is rendered in UTC: v1 keeps a parsed offset or zone in the cell, v2
// holds every timestamp in UTC (prod-compat-findings.md, Decisions), so the
// instant is what has to match.
func cdV1Text(c *types.DataColumn) string {
	if c == nil || c.CellValue == nil || c.CellValue.DataType == types.NilType {
		return ""
	}
	if c.CellValue.DataType == types.TimestampType {
		return c.CellValue.TimestampValue.UTC().Format(time.RFC3339)
	}
	return c.CellValue.ToString()
}

func cdRowsV1(ds *types.DataSet) []string {
	out := make([]string, len(ds.Rows))
	for i, r := range ds.Rows {
		parts := make([]string, len(r.Columns))
		for j, c := range r.Columns {
			parts[j] = c.ColumnName + "=" + cdV1Text(c)
		}
		out[i] = strings.Join(parts, "|")
	}
	return out
}

func cdRowsV2(ds *types.DataSetv2) []string {
	out := make([]string, ds.NumRows())
	for r := range ds.NumRows() {
		parts := make([]string, ds.NumCols())
		for c := range ds.NumCols() {
			col := ds.Column(int(c))
			arr, idx, _ := newFlatColumn(col).at(r)
			text, _ := v2TextOf(arr, idx)
			parts[c] = col.Name() + "=" + text
		}
		out[r] = strings.Join(parts, "|")
	}
	return out
}

// cdRowDiff lists the cells that differ, or both row lists when their shape does.
func cdRowDiff(want, got []string) string {
	var sb strings.Builder
	if len(want) != len(got) {
		return fmt.Sprintf("v1:\n  %s\nv2:\n  %s", strings.Join(want, "\n  "), strings.Join(got, "\n  "))
	}
	for i := range want {
		w, g := strings.Split(want[i], "|"), strings.Split(got[i], "|")
		if len(w) != len(g) {
			fmt.Fprintf(&sb, "  row %d\n    v1: %s\n    v2: %s\n", i, want[i], got[i])
			continue
		}
		for j := range w {
			if w[j] != g[j] {
				fmt.Fprintf(&sb, "  row %d: v1 %s, v2 %s\n", i, w[j], g[j])
			}
		}
	}
	return sb.String()
}

// cdTypesV1 is each column's type by position: the type of its non-null cells,
// NilType when it has none, and "mixed" when v1 holds several types in it.
func cdTypesV1(ds *types.DataSet) []string {
	if len(ds.Rows) == 0 {
		return nil
	}
	seen := make([]map[types.CellDataType]bool, len(ds.Rows[0].Columns))
	for i := range seen {
		seen[i] = map[types.CellDataType]bool{}
	}
	for _, r := range ds.Rows {
		for j, c := range r.Columns {
			if j < len(seen) && c != nil && c.CellValue != nil && c.CellValue.DataType != types.NilType {
				seen[j][c.CellValue.DataType] = true
			}
		}
	}
	out := make([]string, len(seen))
	for j, s := range seen {
		switch len(s) {
		case 0:
			out[j] = types.NilType.String()
		case 1:
			for typ := range s {
				out[j] = typ.String()
			}
		default:
			out[j] = "mixed"
		}
	}
	return out
}

func cdTypesV2(ds *types.DataSetv2) []string {
	out := make([]string, ds.NumCols())
	for c := range ds.NumCols() {
		out[c] = conversion.FiltrifyType(ds.Column(int(c)).DataType()).String()
	}
	return out
}

// cdAssertSame requires v2 to fail where v1 fails, and otherwise v1's rows and
// column types. A column v1 fills with several types is not type-checked: an
// Arrow column has one type, and only its text can match. Nor is a column v1
// leaves with nulls only: cdAssertSameAllNullTypes checks those.
func cdAssertSame(t *testing.T, outV1 *types.DataSet, outV2 *types.DataSetv2, errV1, errV2 error) {
	t.Helper()
	cdAssertSameRows(t, outV1, outV2, errV1, errV2, false)
}

// cdAssertSameAllNullTypes is cdAssertSame that also requires v2 to type a
// column of nulls only as v1 does: NilType.
func cdAssertSameAllNullTypes(t *testing.T, outV1 *types.DataSet, outV2 *types.DataSetv2, errV1, errV2 error) {
	t.Helper()
	cdAssertSameRows(t, outV1, outV2, errV1, errV2, true)
}

func cdAssertSameRows(t *testing.T, outV1 *types.DataSet, outV2 *types.DataSetv2, errV1, errV2 error, allNullTypes bool) {
	t.Helper()
	var crashed cdV1Panic
	if errors.As(errV1, &crashed) {
		t.Logf("%v; v2 error: %v", errV1, errV2)
		return
	}
	if errV1 != nil || errV2 != nil {
		if (errV1 == nil) != (errV2 == nil) {
			t.Fatalf("v1 error: %v\nv2 error: %v", errV1, errV2)
		}
		return
	}
	want, got := cdRowsV1(outV1), cdRowsV2(outV2)
	if strings.Join(want, "\n") != strings.Join(got, "\n") {
		t.Errorf("rows differ\n%s", cdRowDiff(want, got))
	}
	wantTypes, gotTypes := cdTypesV1(outV1), cdTypesV2(outV2)
	if len(wantTypes) == 0 {
		return
	}
	if len(wantTypes) != len(gotTypes) {
		t.Fatalf("column count: v1 %d, v2 %d", len(wantTypes), len(gotTypes))
	}
	for i := range wantTypes {
		if wantTypes[i] == "mixed" || (wantTypes[i] == types.NilType.String() && !allNullTypes) {
			continue
		}
		if wantTypes[i] != gotTypes[i] {
			t.Errorf("column %d (%s) type: v1 %s, v2 %s", i, outV2.Column(i).Name(), wantTypes[i], gotTypes[i])
		}
	}
}

// cdSourceData has a column per kind of input prod projects convert: numbers in
// several notations, dates and date times as text in the formats prod reads,
// timestamps, unix millis and Excel serials. Every
// column has an empty cell and most an unparsable one.
var cdSourceData = [][]string{
	{"numText", "numComma", "numClean", "intClean", "dateText", "dateDots", "dateTimeDots", "usDate", "monText", "yearMonth", "ts", "millis", "flag"},
	{"1234.5", "1.234,5", "1234.5", "45356", "2024-03-05", "05.03.2024", "05.03.2024 10:11:12", "03/05/2024", "05-Mar-24", "240305", "2024-03-05T23:30:00Z", "1709681400000", "true"},
	{"1.5", "1,5", "1.5", "1", "2024-12-31", "31.12.2024", "31.12.2024 23:59:59", "12/31/2024", "31-Dec-24", "241231", "2024-12-31T22:30:00Z", "1735684200000", "false"},
	{"", "", "", "", "", "", "", "", "", "", "", "", ""},
	{"abc", "x", "-0.000001", "0", "garbage", "x", "x", "13/01/2024", "x", "x", "2024-03-05T09:47:15Z", "0", "true"},
	{"-0.000001", "12 345,67", "1000000", "-7", "05.03.2024", "5.3.2024", "05.03.2024 00:00:00", "3/5/2024", "1-Jan-24", "2403", "2024-06-29T22:00:00Z", "1719698400000", "false"},
	{"1000000", "1,234.56", "3", "1709681400", "20240305", "2024-03-05", "05.03.2024", "x", "2024-03-05", "20240305", "2024-01-01T00:00:00Z", "1704067200000", "true"},
}

// cdProdConversions is every distinct column conversion of the export manager
// projects of three client prod databases.
var cdProdConversions = []string{
	`{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":0,"thousandSeperator":""},"targetType":4}`,
	`{"dateTimeDateConfiguration":{"timezone":"Europe/Stockholm"},"targetType":8}`,
	`{"numericDateConfiguration":{"isExcelDate":false,"isUnixMillis":true,"isUnixSeconds":false},"targetType":2}`,
	`{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":0,"thousandSeperator":","},"targetType":4}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":0,"thousandSeperator":" "},"targetType":4}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":0,"thousandSeperator":""},"targetType":4}`,
	`{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":""},"targetType":3}`,
	`{"dateTimeDateConfiguration":{"timezone":"Europe/Athens"},"targetType":8}`,
	`{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":""},"targetType":8}`,
	`{"targetType":1}`,
	`{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":2,"thousandSeperator":""},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":2,"thousandSeperator":"."},"targetType":3}`,
	`{"stringDateConfiguration":{"dateFormat":"dd.MM.yyyy","timezone":""},"targetType":3}`,
	`{"numericDateConfiguration":{"isExcelDate":true,"isUnixMillis":false,"isUnixSeconds":false},"targetType":4}`,
	`{"stringDateConfiguration":{"dateFormat":"dd.MM.yyyy hh:mm:ss","timezone":"Europe/Vienna"},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":6,"thousandSeperator":""},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":4,"thousandSeperator":""},"targetType":3}`,
	`{"targetType":8}`,
	`{"stringDateConfiguration":{"dateFormat":"dd.MM.yyyy","timezone":""},"targetType":8}`,
	`{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":4,"thousandSeperator":""},"targetType":3}`,
	`{"stringDateConfiguration":{"dateFormat":"yyyy","timezone":""},"targetType":3}`,
	`{"numericDateConfiguration":{"isExcelDate":false,"isUnixMillis":false,"isUnixSeconds":true},"targetType":1}`,
	`{"targetType":2}`,
	`{"stringDateConfiguration":{"dateFormat":"MM/dd/yyyy","timezone":""},"targetType":8}`,
	`{"stringDateConfiguration":{"dateFormat":"MM","timezone":""},"targetType":3}`,
	`{"targetType":4}`,
	`{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":"Europe/Vienna"},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":2,"thousandSeperator":""},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":6,"thousandSeperator":"."},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":0,"thousandSeperator":""},"targetType":3}`,
	`{"stringDateConfiguration":{"dateFormat":"yyyyMMdd","timezone":""},"targetType":8}`,
	`{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":"Europe/Athens"},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":6,"thousandSeperator":""},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":9,"thousandSeperator":""},"targetType":3}`,
	`{"stringDateConfiguration":{"dateFormat":"yyyyMMdd","timezone":""},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":"","numberOfDecimals":0,"thousandSeperator":""},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":0,"thousandSeperator":""},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":"","numberOfDecimals":0,"thousandSeperator":","},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":0,"thousandSeperator":"."},"targetType":3}`,
	`{"dateTimeDateConfiguration":{"timezone":"Europe/Vienna"},"targetType":8}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":4,"thousandSeperator":"."},"targetType":3}`,
	`{"targetType":3}`,
	`{"stringDateConfiguration":{"dateFormat":"dd","timezone":""},"targetType":3}`,
	`{"stringDateConfiguration":{"dateFormat":"yyMMdd","timezone":""},"targetType":3}`,
	`{"dateTimeDateConfiguration":{"timezone":"UTC"},"targetType":8}`,
	`{"numericDateConfiguration":{"isExcelDate":false,"isUnixMillis":false,"isUnixSeconds":true},"targetType":4}`,
	`{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd hh:mm","timezone":"Europe/Stockholm"},"targetType":3}`,
	`{"stringDateConfiguration":{"dateFormat":"dd-MMM-yy","timezone":""},"targetType":8}`,
	`{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":"Europe/Stockholm"},"targetType":2}`,
	`{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":2,"thousandSeperator":","},"targetType":3}`,
	`{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":8,"thousandSeperator":"."},"targetType":3}`,
	`{"stringDateConfiguration":{"dateFormat":"dd.MM.yyyy hh:mm:ss","timezone":""},"targetType":3}`,
}

// TestChangeColumnTypeV1CompatProdConversions runs every prod conversion over
// every source column, with numbers read from text (exportmanager's CSV input)
// and typed (driver data).
func TestChangeColumnTypeV1CompatProdConversions(t *testing.T) {
	t.Parallel()
	for i, conf := range cdProdConversions {
		for _, column := range cdSourceData[0] {
			for _, convertNumbers := range []bool{true, false} {
				t.Run(fmt.Sprintf("%02d/%s/convertNumbers=%v", i, column, convertNumbers), func(t *testing.T) {
					t.Parallel()
					outV1, outV2, errV1, errV2 := cdRunSteps(t, cdSourceData, convertNumbers, cdCCT(column, conf))
					cdAssertSameWithConfig(t, conf, outV1, outV2, errV1, errV2)
				})
			}
		}
	}
}

func cdAssertSameWithConfig(t *testing.T, conf string, outV1 *types.DataSet, outV2 *types.DataSetv2, errV1, errV2 error) {
	t.Helper()
	t.Logf("conversion: %s", conf)
	cdAssertSame(t, outV1, outV2, errV1, errV2)
}

// TestChangeColumnTypeV1CompatSkipConversionIfFails covers the flag prod never
// sets but the editor offers, over unparsable cells.
func TestChangeColumnTypeV1CompatSkipConversionIfFails(t *testing.T) {
	t.Parallel()
	for name, conf := range map[string]string{
		"to Double, skip":     `{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":0,"thousandSeperator":""},"targetType":4,"skipConversionIfFails":true}`,
		"to Double, no skip":  `{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":0,"thousandSeperator":""},"targetType":4,"skipConversionIfFails":false}`,
		"to Date, skip":       `{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":""},"targetType":8,"skipConversionIfFails":true}`,
		"to Timestamp, skip":  `{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":"Europe/Stockholm"},"targetType":2,"skipConversionIfFails":true}`,
		"to Long, skip":       `{"targetType":1,"skipConversionIfFails":true}`,
		"to Bool, skip":       `{"targetType":5,"skipConversionIfFails":true}`,
		"to TimeOfDay, skip":  `{"targetType":9,"skipConversionIfFails":true}`,
		"to Int, skip":        `{"targetType":0,"skipConversionIfFails":true}`,
		"to Int, no skip":     `{"targetType":0}`,
		"to Bool, no skip":    `{"targetType":5}`,
		"to TimeOfDay, plain": `{"targetType":9}`,
	} {
		for _, column := range []string{"numText", "dateText", "ts", "flag"} {
			t.Run(name+"/"+column, func(t *testing.T) {
				t.Parallel()
				outV1, outV2, errV1, errV2 := cdRunSteps(t, cdSourceData, false, cdCCT(column, conf))
				cdAssertSameWithConfig(t, conf, outV1, outV2, errV1, errV2)
			})
		}
	}
}

// cdMixedData is prod's _Price input (alag 4, 91): the average price is made
// text with six decimals first, then an IFEL picks it on FX rows, the quoted
// price on GBP rows and the quoted price scaled by 0.01 elsewhere.
var cdMixedData = [][]string{
	{"InstrumentClass", "InstrumentType", "Currency", "AcquiredPriceAverageBalance", "QuotedPrice", "When"},
	{"FX (Spot/Forward)", "FX Forward", "SEK", "3.4427", "3.4427", "2024-03-05T23:30:00Z"},
	{"Equity", "Stock", "GBP", "", "1234.5", "2024-03-05T23:30:00Z"},
	{"Bond", "Bond", "EUR", "", "2.135", "2024-06-30T00:00:00Z"},
	{"Equity", "Stock", "USD", "", "4366", "2024-12-31T22:30:00Z"},
	{"Equity", "Total Return Swap", "GBP", "", "68.86", ""},
	{"Equity", "Stock", "", "", "", ""},
}

const cdMixedPrice = "IFEL(`InstrumentClass`==\"FX (Spot/Forward)\",`AcquiredPriceAverageBalance`," +
	"IFEL(`InstrumentType`!=\"Total Return Swap\" AND `Currency`=\"GBP\",`QuotedPrice`,MULTIPLY(`QuotedPrice`,0.01))) AS `_Price`"

const cdSixDecimals = `{"targetType":3,"stringNumericConfiguration":{"decimalSymbol":".","thousandSeperator":"","numberOfDecimals":6}}`

// TestChangeColumnTypeV1CompatAfterMixedIfel converts a column v1 holds as
// numbers on some rows and text on others. v1 converts each cell from its own
// type; prod's _Price chain ends in "to String, six decimals", which v1 applies
// to the number rows (the text rows are six-decimal text already), so every
// delivered price has six decimals.
func TestChangeColumnTypeV1CompatAfterMixedIfel(t *testing.T) {
	t.Parallel()
	for name, conf := range map[string]string{
		"prod _Price: to String, 6 decimals":    cdSixDecimals,
		"to String, 0 decimals":                 `{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":0,"thousandSeperator":""},"targetType":3}`,
		"to String, comma decimals":             `{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":2,"thousandSeperator":"."},"targetType":3}`,
		"to Double, comma decimal dot thousand": `{"stringNumericConfiguration":{"decimalSymbol":",","numberOfDecimals":0,"thousandSeperator":"."},"targetType":4}`,
		"to Double, dot decimal":                `{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":0,"thousandSeperator":""},"targetType":4}`,
		"to Long":                               `{"targetType":1}`,
	} {
		for _, convertNumbers := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/convertNumbers=%v", name, convertNumbers), func(t *testing.T) {
				t.Parallel()
				outV1, outV2, errV1, errV2 := cdRunSteps(t, cdMixedData, convertNumbers,
					cdCCT("AcquiredPriceAverageBalance", cdSixDecimals),
					cdNewColumn(cdMixedPrice),
					cdCCT("_Price", conf))
				cdAssertSameWithConfig(t, conf, outV1, outV2, errV1, errV2)
			})
		}
	}

	// a time on some rows and text on the others, then made a date
	mixedTime := "IFEL(`Currency`==\"\", \"n/a\", `When`) AS `_When`"
	for name, conf := range map[string]string{
		"to String with a date format": `{"stringDateConfiguration":{"dateFormat":"MM/dd/yyyy","timezone":""},"targetType":3}`,
		"to Date":                      `{"dateTimeDateConfiguration":{"timezone":"Europe/Stockholm"},"targetType":8}`,
	} {
		t.Run("time and text "+name, func(t *testing.T) {
			t.Parallel()
			outV1, outV2, errV1, errV2 := cdRunSteps(t, cdMixedData, true, cdNewColumn(mixedTime), cdCCT("_When", conf))
			cdAssertSameWithConfig(t, conf, outV1, outV2, errV1, errV2)
		})
	}
}

// TestChangeColumnTypeV1CompatChains runs the two-step conversions prod chains:
// a text or a timestamp made a date (in a zone), then that date made text, a
// number or a time of day.
func TestChangeColumnTypeV1CompatChains(t *testing.T) {
	t.Parallel()
	toDateFromTime := func(zone string) string {
		return fmt.Sprintf(`{"dateTimeDateConfiguration":{"timezone":%q},"targetType":8}`, zone)
	}
	toTimestampFromText := func(zone string) string {
		return fmt.Sprintf(`{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":%q},"targetType":2}`, zone)
	}
	then := map[string]string{
		"then String yyyy-MM-dd": `{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":""},"targetType":3}`,
		"then String dd.MM.yyyy": `{"stringDateConfiguration":{"dateFormat":"dd.MM.yyyy","timezone":""},"targetType":3}`,
		"then Long":              `{"targetType":1}`,
		"then unix seconds":      `{"numericDateConfiguration":{"isExcelDate":false,"isUnixMillis":false,"isUnixSeconds":true},"targetType":1}`,
		"then TimeOfDay":         `{"targetType":9}`,
		"then Timestamp":         `{"targetType":2}`,
		"then plain String":      `{"targetType":3}`,
	}
	for _, zone := range []string{"", "UTC", "Europe/Stockholm", "Europe/Vienna", "Europe/Athens", "Asia/Tokyo", "America/New_York"} {
		for thenName, thenConf := range then {
			t.Run("text to Date in "+zone+"/"+thenName, func(t *testing.T) {
				t.Parallel()
				outV1, outV2, errV1, errV2 := cdRunSteps(t, cdSourceData, false,
					cdCCTDateInZone("dateText", "yyyy-MM-dd", zone), cdCCT("dateText", thenConf))
				cdAssertSame(t, outV1, outV2, errV1, errV2)
			})
			t.Run("timestamp to Date in "+zone+"/"+thenName, func(t *testing.T) {
				t.Parallel()
				outV1, outV2, errV1, errV2 := cdRunSteps(t, cdSourceData, false,
					cdCCT("ts", toDateFromTime(zone)), cdCCT("ts", thenConf))
				cdAssertSame(t, outV1, outV2, errV1, errV2)
			})
			t.Run("text to Timestamp in "+zone+"/"+thenName, func(t *testing.T) {
				t.Parallel()
				outV1, outV2, errV1, errV2 := cdRunSteps(t, cdSourceData, false,
					cdCCT("dateText", toTimestampFromText(zone)), cdCCT("dateText", thenConf))
				cdAssertSame(t, outV1, outV2, errV1, errV2)
			})
		}
	}
}

// TestChangeColumnTypeV1CompatKnownDifferences pins, one per test, the
// conversions where v2 answered differently from v1. The date columns hold an
// unparsable cell, so they stay text and are converted: a column whose every
// cell is a valid date is a date column already. A conversion whose every cell
// fails is a null column of the target type in v2, where v1 has no type for it:
// a type-only difference, accepted (allNull).
func TestChangeColumnTypeV1CompatKnownDifferences(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		data    [][]string
		steps   []cdStep
		allNull *types.CellDataType
	}{
		"text date in Tokyo, then String": {
			data: [][]string{{"d"}, {"2024-03-05"}, {"2024-12-31"}, {"garbage"}},
			steps: []cdStep{
				cdCCTDateInZone("d", "yyyy-MM-dd", "Asia/Tokyo"),
				cdCCT("d", `{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":""},"targetType":3}`),
			},
		},
		"date to TimeOfDay": {
			data: [][]string{{"ts"}, {"2024-03-05T10:00:00Z"}, {"2024-12-31T22:30:00Z"}},
			steps: []cdStep{
				cdCCT("ts", `{"dateTimeDateConfiguration":{"timezone":"UTC"},"targetType":8}`),
				cdCCT("ts", `{"targetType":9}`),
			},
		},
		"text with an offset to Timestamp": {
			data: [][]string{{"ts"}, {"2025-06-30T12:47:15+05:30"}, {"x"}},
			steps: []cdStep{
				cdCCT("ts", `{"targetType":2}`),
			},
		},
		"a timestamp with an offset next to a converted column": {
			data: [][]string{{"ts", "n"}, {"2025-06-30T12:47:15+05:30", "1"}, {"2025-06-30T09:00:00Z", "2"}},
			steps: []cdStep{
				cdCCT("n", `{"targetType":3}`),
			},
		},
		"text date in Stockholm to Timestamp": {
			data: [][]string{{"d"}, {"2024-03-05"}, {"2024-06-30"}, {"garbage"}},
			steps: []cdStep{
				cdCCT("d", `{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":"Europe/Stockholm"},"targetType":2}`),
			},
		},
		"all cells unparsable to Double": {
			data: [][]string{{"n"}, {"abc"}, {""}},
			steps: []cdStep{
				cdCCT("n", `{"stringNumericConfiguration":{"decimalSymbol":".","numberOfDecimals":0,"thousandSeperator":""},"targetType":4}`),
			},
			allNull: ptrTo(types.DoubleType),
		},
		"all cells empty to Date": {
			data: [][]string{{"d", "k"}, {"", "1"}, {"", "2"}},
			steps: []cdStep{
				cdCCT("d", `{"stringDateConfiguration":{"dateFormat":"yyyy-MM-dd","timezone":""},"targetType":8}`),
			},
			allNull: ptrTo(types.DateType),
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			outV1, outV2, errV1, errV2 := cdRunSteps(t, tc.data, false, tc.steps...)
			if tc.allNull == nil {
				cdAssertSameAllNullTypes(t, outV1, outV2, errV1, errV2)
				return
			}
			cdAssertSame(t, outV1, outV2, errV1, errV2)
			if got := conversion.FiltrifyType(outV2.Column(0).DataType()); got != *tc.allNull {
				t.Errorf("v2 types the null column %s, want the target type %s", got, *tc.allNull)
			}
		})
	}
}
