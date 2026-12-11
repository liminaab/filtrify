package conversion

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/liminaab/filtrify/types"
	assert2 "github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBasicConversionv2(t *testing.T) {
	assert := assert2.New(t)
	result, err := ConvertToTypedDatav2(sampleData, true, true, nil, true)
	assert.Nil(err)
	assert.Equal(int64(4), result.NumRows())
	assert.Equal(int64(5), result.NumCols())
	for j := 0; j < 5; j++ {
		dataType := result.Column(j).DataType()
		assert.Equal(arrow.PrimitiveTypes.Int32.ID(), dataType.ID())
	}
}

func TestDateConversionv2(t *testing.T) {
	assert := assert2.New(t)
	result, err := ConvertToTypedDatav2(sampleDateTable, true, true, nil, true)
	assert.Nil(err)
	assert.Equal(int64(len(sampleDateTable)-1), result.NumRows())
	assert.Equal(int64(1), result.NumCols())
	stringType := (&arrow.StringType{}).ID()
	// those rows can't be parsed as date - because it is not clear which is month and which is day
	assert.Equal(int64(stringType), int64(result.Column(0).DataType().ID()))
}

func TestDateConversion2v2(t *testing.T) {
	assert := assert2.New(t)
	result, err := ConvertToTypedDatav2(sampleDateTable2, true, true, nil, true)
	assert.Nil(err)
	assert.Equal(int64(len(sampleDateTable)-1), result.NumRows())
	assert.Equal(int64(1), result.NumCols())
	column0 := result.Column(0)
	assert.Equal(int64(arrow.PrimitiveTypes.Date32.ID()), int64(column0.DataType().ID()))
	// every row, as v1 checks every row
	row := 0
	for _, chunk := range column0.Data().Chunks() {
		dateChunk := chunk.(*array.Date32)
		for i := 0; i < dateChunk.Len(); i++ {
			assert.False(dateChunk.IsNull(i), "row %d is null", row)
			assert.Equal("02/13/2024", dateChunk.Value(i).ToTime().Format("01/02/2006"), "row %d", row)
			row++
		}
	}
	assert.Equal(len(sampleDateTable)-1, row)
}

func TestSimpleConversionWithoutHeader(t *testing.T) {
	assert := assert2.New(t)
	data := [][]string{
		{"15", "test text", "2008-06-02T15:04:05", "3.25"},
	}
	ds, err := ConvertToTypedDatav2(data, false, true, nil, false)
	assert.True(err == nil, "no error: %v", err)
	assert.True(ds.NumRows() == 1, "invalid row count in conversion")
	assert.True(ds.NumCols() == 4, "invalid column count")

	firstColumn := ds.Column(0)
	stringType := (&arrow.StringType{}).ID()
	timestampType := (&arrow.TimestampType{}).ID()

	assert.True(firstColumn.DataType().ID() == stringType, "invalid conversion type should be string")
	textColumn := ds.Column(1)
	assert.True(textColumn.DataType().ID() == stringType, "invalid conversion type should be string")
	timeColumn := ds.Column(2)
	assert.True(timeColumn.DataType().ID() == timestampType, "invalid conversion type should be timestamp")
	stringCol := ds.Column(3)
	assert.True(stringCol.DataType().ID() == stringType, "invalid conversion type should be string")
}

func TestDateConversion_2(t *testing.T) {
	assert := assert2.New(t)
	data := [][]string{
		{"2020-01-01", "20200101", "01/01/2020", "01/01/2020"},
		{"2020-01-08", "20200108", "01/08/2020", "08/01/2020"},
		{"2020-01-13", "20200113", "01/13/2020", "13/01/2020"},
	}
	ds, err := ConvertToTypedDatav2(data, false, true, nil, true)
	assert.True(err == nil, "no error: %v", err)
	assert.True(ds.NumRows() == 3, "invalid row count in conversion")
	colCount := ds.NumCols()
	for i := range colCount {
		currentCol := ds.Column(int(i))
		dateType := arrow.PrimitiveTypes.Date32.ID()
		assert.Equal(dateType, currentCol.DataType().ID(), "invalid conversion type should be date but it is %s", currentCol.DataType().ID())
	}
}

func TestDateTimeConversion(t *testing.T) {
	assert := assert2.New(t)
	data := [][]string{
		{"2020-01-01 12:20:04", "01/01/2020 12:20:04", "09/01/2020 12:20:04"},
		{"2020-01-08 12:20:04", "01/08/2020 12:20:04", "01/08/2020 12:20:04"},
		{"2020-01-13 12:20:04", "01/13/2020 12:20:04", "02/16/2020 12:20:04"},
	}
	ds, err := ConvertToTypedDatav2(data, false, true, nil, true)
	assert.True(err == nil, "no error: %v", err)
	assert.True(ds.NumRows() == 3, "invalid row count in conversion")
	timestampType := (&arrow.TimestampType{}).ID()
	for i := range ds.NumCols() {
		currentCol := ds.Column(int(i))
		assert.Equal(timestampType, currentCol.DataType().ID(), "invalid conversion type should be timestamp")

	}
}

func TestTimeOnlyConversion(t *testing.T) {
	assert := assert2.New(t)
	data := [][]string{
		{"12:20:04", "12:30:04", "12:20:04", "12:20:04"},
		{"12:20:04", "16:45:04", "12:20:04", "12:20:04"},
		{"12:20:04", "12:20", "12:20:59", "12:20:04"},
	}
	ds, err := ConvertToTypedDatav2(data, false, true, nil, true)
	assert.True(err == nil, "no error: %v", err)
	assert.True(ds.NumRows() == 3, "invalid row count in conversion")
	timeOfDayType := arrow.FixedWidthTypes.Time64us.ID()
	stringType := (&arrow.StringType{}).ID()

	for i := range ds.NumCols() {
		if i == 1 {
			assert.Equal(stringType, ds.Column(int(i)).DataType().ID(), "invalid conversion type should be string")
		} else {
			assert.Equal(timeOfDayType, ds.Column(int(i)).DataType().ID(), "invalid conversion type should be time")
		}
	}
}

func TestConversionUAT1(t *testing.T) {
	assert := assert2.New(t)
	var uat1TestData [][]string = [][]string{
		{"Instrument name", "Instrument Type", "Quantity", "Market Value (Base)", "Exposure %", "Maturity Date", "EU Sanction listed", "Active From"},
		{"ERIC B SS Equity", "Equity", "175000.00", "2000000.00", "8%", "", "true", "2020-01-01 12:00:00"},
		{"AMZN US Equity", "Equity", "1500.00", "6000000.00", "25%", "", "false", "2020-03-01 12:00:00"},
		{"T 0 12/31/21", "Bill", "9000000.00", "8750000.00", "30%", "2021-12-31", "false", "2020-11-22 12:00:00"},
		{"ESZ1", "Index Future", "-10.00", "-495000.00", "17%", "2021-12-16", "false", "2021-04-06 12:00:00"},
		{"USD Cash", "Cash Account", "5000000.00", "5000000.0", "20%", "", "", "2020-01-01 12:00:00"},
	}
	ds, err := ConvertToTypedDatav2(uat1TestData, true, true, nil, false)
	assert.True(err == nil, "no error: %v", err)
	assert.True(ds.NumRows() == 5, "invalid row count in conversion")

	stringType := (&arrow.StringType{}).ID()
	dateType := (&arrow.Date32Type{}).ID()
	boolType := (&arrow.BooleanType{}).ID()
	timestampType := (&arrow.TimestampType{}).ID()

	col0 := ds.Column(0)
	assert.Equal("Instrument name", col0.Name(), "invalid column name on conversion")

	assert.Equal(stringType, col0.DataType().ID(), "invalid column type on conversion. expected string")
	col1 := ds.Column(1)
	assert.Equal("Instrument Type", col1.Name(), "invalid column name on conversion")
	assert.Equal(stringType, col1.DataType().ID(), "invalid column type on conversion. expected string")
	col2 := ds.Column(2)
	assert.Equal("Quantity", col2.Name(), "invalid column name on conversion")
	assert.Equal(stringType, col2.DataType().ID(), "invalid column type on conversion. expected string")
	col3 := ds.Column(3)
	assert.Equal("Market Value (Base)", col3.Name(), "invalid column name on conversion")
	assert.Equal(stringType, col3.DataType().ID(), "invalid column type on conversion. expected string")
	col4 := ds.Column(4)
	assert.Equal("Exposure %", col4.Name(), "invalid column name on conversion")
	assert.Equal(stringType, col4.DataType().ID(), "invalid column type on conversion. expected string")
	col5 := ds.Column(5)
	assert.Equal("Maturity Date", col5.Name(), "invalid column name on conversion")
	assert.Equal(dateType, col5.DataType().ID(), "invalid column type on conversion. expected date")
	col6 := ds.Column(6)
	assert.Equal("EU Sanction listed", col6.Name(), "invalid column name on conversion")
	assert.Equal(boolType, col6.DataType().ID(), "invalid column type on conversion. expected bool")
	col7 := ds.Column(7)
	assert.Equal("Active From", col7.Name(), "invalid column name on conversion")
	assert.Equal(timestampType, col7.DataType().ID(), "invalid column type on conversion. expected timestamp")
}

// v2CellString renders a v2 value the way v1 CellValue.ToString renders the same value
func v2CellString(t *testing.T, col *arrow.Column, row int) string {
	t.Helper()
	for _, chunk := range col.Data().Chunks() {
		if row >= chunk.Len() {
			row -= chunk.Len()
			continue
		}
		if chunk.IsNull(row) {
			return ""
		}
		switch a := chunk.(type) {
		case *array.Int32:
			return strconv.FormatInt(int64(a.Value(row)), 10)
		case *array.Int64:
			return strconv.FormatInt(a.Value(row), 10)
		case *array.Float64:
			return strconv.FormatFloat(a.Value(row), 'f', -1, 64)
		case *array.Boolean:
			return strconv.FormatBool(a.Value(row))
		case *array.String:
			return a.Value(row)
		case *array.LargeString:
			return a.Value(row)
		case *array.Timestamp:
			return time.UnixMicro(int64(a.Value(row))).UTC().Format(time.RFC3339)
		case *array.Date32:
			return a.Value(row).ToTime().Format("2006-01-02")
		case *array.Time64:
			return a.Value(row).ToTime(arrow.Microsecond).Format("15:04:05")
		default:
			t.Fatalf("unsupported array type %T", chunk)
		}
	}
	t.Fatalf("row %d is out of range", row)
	return ""
}

// v2Rows renders every cell of ds as text, "" for null
func v2Rows(t *testing.T, ds *types.DataSetv2) [][]string {
	t.Helper()
	rows := make([][]string, ds.NumRows())
	for ri := range rows {
		rows[ri] = make([]string, ds.NumCols())
		for ci := range rows[ri] {
			rows[ri][ci] = v2CellString(t, ds.Column(ci), ri)
		}
	}
	return rows
}

func v2Types(ds *types.DataSetv2) []types.CellDataType {
	got := make([]types.CellDataType, ds.NumCols())
	for i := range got {
		got[i] = FiltrifyType(ds.Schema().Field(i).Type)
	}
	return got
}

type conversionFixture struct {
	name              string
	data              [][]string
	firstLineIsHeader bool
	wantNames         []string
	wantTypes         []types.CellDataType
	wantRows          [][]string
}

var raggedFixtures = []conversionFixture{
	{
		name: "short row in the middle",
		data: [][]string{
			{"ID", "Name", "Date"},
			{"1", "a", "2020-01-13"},
			{"2"},
			{"3", "c", "2020-01-15"},
		},
		firstLineIsHeader: true,
		wantNames:         []string{"ID", "Name", "Date"},
		wantTypes:         []types.CellDataType{types.IntType, types.StringType, types.DateType},
		wantRows: [][]string{
			{"1", "a", "2020-01-13"},
			{"2", "", ""},
			{"3", "c", "2020-01-15"},
		},
	},
	{
		name: "trailer line after typed rows",
		data: [][]string{
			{"Name", "Amount", "Date"},
			{"a", "1", "2020-01-13"},
			{"b", "2", "2020-01-14"},
			{"TOTAL", "3"},
		},
		firstLineIsHeader: true,
		wantNames:         []string{"Name", "Amount", "Date"},
		wantTypes:         []types.CellDataType{types.StringType, types.IntType, types.DateType},
		wantRows: [][]string{
			{"a", "1", "2020-01-13"},
			{"b", "2", "2020-01-14"},
			{"TOTAL", "3", ""},
		},
	},
	{
		name: "empty row",
		data: [][]string{
			{"ID", "Name"},
			{"1", "a"},
			{},
			{"3", "c"},
		},
		firstLineIsHeader: true,
		wantNames:         []string{"ID", "Name"},
		wantTypes:         []types.CellDataType{types.IntType, types.StringType},
		wantRows: [][]string{
			{"1", "a"},
			{"", ""},
			{"3", "c"},
		},
	},
	{
		name: "row longer than the header",
		data: [][]string{
			{"ID", "Name"},
			{"1", "a", "extra", "cells"},
			{"2", "b"},
		},
		firstLineIsHeader: true,
		wantNames:         []string{"ID", "Name"},
		wantTypes:         []types.CellDataType{types.IntType, types.StringType},
		wantRows: [][]string{
			{"1", "a"},
			{"2", "b"},
		},
	},
	{
		name: "short row without header",
		data: [][]string{
			{"1", "a", "2020-01-13"},
			{"2"},
			{"3", "c", "2020-01-15"},
		},
		wantNames: []string{"Column0", "Column1", "Column2"},
		wantTypes: []types.CellDataType{types.IntType, types.StringType, types.DateType},
		wantRows: [][]string{
			{"1", "a", "2020-01-13"},
			{"2", "", ""},
			{"3", "c", "2020-01-15"},
		},
	},
	{
		name: "empty row without header",
		data: [][]string{
			{"1", "a"},
			{},
		},
		wantNames: []string{"Column0", "Column1"},
		wantTypes: []types.CellDataType{types.IntType, types.StringType},
		wantRows: [][]string{
			{"1", "a"},
			{"", ""},
		},
	},
	{
		name: "row longer than the first row without header",
		data: [][]string{
			{"1", "a"},
			{"2", "b", "extra"},
		},
		wantNames: []string{"Column0", "Column1"},
		wantTypes: []types.CellDataType{types.IntType, types.StringType},
		wantRows: [][]string{
			{"1", "a"},
			{"2", "b"},
		},
	},
}

var duplicateHeaderFixture = conversionFixture{
	name: "duplicate header names",
	data: [][]string{
		{"Amount", "Name", "Amount"},
		{"1", "a", "2020-01-13"},
		{"2", "b", "2020-01-14"},
	},
	firstLineIsHeader: true,
	wantNames:         []string{"Amount", "Name", "Amount"},
	wantTypes:         []types.CellDataType{types.IntType, types.StringType, types.DateType},
	wantRows: [][]string{
		{"1", "a", "2020-01-13"},
		{"2", "b", "2020-01-14"},
	},
}

func assertConversion(t *testing.T, tc conversionFixture) {
	t.Helper()
	ds, err := ConvertToTypedDatav2(tc.data, tc.firstLineIsHeader, true, nil, true)
	require.NoError(t, err)

	gotNames := make([]string, ds.NumCols())
	for i := range gotNames {
		gotNames[i] = ds.Schema().Field(i).Name
	}
	assert2.Equal(t, tc.wantNames, gotNames, "column names")
	assert2.Equal(t, tc.wantTypes, v2Types(ds), "column types")
	assert2.Equal(t, tc.wantRows, v2Rows(t, ds), "values")
}

func TestConvertToTypedDatav2RaggedRows(t *testing.T) {
	for _, tc := range raggedFixtures {
		t.Run(tc.name, func(t *testing.T) {
			assertConversion(t, tc)
		})
	}
}

func TestConvertToTypedDatav2DuplicateHeaders(t *testing.T) {
	assertConversion(t, duplicateHeaderFixture)
}

// TestConvertToTypedDatav2MatchesV1 checks that v2 estimates the same type per column and parses the
// same value per cell as v1, column by column index
func TestConvertToTypedDatav2MatchesV1(t *testing.T) {
	cases := map[string][][]string{
		"sampleData":       sampleData,
		"sampleDateTable":  sampleDateTable,
		"sampleDateTable2": sampleDateTable2,
		"mixed types": {
			{"Name", "Quantity", "Price", "Active", "Traded", "Time", "Settled"},
			{"ERIC", "175000", "12.5", "true", "2020-01-01 12:00:00", "12:20:04", "2020-01-15"},
			{"AMZN", "", "", "false", "2020-03-01 12:00:00", "", "2020-03-03"},
			{"T 0", "9000000000", "-3.25", "", "2020-11-22 12:00:00", "16:45:04", ""},
		},
	}
	for _, tc := range raggedFixtures {
		cases[tc.name] = tc.data
	}
	cases[duplicateHeaderFixture.name] = duplicateHeaderFixture.data

	for name, data := range cases {
		for _, firstLineIsHeader := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/header=%t", name, firstLineIsHeader), func(t *testing.T) {
				v1, err := ConvertToTypedData(data, firstLineIsHeader, true, nil, true)
				require.NoError(t, err)
				v2, err := ConvertToTypedDatav2(data, firstLineIsHeader, true, nil, true)
				require.NoError(t, err)
				require.Equal(t, int64(len(v1.Rows)), v2.NumRows(), "row count")

				wantTypes := make([]types.CellDataType, v2.NumCols())
				for i := range wantTypes {
					wantTypes[i] = types.NilType
				}
				wantRows := make([][]string, len(v1.Rows))
				for ri, row := range v1.Rows {
					require.Len(t, row.Columns, int(v2.NumCols()), "column count of row %d", ri)
					wantRows[ri] = make([]string, len(row.Columns))
					for ci, col := range row.Columns {
						wantRows[ri][ci] = col.CellValue.ToString()
						if col.CellValue.DataType != types.NilType {
							wantTypes[ci] = col.CellValue.DataType
						}
					}
				}

				gotTypes := v2Types(v2)
				for ci := range gotTypes {
					// a column v1 leaves without any value has no type of its own in v1
					if wantTypes[ci] == types.NilType {
						gotTypes[ci] = types.NilType
					}
				}
				assert2.Equal(t, wantTypes, gotTypes, "column types")
				assert2.Equal(t, wantRows, v2Rows(t, v2), "values")
			})
		}
	}
}

func TestFiltrifyTypeMatchesEqualTypes(t *testing.T) {
	cases := map[string]struct {
		arrowType arrow.DataType
		want      types.CellDataType
	}{
		"int32":                {&arrow.Int32Type{}, types.IntType},
		"int64":                {&arrow.Int64Type{}, types.LongType},
		"float64":              {&arrow.Float64Type{}, types.DoubleType},
		"bool":                 {&arrow.BooleanType{}, types.BoolType},
		"string":               {&arrow.StringType{}, types.StringType},
		"large string":         {&arrow.LargeStringType{}, types.ObjectType},
		"timestamp":            {&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, types.TimestampType},
		"date32":               {&arrow.Date32Type{}, types.DateType},
		"time64 microseconds":  {&arrow.Time64Type{Unit: arrow.Microsecond}, types.TimeOfDayType},
		"time64 nanoseconds":   {&arrow.Time64Type{Unit: arrow.Nanosecond}, types.NilType},
		"null":                 {&arrow.NullType{}, types.NilType},
		"a type never written": {&arrow.Float32Type{}, types.NilType},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			assert2.Equal(t, tc.want, FiltrifyType(tc.arrowType))
		})
	}

	// every type ArrowType writes reads back as the type it was written for
	for _, ct := range []types.CellDataType{types.IntType, types.LongType, types.DoubleType, types.BoolType, types.StringType,
		types.ObjectType, types.TimestampType, types.DateType, types.TimeOfDayType, types.NilType} {
		assert2.Equal(t, ct, FiltrifyType(ArrowType(ct)), "round trip of %v", ct)
	}
}
