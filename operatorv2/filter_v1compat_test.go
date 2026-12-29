//go:build duckdb_arrow

package operatorv2

import "testing"

// These tests hold the v2 filter to v1 on date and time values: values that are
// not ISO, empty or unreadable values on a time column, a time of day against a
// date column, and values with a UTC offset. v1 is the reference
// (assertSameFilterOutput): same rows in the same order, or an error where v1
// fails too. Negated lists and Double equality are v2's corrections, pinned by
// TestFilterCorrectedFromV1.

// fcFilterTimeData has a timestamp column with times of day other than midnight
// and a day column that filterTestDatasets turns into a date column.
var fcFilterTimeData = [][]string{
	{"name", "ccy", "val", "day", "ts"},
	{"a", "SEK", "1.1234567", "2021-01-02T00:00:00Z", "2021-02-03T09:00:00Z"},
	{"b", "EUR", "1.1234568", "2021-02-03T00:00:00Z", "2021-02-03T10:00:00Z"},
	{"c", "USD", "2", "2021-02-04T00:00:00Z", "2021-02-03T10:30:00Z"},
	{"d", "SEK", "3", "2021-03-04T00:00:00Z", "2021-02-03T11:00:00Z"},
	{"", "", "", "", ""},
	{"e", "NOK", "4", "2021-04-05T00:00:00Z", "2021-02-04T12:00:00Z"},
}

func TestFilterV1CompatNonISODates(t *testing.T) {
	for name, fc := range map[string]*FilterCriteria{
		"date = dd.MM.yyyy":         criteria("day", "=", "03.02.2021"),
		"date > dd.MM.yyyy":         criteria("day", ">", "03.02.2021"),
		"date = MM/dd/yyyy":         criteria("day", "=", "02/04/2021"),
		"date = yyyyMMdd":           criteria("day", "=", "20210204"),
		"timestamp >= dd.MM.yyyy":   criteria("ts", ">=", "03.02.2021"),
		"timestamp < yyyyMMdd":      criteria("ts", "<", "20210204"),
		"timestamp = MM/dd/yyyy":    criteria("ts", "=", "02/03/2021"),
		"date list of dd.MM.yyyy":   criteria("day", "=", "(03.02.2021, 04.02.2021)"),
		"timestamp != dd.MM.yyyy":   criteria("ts", "!=", "03.02.2021"),
		"date <= dd.MM.yyyy in AND": {NestedCriterias: []*FilterCriteria{criteria("day", "<=", "03.02.2021"), criteria("name", "!=", "a")}, ChainWith: []string{"AND"}},
	} {
		t.Run(name, func(t *testing.T) {
			assertSameFilterOutput(t, fcFilterTimeData, fc)
		})
	}
}

func TestFilterV1CompatEmptyOrUnreadableValueOnTimeColumns(t *testing.T) {
	for name, fc := range map[string]*FilterCriteria{
		"timestamp = ''":          criteria("ts", "=", ""),
		"timestamp != ''":         criteria("ts", "!=", ""),
		"date = ''":               criteria("day", "=", ""),
		"date != ''":              criteria("day", "!=", ""),
		"timestamp > unreadable":  criteria("ts", ">", "garbage"),
		"timestamp != unreadable": criteria("ts", "!=", "garbage"),
		"date < unreadable":       criteria("day", "<", "garbage"),
		"date != unreadable":      criteria("day", "!=", "garbage"),
	} {
		t.Run(name, func(t *testing.T) {
			assertSameFilterOutput(t, fcFilterTimeData, fc)
		})
	}
}

func TestFilterV1CompatTimeValuesOnDates(t *testing.T) {
	for name, fc := range map[string]*FilterCriteria{
		"date = a time of day":  criteria("day", "=", "2021-02-03 10:00:00"),
		"date >= a time of day": criteria("day", ">=", "2021-02-03 10:00:00"),
		"date < a time of day":  criteria("day", "<", "2021-02-03 10:00:00"),
	} {
		t.Run(name, func(t *testing.T) {
			assertSameFilterOutput(t, fcFilterTimeData, fc)
		})
	}
}

func TestFilterV1CompatUTCOffsets(t *testing.T) {
	for name, fc := range map[string]*FilterCriteria{
		"timestamp >= +02:00":   criteria("ts", ">=", "2021-02-03T12:00:00+02:00"),
		"timestamp = +01:00":    criteria("ts", "=", "2021-02-03T11:00:00+01:00"),
		"timestamp < -05:00":    criteria("ts", "<", "2021-02-03T05:00:00-05:00"),
		"timestamp >= with Z":   criteria("ts", ">=", "2021-02-03T10:00:00Z"),
		"date >= +02:00 offset": criteria("day", ">=", "2021-02-04T01:00:00+02:00"),
	} {
		t.Run(name, func(t *testing.T) {
			assertSameFilterOutput(t, fcFilterTimeData, fc)
		})
	}
}
