//go:build duckdb_arrow

package operatorv2

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/civil"
	"github.com/araddon/dateparse"
	"github.com/araddon/qlbridge/expr"
	"github.com/araddon/qlbridge/value"
	"github.com/liminaab/filtrify/lmnqlbridge"
	"github.com/liminaab/filtrify/types"
)

// These tests cover RegisterSQLFunction with the one function the services
// inject today: PLUSBUSDAYS(date, days, calendar), which adds business days
// using a calendar looked up by id or by name (see
// monorepo/services/importmanager/customFunctions/plusBusDays.go).
//
// The function is written twice over the same fake calendar - once as the v1
// qlbridge function the services register with filtrify.InjectSQLFunction, as
// close to theirs as the fake allows, and once as the v2 SQLFunction that
// replaces it - and the same NewColumn statements are run through both, so the
// v2 port is held to the v1 one.

// weekendCalendar is a calendar whose only non-business days are weekends,
// standing in for the services' calendar.CalendarManager.
type weekendCalendar struct{}

func (weekendCalendar) following(t time.Time, n int) time.Time {
	for n > 0 {
		t = t.AddDate(0, 0, 1)
		if t.Weekday() != time.Saturday && t.Weekday() != time.Sunday {
			n--
		}
	}
	return t
}

func (weekendCalendar) previous(t time.Time, n int) time.Time {
	for n > 0 {
		t = t.AddDate(0, 0, -1)
		if t.Weekday() != time.Saturday && t.Weekday() != time.Sunday {
			n--
		}
	}
	return t
}

// getCalendar finds a calendar by id, then by name, as the services do.
func getCalendar(ref string) (*weekendCalendar, error) {
	switch ref {
	case "WEEKEND", "Weekends only":
		return &weekendCalendar{}, nil
	}
	return nil, fmt.Errorf("calendar %q not found", ref)
}

func addBusinessDays(start time.Time, days int, calendarRef string) (time.Time, bool) {
	cal, err := getCalendar(calendarRef)
	if err != nil {
		return time.Time{}, false
	}
	if days < 0 {
		return cal.previous(start, -days), true
	}
	return cal.following(start, days), true
}

// plusBusDaysV1 is the services' qlbridge function over the fake calendar.
type plusBusDaysV1 struct{}

func (m *plusBusDaysV1) Validate(n *expr.FuncNode) (expr.EvaluatorFunc, error) {
	if len(n.Args) != 3 {
		return nil, fmt.Errorf("expected 3 arg for PlusBusDays(arg) but got %s", n)
	}
	return func(ctx expr.EvalContext, args []value.Value) (value.Value, bool) {
		dateTimePart, dayCountPart, calendarPart := args[0], args[1], args[2]
		if !dayCountPart.Type().IsNumeric() {
			return value.NewTimeValue(time.Time{}), false
		}
		var parsed *time.Time
		switch dateTimePart.Type() {
		case value.StringType:
			t, err := dateparse.ParseAny(dateTimePart.ToString())
			if err != nil {
				return value.NewTimeValue(time.Time{}), false
			}
			parsed = &t
		case value.TimeType:
			t := dateTimePart.Value().(time.Time)
			parsed = &t
		case value.DateType:
			t := dateTimePart.Value().(civil.Date).In(time.UTC)
			parsed = &t
		default:
			return value.NewTimeValue(time.Time{}), false
		}
		days := int(dayCountPart.(value.NumericValue).Int())
		added, ok := addBusinessDays(*parsed, days, calendarPart.ToString())
		if !ok {
			return value.NewTimeValue(time.Time{}), false
		}
		return value.NewTimeValue(added), true
	}, nil
}

func (m *plusBusDaysV1) Type() value.ValueType { return value.TimeType }

// plusBusDaysV2 is the same function for v2: plain Go values in, a time.Time
// (or nil for no value) out. This is the shape the services' port takes.
var plusBusDaysV2 = SQLFunction{
	// the date can be a date or a timestamp column, or text; the day count
	// any number; so both are taken as they come
	Args:   []types.CellDataType{types.NilType, types.NilType, types.StringType},
	Result: types.TimestampType,
	Fn: func(args []any) (any, error) {
		var start time.Time
		switch v := args[0].(type) {
		case time.Time:
			start = v
		case string:
			t, err := dateparse.ParseAny(v)
			if err != nil {
				return nil, nil
			}
			start = t
		default:
			return nil, nil
		}
		var days int
		switch v := args[1].(type) {
		case int32:
			days = int(v)
		case int64:
			days = int(v)
		case float64:
			days = int(v)
		default:
			return nil, nil
		}
		added, ok := addBusinessDays(start, days, args[2].(string))
		if !ok {
			return nil, nil
		}
		return added, nil
	},
}

var registerPlusBusDays sync.Once

func withPlusBusDays(t *testing.T) {
	t.Helper()
	registerPlusBusDays.Do(func() {
		lmnqlbridge.InjectFunction("plusbusdays", &plusBusDaysV1{})
	})
	if err := RegisterSQLFunction("plusbusdays", plusBusDaysV2); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { UnregisterSQLFunction("plusbusdays") })
}

// plusBusDaysData starts on a Friday so every count crosses a weekend.
var plusBusDaysData = [][]string{
	{"name", "ts", "days", "cal", "text"},
	{"a", "2021-01-08T10:00:00Z", "2", "WEEKEND", "2021-01-08"},
	{"b", "2021-01-09T12:30:00Z", "-3", "Weekends only", "x"},
	{"c", "", "1", "NOPE", ""},
	{"d", "2021-01-11T00:00:00Z", "0", "", "2021-01-15"},
}

func TestPlusBusDaysMatchesV1(t *testing.T) {
	withPlusBusDays(t)
	for _, statement := range []string{
		"PLUSBUSDAYS(`ts`, 2, 'WEEKEND') AS `c`",
		"PLUSBUSDAYS(`ts`, -2, 'WEEKEND') AS `c`",
		"PLUSBUSDAYS(`ts`, 0, 'WEEKEND') AS `c`",
		"PLUSBUSDAYS(`ts`, 2, 'Weekends only') AS `c`",
		"PLUSBUSDAYS(`ts`, 2, 'NOPE') AS `c`",
		"PLUSBUSDAYS(`ts`, `days`, 'WEEKEND') AS `c`",
		"PLUSBUSDAYS(`ts`, 2, `cal`) AS `c`",
		"PLUSBUSDAYS(`ts`, 2.7, 'WEEKEND') AS `c`",
		"PLUSBUSDAYS(`text`, 1, 'WEEKEND') AS `c`",
		"plusbusdays(`ts`, 1, 'WEEKEND') AS `c`",
		"IFEL(`days` > 0, PLUSBUSDAYS(`ts`, `days`, 'WEEKEND'), `ts`) AS `c`",
	} {
		t.Run(statement, func(t *testing.T) {
			assertSameNewColumnRows(t, plusBusDaysData, statement)
			assertSameNewColumnTypes(t, plusBusDaysData, statement)
		})
	}
}

// TestPlusBusDaysOverADateColumn covers the date-typed argument, which only a
// ChangeColumnType step produces.
func TestPlusBusDaysOverADateColumn(t *testing.T) {
	withPlusBusDays(t)
	_, ds := filterTestDatasets(t, [][]string{{"day"}, {"2021-01-08T00:00:00Z"}, {""}})
	defer ds.Release()
	out, err := (&NewColumnOperatorv2{}).Transform(ds, mustConfig(t, &NewColumnConfiguration{
		Statement: "PLUSBUSDAYS(`day`, 1, 'WEEKEND') AS `c`",
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	if got, _ := cellText(out.GetColumn("c"), 0); got != "2021-01-11T00:00:00Z" {
		t.Errorf("got %q", got)
	}
	if _, isNull := cellText(out.GetColumn("c"), 1); !isNull {
		t.Error("a null date should give a null")
	}
}

func TestRegisterSQLFunctionRejects(t *testing.T) {
	ok := SQLFunction{Args: []types.CellDataType{types.LongType}, Result: types.LongType,
		Fn: func(args []any) (any, error) { return args[0], nil }}
	for name, tc := range map[string]struct {
		name string
		f    SQLFunction
	}{
		"an lmnqlbridge name":    {"concat", ok},
		"a qlbridge builtin":     {"TOLOWER", ok},
		"the macro prefix":       {"lmnfn_x", ok},
		"a DuckDB function":      {"upper", ok},
		"a name that is not one": {"a-b", ok},
		"no function":            {"f1", SQLFunction{Result: types.LongType}},
		"no result type":         {"f2", SQLFunction{Fn: ok.Fn, Result: types.NilType}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := RegisterSQLFunction(tc.name, tc.f); err == nil {
				UnregisterSQLFunction(tc.name)
				t.Errorf("registering %q was accepted", tc.name)
			}
		})
	}
}

func TestSQLFunctionBehaviour(t *testing.T) {
	data := [][]string{{"n", "s"}, {"1", "a"}, {"", "b"}, {"3", ""}}
	run := func(t *testing.T, statement string) ([]string, error) {
		t.Helper()
		ds := duckTestDataset(t, data)
		defer ds.Release()
		out, err := (&NewColumnOperatorv2{}).Transform(ds, mustConfig(t, &NewColumnConfiguration{Statement: statement}), nil)
		if err != nil {
			return nil, err
		}
		defer out.Release()
		got := make([]string, out.NumRows())
		for r := range got {
			text, isNull := cellText(out.GetColumn("c"), r)
			if isNull {
				text = "<null>"
			}
			got[r] = text
		}
		return got, nil
	}
	register := func(t *testing.T, name string, f SQLFunction) {
		t.Helper()
		if err := RegisterSQLFunction(name, f); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { UnregisterSQLFunction(name) })
	}

	t.Run("a null argument gives a null without calling Fn", func(t *testing.T) {
		calls := 0
		var mu sync.Mutex
		register(t, "twice", SQLFunction{Args: []types.CellDataType{types.LongType}, Result: types.LongType,
			Fn: func(args []any) (any, error) {
				mu.Lock()
				calls++
				mu.Unlock()
				return args[0].(int64) * 2, nil
			}})
		got, err := run(t, "TWICE(`n`) AS `c`")
		if err != nil {
			t.Fatal(err)
		}
		if strings.Join(got, ",") != "2,<null>,6" || calls != 2 {
			t.Errorf("got %v after %d calls", got, calls)
		}
	})

	t.Run("CallOnNull passes the null", func(t *testing.T) {
		register(t, "orzero", SQLFunction{Args: []types.CellDataType{types.LongType}, Result: types.LongType, CallOnNull: true,
			Fn: func(args []any) (any, error) {
				if args[0] == nil {
					return int64(0), nil
				}
				return args[0], nil
			}})
		got, err := run(t, "ORZERO(`n`) AS `c`")
		if err != nil {
			t.Fatal(err)
		}
		if strings.Join(got, ",") != "1,0,3" {
			t.Errorf("got %v", got)
		}
	})

	t.Run("a nil result is a null", func(t *testing.T) {
		register(t, "onlya", SQLFunction{Args: []types.CellDataType{types.StringType}, Result: types.StringType,
			Fn: func(args []any) (any, error) {
				if args[0] == "a" {
					return "yes", nil
				}
				return nil, nil
			}})
		got, err := run(t, "ONLYA(`s`) AS `c`")
		if err != nil {
			t.Fatal(err)
		}
		if strings.Join(got, ",") != "yes,<null>,<null>" {
			t.Errorf("got %v", got)
		}
	})

	t.Run("an error fails the statement", func(t *testing.T) {
		register(t, "boom", SQLFunction{Args: []types.CellDataType{types.LongType}, Result: types.LongType,
			Fn: func(args []any) (any, error) { return nil, errors.New("boom") }})
		if _, err := run(t, "BOOM(`n`) AS `c`"); err == nil || !strings.Contains(err.Error(), "boom") {
			t.Errorf("want the function's error, got %v", err)
		}
	})

	t.Run("the wrong number of arguments is an error", func(t *testing.T) {
		register(t, "one", SQLFunction{Args: []types.CellDataType{types.LongType}, Result: types.LongType,
			Fn: func(args []any) (any, error) { return args[0], nil }})
		if _, err := run(t, "ONE(`n`, 2) AS `c`"); err == nil {
			t.Error("want an error")
		}
	})

	t.Run("an unregistered function is unknown", func(t *testing.T) {
		register(t, "gone", SQLFunction{Args: []types.CellDataType{types.LongType}, Result: types.LongType,
			Fn: func(args []any) (any, error) { return args[0], nil }})
		UnregisterSQLFunction("gone")
		if _, err := run(t, "GONE(`n`) AS `c`"); err == nil {
			t.Error("want an error")
		}
	})

	t.Run("re-registering replaces the function", func(t *testing.T) {
		register(t, "which", SQLFunction{Args: []types.CellDataType{types.LongType}, Result: types.StringType,
			Fn: func(args []any) (any, error) { return "first", nil }})
		register(t, "which", SQLFunction{Args: []types.CellDataType{types.LongType}, Result: types.StringType,
			Fn: func(args []any) (any, error) { return "second", nil }})
		got, err := run(t, "WHICH(`n`) AS `c`")
		if err != nil {
			t.Fatal(err)
		}
		if got[0] != "second" {
			t.Errorf("got %v", got)
		}
	})
}

// TestSQLFunctionConcurrent runs statements calling a registered function from
// many goroutines, while another keeps registering functions.
func TestSQLFunctionConcurrent(t *testing.T) {
	withPlusBusDays(t)
	var wg sync.WaitGroup
	// room for every send, so a failing goroutine never blocks on it
	errs := make(chan error, 8*5+20)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				ds := duckTestDataset(t, plusBusDaysData)
				out, err := (&NewColumnOperatorv2{}).Transform(ds, mustConfig(t, &NewColumnConfiguration{
					Statement: "PLUSBUSDAYS(`ts`, 2, 'WEEKEND') AS `c`",
				}), nil)
				ds.Release()
				if err != nil {
					errs <- err
					return
				}
				if got, _ := cellText(out.GetColumn("c"), 0); got != "2021-01-12T10:00:00Z" {
					errs <- fmt.Errorf("got %q", got)
				}
				out.Release()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			name := fmt.Sprintf("tmpfn%d", i)
			if err := RegisterSQLFunction(name, SQLFunction{Args: []types.CellDataType{types.LongType}, Result: types.LongType,
				Fn: func(args []any) (any, error) { return args[0], nil }}); err != nil {
				errs <- err
				return
			}
			UnregisterSQLFunction(name)
		}
	}()
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
