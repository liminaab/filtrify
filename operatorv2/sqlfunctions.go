//go:build duckdb_arrow

package operatorv2

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math/big"
	"regexp"
	"sort"
	"strings"
	"sync"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/liminaab/filtrify/types"
)

// SQLFunction is a function written in Go that NewColumn statements can call
// by name, the v2 counterpart of a qlbridge expr.CustomFunc injected with v1's
// filtrify.InjectSQLFunction. It is registered with RegisterSQLFunction and
// runs inside DuckDB, once per row.
//
// A v1 qlbridge function does not carry over as it is - it reads qlbridge
// values - but its body usually does: Fn receives plain Go values instead.
type SQLFunction struct {
	// Args is the type of each argument, which fixes how many the function
	// takes. types.NilType accepts a value of any type - a date and a timestamp
	// column alike, say - and hands it to Fn as it is. A concrete type makes
	// DuckDB convert the argument to it where it can, and reject the statement
	// where it cannot.
	Args []types.CellDataType
	// Result is the type of the value Fn returns. It cannot be
	// types.NilType: DuckDB has to know a column's type before it runs.
	Result types.CellDataType
	// Fn computes the function for one row. Each argument arrives as the Go
	// value of its type:
	//
	//	IntType            int32
	//	LongType           int64
	//	DoubleType         float64
	//	BoolType           bool
	//	StringType         string
	//	TimestampType      time.Time (UTC)
	//	DateType           time.Time (midnight UTC)
	//	TimeOfDayType      time.Time (on 1 January 1970)
	//
	// and a literal in the statement as the type DuckDB gives it - 2 is an
	// int32, 2.5 a float64, 'x' a string. The result has to be the Go value of
	// Result's type, or nil for a null. Returning an error fails the statement;
	// a function that, like most v1 ones, answers "no value" for input it
	// cannot use should return nil instead.
	Fn func(args []any) (any, error)
	// CallOnNull calls Fn when an argument is null, passing nil for it. By
	// default a null argument makes the result null without calling Fn, which
	// is what a v1 function returning "not ok" for a nil value amounts to.
	CallOnNull bool
}

var (
	sqlFunctionsMu sync.RWMutex
	sqlFunctions   = map[string]SQLFunction{}
)

// sqlFunctionNameRe is what a function name can be: a plain identifier, so a
// statement can call it without quoting.
var sqlFunctionNameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// RegisterSQLFunction makes f callable as name(...) from every NewColumn
// statement run after it, in any case (PLUSBUSDAYS and plusbusdays are the
// same function). Registering a name again replaces the function.
//
// It fails for a name this package already gives a meaning to - an lmnqlbridge
// or qlbridge function (see newColumnMacroBodies), or one of DuckDB's own - and
// for a configuration DuckDB rejects, checked here rather than on the first
// statement that uses it.
func RegisterSQLFunction(name string, f SQLFunction) error {
	if !sqlFunctionNameRe.MatchString(name) {
		return fmt.Errorf("invalid function name %q: use letters, digits and underscores", name)
	}
	key := strings.ToLower(name)
	if newColumnFuncs[key] || strings.HasPrefix(key, newColumnFuncPrefix) {
		return fmt.Errorf("cannot register function %q: the name is a built-in function", name)
	}
	if f.Fn == nil {
		return fmt.Errorf("cannot register function %q: Fn is nil", name)
	}
	if f.Result == types.NilType {
		return fmt.Errorf("cannot register function %q: the result type has to be known", name)
	}
	if err := checkSQLFunction(key, f); err != nil {
		return fmt.Errorf("cannot register function %q: %w", name, err)
	}

	sqlFunctionsMu.Lock()
	defer sqlFunctionsMu.Unlock()
	sqlFunctions[key] = f
	return nil
}

// UnregisterSQLFunction removes a function registered with RegisterSQLFunction,
// and reports whether there was one.
func UnregisterSQLFunction(name string) bool {
	sqlFunctionsMu.Lock()
	defer sqlFunctionsMu.Unlock()
	key := strings.ToLower(name)
	_, ok := sqlFunctions[key]
	delete(sqlFunctions, key)
	return ok
}

// registeredSQLFunctions is a snapshot of the registry, in name order.
func registeredSQLFunctions() []namedSQLFunction {
	sqlFunctionsMu.RLock()
	defer sqlFunctionsMu.RUnlock()
	out := make([]namedSQLFunction, 0, len(sqlFunctions))
	for name, f := range sqlFunctions {
		out = append(out, namedSQLFunction{name: name, f: f})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].name < out[j].name })
	return out
}

type namedSQLFunction struct {
	name string
	f    SQLFunction
}

// checkSQLFunction registers f on a scratch DuckDB connection, which is where
// DuckDB reports a name clash with one of its own functions or a type it does
// not accept.
func checkSQLFunction(name string, f SQLFunction) error {
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		return err
	}
	db := sql.OpenDB(connector) // closing db closes the connector
	defer db.Close()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()

	var existing int
	if err := conn.QueryRowContext(ctx,
		`SELECT count(*) FROM duckdb_functions() WHERE lower(function_name) = ?`, name).Scan(&existing); err != nil {
		return err
	}
	if existing > 0 {
		return errors.New("DuckDB already has a function of that name")
	}
	return registerSQLFunction(conn, name, f)
}

// registerSQLFunction registers f with DuckDB on conn.
func registerSQLFunction(conn *sql.Conn, name string, f SQLFunction) error {
	udf, err := newDuckScalarUDF(f)
	if err != nil {
		return err
	}
	return duckdb.RegisterScalarUDF(conn, name, udf)
}

// registerSQLFunctions registers every function in the registry on conn.
func registerSQLFunctions(conn *sql.Conn) error {
	for _, nf := range registeredSQLFunctions() {
		if err := registerSQLFunction(conn, nf.name, nf.f); err != nil {
			return fmt.Errorf("could not register function %q: %w", nf.name, err)
		}
	}
	return nil
}

// duckScalarUDF adapts an SQLFunction to duckdb-go's ScalarFunc.
type duckScalarUDF struct {
	config duckdb.ScalarFuncConfig
	fn     func(args []any) (any, error)
}

func newDuckScalarUDF(f SQLFunction) (*duckScalarUDF, error) {
	inputs := make([]duckdb.TypeInfo, len(f.Args))
	for i, t := range f.Args {
		info, err := duckTypeInfo(t)
		if err != nil {
			return nil, fmt.Errorf("argument %d: %w", i+1, err)
		}
		inputs[i] = info
	}
	result, err := duckTypeInfo(f.Result)
	if err != nil {
		return nil, fmt.Errorf("result: %w", err)
	}
	return &duckScalarUDF{
		config: duckdb.ScalarFuncConfig{
			InputTypeInfos:      inputs,
			ResultTypeInfo:      result,
			SpecialNullHandling: f.CallOnNull,
			// A registered function may read outside state - a calendar, a
			// clock - so DuckDB must not fold a call over literals into a
			// constant ahead of time.
			Volatile: true,
		},
		fn: f.Fn,
	}, nil
}

func (u *duckScalarUDF) Config() duckdb.ScalarFuncConfig { return u.config }

func (u *duckScalarUDF) Executor() duckdb.ScalarFuncExecutor {
	return duckdb.ScalarFuncExecutor{RowExecutor: func(values []driver.Value) (any, error) {
		args := make([]any, len(values))
		for i, v := range values {
			args[i] = plainDuckValue(v)
		}
		return u.fn(args)
	}}
}

// duckTypeInfo is the DuckDB type a column of t is stored as - the same one
// the conversion package gives it in Arrow - or ANY for types.NilType.
func duckTypeInfo(t types.CellDataType) (duckdb.TypeInfo, error) {
	switch t {
	case types.NilType:
		return duckdb.NewTypeInfo(duckdb.TYPE_ANY)
	case types.IntType:
		return duckdb.NewTypeInfo(duckdb.TYPE_INTEGER)
	case types.LongType:
		return duckdb.NewTypeInfo(duckdb.TYPE_BIGINT)
	case types.DoubleType:
		return duckdb.NewTypeInfo(duckdb.TYPE_DOUBLE)
	case types.BoolType:
		return duckdb.NewTypeInfo(duckdb.TYPE_BOOLEAN)
	case types.StringType, types.ObjectType:
		return duckdb.NewTypeInfo(duckdb.TYPE_VARCHAR)
	case types.TimestampType:
		return duckdb.NewTypeInfo(duckdb.TYPE_TIMESTAMP_TZ)
	case types.DateType:
		return duckdb.NewTypeInfo(duckdb.TYPE_DATE)
	case types.TimeOfDayType:
		return duckdb.NewTypeInfo(duckdb.TYPE_TIME)
	}
	return nil, fmt.Errorf("unsupported type %s", t)
}

// plainDuckValue turns the Go value duckdb-go hands a function for a DuckDB
// type this package does not store into the one SQLFunction documents: a
// decimal literal such as 2.7 arrives as a duckdb.Decimal, a HUGEINT as a
// *big.Int, the narrower integers as their own Go types. Everything else is
// passed through.
func plainDuckValue(v driver.Value) any {
	switch x := v.(type) {
	case duckdb.Decimal:
		return x.Float64()
	case *big.Int:
		if x.IsInt64() {
			return x.Int64()
		}
		f, _ := new(big.Float).SetInt(x).Float64()
		return f
	case int8:
		return int32(x)
	case int16:
		return int32(x)
	case uint8:
		return int32(x)
	case uint16:
		return int32(x)
	case uint32:
		return int64(x)
	case uint64:
		return int64(x)
	case float32:
		return float64(x)
	}
	return v
}
