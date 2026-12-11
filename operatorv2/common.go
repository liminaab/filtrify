package operatorv2

import (
	"fmt"
	"strings"
	"sync"
	"time"
	"unsafe"

	"math/rand"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/araddon/qlbridge/expr/builtins"
	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/lmnqlbridge"
	"github.com/liminaab/filtrify/types"
)

const letterBytes = "abcdefghijklmnopqrstuvwxyz123456789"
const (
	letterIdxBits = 6                    // 6 bits to represent a letter index
	letterIdxMask = 1<<letterIdxBits - 1 // All 1-bits, as many as letterIdxBits
	letterIdxMax  = 63 / letterIdxBits   // # of letter indices fitting in 63 bits
)

// src is shared process-wide. math/rand.Source is NOT safe for concurrent use,
// so every read must hold srcMu — otherwise concurrent callers (the REST and
// gRPC transform endpoints run on separate goroutines) race on its internal
// state and can produce identical/correlated "random" names.
var (
	srcMu sync.Mutex
	src   = rand.NewSource(time.Now().UnixNano())
)

const defaultTableName string = "ext"

func init() {
	builtins.LoadAllBuiltins()
	lmnqlbridge.LoadLiminaOperators()
}

func ParseTime(s string) (time.Time, error) {
	t, err := time.Parse("15:04:05.999999999", s)
	if err == nil {
		return t, nil
	}
	t, err = time.Parse("15:04:05", s)
	if err == nil {
		return t, nil
	}
	t, err = time.Parse("15:04", s)
	if err == nil {
		return t, nil
	}
	return time.Time{}, err
}

func extractHeadersAndTypeMap(dataset *types.DataSetv2) ([]string, map[string]types.CellDataType) {
	if dataset.NumRows() == 0 {
		return []string{}, make(map[string]types.CellDataType)
	}
	columnTypeMap := make(map[string]types.CellDataType)
	columnLength := dataset.NumCols()
	cols := make([]string, columnLength)
	for i := range columnLength {
		theCol := dataset.Column(int(i))
		cols[i] = theCol.Name()
		columnTypeMap[cols[i]] = conversion.FiltrifyType(theCol.DataType())
	}

	return cols, columnTypeMap
}

// sourceValue reads slot i of arr as the native Go type the conversionFuncs
// expect. GetOneForMarshal is not usable here - it renders temporal values as
// JSON strings, while the conversionFuncs assert on time.Time.
func sourceValue(arr arrow.Array, i int) (interface{}, error) {
	switch a := arr.(type) {
	case *array.Int32:
		return a.Value(i), nil
	case *array.Int64:
		return a.Value(i), nil
	case *array.Float64:
		return a.Value(i), nil
	case *array.Boolean:
		return a.Value(i), nil
	case *array.String:
		return a.Value(i), nil
	case *array.LargeString:
		return a.Value(i), nil
	case *array.Timestamp:
		unit := a.DataType().(*arrow.TimestampType).Unit
		return a.Value(i).ToTime(unit), nil
	case *array.Date32:
		return a.Value(i).ToTime(), nil
	case *array.Time64:
		unit := a.DataType().(*arrow.Time64Type).Unit
		return a.Value(i).ToTime(unit), nil
	default:
		return nil, fmt.Errorf("unsupported source array %T", arr)
	}
}

func RandStringBytesMaskImprSrcUnsafe(n int) string {
	b := make([]byte, n)
	// math/rand.Source is not concurrency-safe; serialise access to the shared src.
	srcMu.Lock()
	defer srcMu.Unlock()
	// A src.Int63() generates 63 random bits, enough for letterIdxMax characters!
	for i, cache, remain := n-1, src.Int63(), letterIdxMax; i >= 0; {
		if remain == 0 {
			cache, remain = src.Int63(), letterIdxMax
		}
		if idx := int(cache & letterIdxMask); idx < len(letterBytes) {
			b[i] = letterBytes[idx]
			i--
		}
		cache >>= letterIdxBits
		remain--
	}

	return *(*string)(unsafe.Pointer(&b))
}

func buildColumnNotExistsError(column string) error {
	return fmt.Errorf("attempted to operate on column “%s” but no such column available", column)
}

// schemaHeadersAndTypeMap reads the dataset's columns and their types.
//
// It is extractHeadersAndTypeMap except for an empty table: that one returns no
// headers at all when there are no rows, which would leave an operator building
// `SELECT , <statement> FROM ext` - a syntax error rather than an empty result.
// The column names and types live in the schema and are just as available with
// zero rows, so they are read from there.
//
// Transformv2 returns an empty dataset before reaching any operator, so the
// difference only matters to a caller invoking an operator directly.
//
// The row key column is not one of the dataset's columns as far as a
// configuration is concerned, so it is left out.
func schemaHeadersAndTypeMap(dataset *types.DataSetv2) ([]string, map[string]types.CellDataType) {
	cols := make([]string, 0, dataset.NumCols())
	columnTypeMap := make(map[string]types.CellDataType, dataset.NumCols())
	for i := range dataset.NumCols() {
		col := dataset.Column(int(i))
		if col.Name() == types.RowKeyColumnName {
			continue
		}
		cols = append(cols, col.Name())
		columnTypeMap[col.Name()] = conversion.FiltrifyType(col.DataType())
	}
	return cols, columnTypeMap
}

// quotedColumnList renders names as a DuckDB select list.
func quotedColumnList(names []string) string {
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = quoteDuckIdentifier(n)
	}
	return strings.Join(quoted, ",")
}

// flatColumn gives random access to a chunked column by absolute row index.
// A table built by one of the operators normally holds a single chunk, but
// nothing guarantees that, so every read goes through here.
type flatColumn struct {
	chunks []arrow.Array
	starts []int64
}

func newFlatColumn(col *arrow.Column) *flatColumn {
	chunks := col.Data().Chunks()
	starts := make([]int64, len(chunks))
	var offset int64
	for i, c := range chunks {
		starts[i] = offset
		offset += int64(c.Len())
	}
	return &flatColumn{chunks: chunks, starts: starts}
}

func (f *flatColumn) at(row int64) (arrow.Array, int, bool) {
	for i := len(f.chunks) - 1; i >= 0; i-- {
		if row < f.starts[i] {
			continue
		}
		idx := int(row - f.starts[i])
		if idx >= f.chunks[i].Len() {
			return nil, 0, false
		}
		return f.chunks[i], idx, true
	}
	return nil, 0, false
}

// quoteDuckIdentifier quotes name as a DuckDB identifier.
func quoteDuckIdentifier(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

// rebuildColumns returns a new dataset with dataset's columns in their order,
// each one kept or dropped and named as column says, sharing the column data
// rather than copying it. dataset itself is left as it is, and the result is
// the caller's to release.
func rebuildColumns(dataset *types.DataSetv2, column func(name string) (newName string, keep bool)) *types.DataSetv2 {
	cols := make([]arrow.Column, 0, dataset.NumCols())
	// NewTable takes its own references, so ours go back once it has them
	defer func() {
		for i := range cols {
			cols[i].Release()
		}
	}()

	fields := make([]arrow.Field, 0, dataset.NumCols())
	for i := range dataset.NumCols() {
		col := dataset.Column(int(i))
		newName, keep := column(col.Name())
		if !keep {
			continue
		}
		field := col.Field()
		field.Name = newName
		// NewColumn retains the chunked data
		cols = append(cols, *arrow.NewColumn(field, col.Data()))
		fields = append(fields, field)
	}

	metadata := dataset.Schema().Metadata()
	schema := arrow.NewSchema(fields, &metadata)
	return &types.DataSetv2{Table: array.NewTable(schema, cols, dataset.NumRows())}
}
