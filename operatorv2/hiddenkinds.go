package operatorv2

import (
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/liminaab/filtrify/types"
)

// A kind column records the type v1 gives each row of a column whose rows v1
// types one by one: a NewColumn IFEL whose branches differ in type (a number on
// some rows, text on others), which an Arrow column has to hold in one type
// (rewriteIfelBranches). It is named kindColumnPrefix + the column's name, holds
// one of the kind labels below per row (null where the row's type is the
// column's own), and is not user data:
//   - an operator never sees it: keepRowKeys and dropRowKeys run the operator
//     without it, and keepRowKeys gives it back afterwards, row for row, while
//     its column is still there. Filter and Sort carry it with their rows;
//     Aggregate and GroupBy, whose rows are new, drop it;
//   - ChangeColumnType reads it, converting each row from the type v1 gave it,
//     and drops it;
//   - Transformv2 drops every kind column before it returns.
const kindColumnPrefix = "reserved_limina_kind:"

// The kind labels: a row v1 holds as a Long, a Double, text, a time (a
// timestamp, a date or a time of day) or a boolean.
const (
	kindLabelLong   = "L"
	kindLabelDouble = "D"
	kindLabelText   = "S"
	kindLabelTime   = "T"
	kindLabelBool   = "B"
)

func kindColumnName(column string) string { return kindColumnPrefix + column }

func isKindColumn(name string) bool { return strings.HasPrefix(name, kindColumnPrefix) }

// hasKindColumns reports whether ds carries a kind column.
func hasKindColumns(ds *types.DataSetv2) bool {
	if ds == nil || ds.Table == nil {
		return false
	}
	for i := range ds.NumCols() {
		if isKindColumn(ds.Column(int(i)).Name()) {
			return true
		}
	}
	return false
}

// WithoutKindColumns returns ds without its kind columns. A ds without any is
// handed back with one more reference. Either way the caller owns the result.
func WithoutKindColumns(ds *types.DataSetv2) *types.DataSetv2 {
	if !hasKindColumns(ds) {
		return ds.Share()
	}
	cols := make([]arrow.Column, 0, ds.NumCols())
	for i := range ds.NumCols() {
		col := ds.Column(int(i))
		if !isKindColumn(col.Name()) {
			cols = append(cols, *col)
		}
	}
	fields := make([]arrow.Field, len(cols))
	for i := range cols {
		fields[i] = cols[i].Field()
	}
	metadata := ds.Schema().Metadata()
	schema := arrow.NewSchema(fields, &metadata)
	return &types.DataSetv2{Table: array.NewTable(schema, cols, ds.NumRows())} // retains each column
}

// rowKinds returns the kind of every row of column in ds, "" where a row has
// none, or nil when the column has no kind column.
func rowKinds(ds *types.DataSetv2, column string) []string {
	idx := columnIndex(ds, kindColumnName(column))
	if idx < 0 {
		return nil
	}
	kinds := make([]string, 0, ds.NumRows())
	for _, chunk := range ds.Column(idx).Data().Chunks() {
		a, ok := chunk.(*array.String)
		for i := range chunk.Len() {
			if !ok || a.IsNull(i) {
				kinds = append(kinds, "")
				continue
			}
			kinds = append(kinds, a.Value(i))
		}
	}
	return kinds
}

// withKindColumnsOf returns out carrying src's kind columns, row for row, for the
// columns out still has under the same name - except those in consumed, and those
// out already carries a kind column for. out and src have the same rows in the
// same order. The caller owns the result.
func withKindColumnsOf(out, src *types.DataSetv2, consumed map[string]bool) (*types.DataSetv2, error) {
	var add []*arrow.Column
	for i := range src.NumCols() {
		col := src.Column(int(i))
		if !isKindColumn(col.Name()) {
			continue
		}
		column := strings.TrimPrefix(col.Name(), kindColumnPrefix)
		if consumed[column] || columnIndex(out, column) < 0 || columnIndex(out, col.Name()) >= 0 {
			continue
		}
		add = append(add, col)
	}
	if len(add) == 0 || out.NumRows() != src.NumRows() {
		return out.Share(), nil
	}
	return out.AddColumns(add...)
}
