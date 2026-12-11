package types

import (
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// RowKeyColumnName is the column a DataSetv2 keeps its row keys in - the v2
// counterpart of v1's DataRow.Key, and the same name v1 uses for the hidden
// column it carries the key through a query in.
//
// The key column is not user data. It is a nullable string column, kept as the
// table's last column, that every built-in operator treats as invisible: it
// cannot be filtered, sorted, grouped, renamed, removed or referenced in a
// statement, it is left out of the JSON operator's objects and of a lookup's
// right-hand side, and no operator lets a user column take its name. It moves
// with its row: an operator whose output rows each come from exactly one input
// row (everything but Aggregate, GroupBy and NewColumn with a GroupBy, which
// v1 leaves without keys) keeps each row's key, Lookup and MappedValue the left
// row's.
//
// Since it is an ordinary column, SerializeToParquet writes it like any other
// and NewDataSetFromParquet reads it back as the key column.
const RowKeyColumnName = "reserved_limina_row_key"

// rowKeyIndex returns the position of the key column, or -1 if t has none.
func (t *DataSetv2) rowKeyIndex() int {
	for i := range t.NumCols() {
		if t.Column(int(i)).Name() == RowKeyColumnName {
			return int(i)
		}
	}
	return -1
}

// HasRowKeys reports whether t carries row keys.
func (t *DataSetv2) HasRowKeys() bool {
	return t.rowKeyIndex() >= 0
}

// RowKeys returns every row's key in row order, nil for a row without one. It
// returns nil if t carries no row keys at all.
func (t *DataSetv2) RowKeys() []*string {
	idx := t.rowKeyIndex()
	if idx < 0 {
		return nil
	}
	keys := make([]*string, 0, t.NumRows())
	for _, chunk := range t.Column(idx).Data().Chunks() {
		switch a := chunk.(type) {
		case *array.String:
			for i := range a.Len() {
				keys = append(keys, keyAt(a, i, a.Value))
			}
		case *array.LargeString:
			for i := range a.Len() {
				keys = append(keys, keyAt(a, i, a.Value))
			}
		default:
			// WithRowKeys only ever writes strings; anything else under this name
			// was not written as keys, so there is no key to read from it
			for range a.Len() {
				keys = append(keys, nil)
			}
		}
	}
	return keys
}

func keyAt(a arrow.Array, i int, value func(int) string) *string {
	if a.IsNull(i) {
		return nil
	}
	v := value(i)
	return &v
}

// WithRowKeys returns a new DataSetv2 holding t's columns and keys as its row
// keys, one per row, nil for a row without a key. Keys t already carries are
// replaced. As with [DataSetv2.AddColumns], the receiver is left untouched and
// the caller owns the result.
func (t *DataSetv2) WithRowKeys(keys []*string) (*DataSetv2, error) {
	if int64(len(keys)) != t.NumRows() {
		return nil, fmt.Errorf("got %d row keys for %d rows", len(keys), t.NumRows())
	}

	b := array.NewStringBuilder(Allocator)
	defer b.Release()
	b.Reserve(len(keys))
	for _, k := range keys {
		if k == nil {
			b.AppendNull()
			continue
		}
		b.Append(*k)
	}
	arr := b.NewArray()
	defer arr.Release()

	chunked := arrow.NewChunked(arrow.BinaryTypes.String, []arrow.Array{arr}) // retains arr
	defer chunked.Release()
	field := arrow.Field{Name: RowKeyColumnName, Type: arrow.BinaryTypes.String, Nullable: true}
	col := arrow.NewColumn(field, chunked) // retains chunked
	defer col.Release()

	return t.withRowKeyColumn(col), nil
}

// WithoutRowKeys returns t without its key column: the user data alone. A t
// with no row keys is handed back with one more reference. Either way the
// caller owns the result.
func (t *DataSetv2) WithoutRowKeys() *DataSetv2 {
	if !t.HasRowKeys() {
		return t.Share()
	}
	return t.withRowKeyColumn(nil)
}

// WithRowKeysOf returns t carrying src's row keys, row for row - for an
// operator that worked on src without its keys and produced the same rows in
// the same order. If src carries no keys the result carries none either. It
// errors if the two do not have the same number of rows. The caller owns the
// result.
func (t *DataSetv2) WithRowKeysOf(src *DataSetv2) (*DataSetv2, error) {
	idx := src.rowKeyIndex()
	if idx < 0 {
		return t.WithoutRowKeys(), nil
	}
	if src.NumRows() != t.NumRows() {
		return nil, fmt.Errorf("cannot carry row keys over: %d rows became %d", src.NumRows(), t.NumRows())
	}
	return t.withRowKeyColumn(src.Column(idx)), nil
}

// withRowKeyColumn returns t's columns other than its key column, followed by
// keys when it is not nil, sharing the column data.
func (t *DataSetv2) withRowKeyColumn(keys *arrow.Column) *DataSetv2 {
	cols := make([]arrow.Column, 0, t.NumCols()+1)
	// NewTable takes its own references, so ours go back once it has them
	defer func() {
		for i := range cols {
			cols[i].Release()
		}
	}()

	for i := range t.NumCols() {
		col := t.Column(int(i))
		if col.Name() == RowKeyColumnName {
			continue
		}
		col.Retain()
		cols = append(cols, *col)
	}
	if keys != nil {
		keys.Retain()
		cols = append(cols, *keys)
	}

	fields := make([]arrow.Field, len(cols))
	for i := range cols {
		fields[i] = cols[i].Field()
	}
	metadata := t.Schema().Metadata()
	schema := arrow.NewSchema(fields, &metadata)
	return &DataSetv2{array.NewTable(schema, cols, t.NumRows())}
}
