//go:build duckdb_arrow

package operatorv2

import (
	"errors"
	"regexp"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
)

// duckColumnNames stands in for a dataset's column names when DuckDB cannot tell
// them apart: an empty name (DuckDB has no zero-length identifier), a name that
// repeats, or names that differ only in case (DuckDB identifiers are
// case-insensitive, quoted or not). Prod files carry all three - a file whose
// first data line was taken as its header, a project adding `FXRate` next to a
// driver's `FxRate` - and v1 matches names exactly. Each column is then given
// DuckDB under its position (duckColumnName), the query's references are turned
// into those names, and the result's names and DuckDB's errors back.
//
// A repeated name is read by position where the query lists it once per column,
// as a select list over the dataset's columns does: the first reference is the
// first column of that name, and so on. A reference past those is the last
// column of the name, the one v1 reads.
type duckColumnNames struct {
	original  []string
	positions map[string][]int
}

const duckColumnNamePrefix = "__filtrify_column_"

var duckColumnNameRe = regexp.MustCompile(duckColumnNamePrefix + `(\d+)`)

func duckColumnName(position int) string {
	return duckColumnNamePrefix + strconv.Itoa(position)
}

// newDuckColumnNames returns the names schema's fields need, or nil when DuckDB can
// read every one of them as it is.
func newDuckColumnNames(schema *arrow.Schema) *duckColumnNames {
	seen := make(map[string]bool, schema.NumFields())
	clash := false
	for _, f := range schema.Fields() {
		folded := strings.ToLower(f.Name)
		clash = clash || f.Name == "" || seen[folded]
		seen[folded] = true
	}
	if !clash {
		return nil
	}
	names := &duckColumnNames{positions: make(map[string][]int, schema.NumFields())}
	for i, f := range schema.Fields() {
		names.original = append(names.original, f.Name)
		names.positions[f.Name] = append(names.positions[f.Name], i)
	}
	return names
}

// rename turns every quoted identifier in q that names a column into the column's
// DuckDB name; other identifiers (tables, aliases of new columns) and string
// literals are left as they are.
func (n *duckColumnNames) rename(q string) string {
	if n == nil {
		return q
	}
	var out strings.Builder
	seen := make(map[string]int)
	for i := 0; i < len(q); i++ {
		switch q[i] {
		case '\'':
			end := quotedEnd(q, i, '\'')
			out.WriteString(q[i:end])
			i = end - 1
		case '"':
			end := quotedEnd(q, i, '"')
			name := unquoteDuckIdentifier(q[i:end])
			positions, isColumn := n.positions[name]
			if !isColumn {
				out.WriteString(q[i:end])
				i = end - 1
				continue
			}
			k := min(seen[name], len(positions)-1)
			seen[name]++
			out.WriteString(quoteDuckIdentifier(duckColumnName(positions[k])))
			i = end - 1
		default:
			out.WriteByte(q[i])
		}
	}
	return out.String()
}

// quotedEnd returns the index just past the quoted text starting at q[start],
// where a doubled quote is an escaped one; an unterminated quote runs to the end.
func quotedEnd(q string, start int, quote byte) int {
	for i := start + 1; i < len(q); i++ {
		if q[i] != quote {
			continue
		}
		if i+1 < len(q) && q[i+1] == quote {
			i++
			continue
		}
		return i + 1
	}
	return len(q)
}

// restore gives text - a result column's name, an error message - the original
// names back.
func (n *duckColumnNames) restore(text string) string {
	if n == nil {
		return text
	}
	return duckColumnNameRe.ReplaceAllStringFunc(text, func(match string) string {
		position, err := strconv.Atoi(match[len(duckColumnNamePrefix):])
		if err != nil || position >= len(n.original) {
			return match
		}
		return n.original[position]
	})
}

func (n *duckColumnNames) restoreError(err error) error {
	if n == nil || err == nil {
		return err
	}
	if restored := n.restore(err.Error()); restored != err.Error() {
		return errors.New(restored)
	}
	return err
}
