//go:build duckdb_arrow

package operatorv2

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/liminaab/filtrify/operator"
	"github.com/liminaab/filtrify/types"
)

// The duckdb_arrow tag is on this file because the queries below run through
// executeSQLQueryDuckWith, which only exists under that tag. The whole package
// requires it anyway (duckdb_disabled.go enforces that); excluding this file
// keeps a tagless build reporting the one explanatory error rather than burying
// it under "undefined: executeSQLQueryDuckWith".

// NewColumnOperatorv2 adds a derived column to a dataset, computing it in DuckDB
// rather than in qlbridge. It is the DuckDB counterpart of
// operator.NewColumnOperator in v1: same configuration,
// same statement dialect, same output.
//
// The statement is the one part of this package's SQL that this package does not
// write - it comes from whoever configured the transformation - so unlike the
// filter and group-by builders it can name any lmnqlbridge function. Reproducing
// what each of those functions computes is most of the work here, and
// translateNewColumnStatement plus newColumnv2Macros is where it happens.
//
// Where this deliberately does NOT follow v1, in every case because v1 is losing
// data or answering nonsense rather than deciding something:
//
//   - mincol / maxcol. Both of v1's aggregators seed their accumulator at 0
//     instead of at the first value they see, so mincol over all-positive input
//     and maxcol over all-negative input both return 0 - min(100, 300) comes
//     back as 0. These stay DuckDB's min()/max(), which is what
//     duckdb_test.go's TestDuckMinColIsCorrect and the v2 group-by operator
//     already settled for the aggregate path.
//   - concat over a temporal value. v1's concat has a case for strings, numbers
//     and bools and silently drops everything else, so CONCAT(`name`, `Active
//     From`) returns the name alone and the timestamp vanishes. Here every
//     argument is rendered as text, so the value appears.
//   - A float divided by zero with `/`. v1 answers ±Inf, v2 a null - see
//     newColumnv2Macros.
//   - A new column named after an existing one through a lower-case alias or
//     an unaliased statement (`n` + 1 as `n`). v1 only checks for an
//     upper-case " AS `", lets these through and overwrites the old column's
//     values in its result; v2 refuses them like `n` + 1 AS `n`.
//   - An ordering comparison between an arithmetic expression and a value over
//     a null (`n` + 1 > 0): qlbridge answers false, here it is a null.
//     Equality and ordering comparisons between a column and a value do match.
//   - AND / OR over a text or number column, or AND over two null booleans.
//     qlbridge's evaluator answers null for those; here the operand is read
//     the way an IFEL condition is (duckTruthy), so `b` && `name` is `b`.
//   - tostring over a timestamp. v1 renders the time as its Unix milliseconds
//     in Go's %g float form ("1.6095456e+12"); here it is the timestamp's text,
//     the same form CONCAT and the result column use.
//
// A column the statement reads but the data does not have is NOT one of these:
// it follows v1 exactly. v1 fails where qlbridge's planner reports the column
// (v1MissingColumnError) and otherwise evaluates it as nil, which a missing
// column's NULL reproduces (see translateNewColumnStatement). Column names match
// exactly, as qlbridge looks them up, where DuckDB on its own would ignore case.
//
// Two further differences are not choices but consequences of the engine:
//
//   - v1 wraps its query in a workaround for a qlbridge bug: when the query
//     fails and the statement is a bare float literal, it adds that float to
//     every row by hand, because qlbridge's driver cannot select a float64.
//     DuckDB selects one fine, so `SELECT 3.5 AS c` just works and the
//     workaround has nothing to do. It is not reproduced.
//   - A statement may also name one of qlbridge's own builtins. The general
//     purpose ones are reproduced (see the qlbridge builtins section of
//     newColumnMacroBodies): tolower, string.lowercase/uppercase/titlecase,
//     strip, tostring, toint, tonumber, tobool, len, hasprefix, hassuffix,
//     contains, string.index, string.substr, join, oneof, any, exists, sqrt,
//     yy, mm, yymm, monthofyear, dayofweek, hourofday, strftime, extract,
//     seconds, eq/ne/gt/ge/lt/le, hash.md5/sha1/sha256 and
//     encoding.b64encode/b64decode; pow, now, not, cast and uuid are DuckDB's
//     own and agree. The rest - the url/email/useragent family, the map and
//     json ones, hourofweek, todatein, totimestamp, unixtrunc - fail as an
//     unknown function, as does count/avg/sum, which v1 cannot run either (it
//     returns no rows).
type NewColumnOperatorv2 struct {
	// InRun marks a step v1 runs as one query with the NewColumn steps next to it
	// (operator.CollectNewColumnBatch). That query checks a new column's name only
	// against the names the run itself adds, so the step can add a column whose
	// name an existing one has in another case; on its own, v1 refuses that.
	InRun bool
	// WithKinds adds the kind column of a statement whose rows v1 types one by
	// one (see kindColumnPrefix). Transformv2 sets it; an operator called on its
	// own returns the user's columns only.
	WithKinds bool
}

// newColumnAggAlias is the alias the whole-table aggregate subquery is given
// when the statement carries no "AS" of its own. It is only ever an internal
// name - with an alias present the caller's one is used instead.
const newColumnAggAlias = "__nc_agg"

func (t *NewColumnOperatorv2) Transform(dataset *types.DataSetv2, config string, _ map[string]*types.DataSetv2) (*types.DataSetv2, error) {
	typedConfig, err := t.buildConfiguration(config)
	if err != nil {
		return nil, err
	}

	if dataset == nil || dataset.Table == nil {
		return nil, errors.New("cannot add a column to a nil dataset")
	}
	// Each row of a plain statement is an input row and keeps its key; a
	// group-by statement makes new rows, which v1 leaves without keys.
	if typedConfig.GroupBy != "" {
		return dropRowKeys(dataset, func(dataset *types.DataSetv2) (*types.DataSetv2, error) {
			return t.addColumn(dataset, typedConfig)
		})
	}
	return keepRowKeys(dataset, func(dataset *types.DataSetv2) (*types.DataSetv2, error) {
		return t.addColumn(dataset, typedConfig)
	})
}

func (t *NewColumnOperatorv2) addColumn(dataset *types.DataSetv2, typedConfig *NewColumnConfiguration) (*types.DataSetv2, error) {
	headers, columnTypeMap := schemaHeadersAndTypeMap(dataset)

	if err := v1MissingColumnError(headers, typedConfig); err != nil {
		return nil, err
	}

	typedConfig, err := nameNewColumn(typedConfig, headers, t.InRun)
	if err != nil {
		return nil, err
	}

	query, err := t.buildQuery(typedConfig, headers, columnTypeMap)
	if err != nil {
		return nil, err
	}

	// The statement has already been translated by buildQuery, so the shared
	// rewrites must not run over it a second time - see
	// translateNewColumnStatement for what it does differently from
	// translateToDuckSQL.
	return executeSQLQueryDuckWith(query, dataset, columnTypeMap, duckQueryOptions{
		extraMacros:      newColumnv2Macros,
		skipTranslation:  true,
		withSQLFunctions: true,
	})
}

// v1MissingColumnError returns the error v1 reports for a statement that reads a
// column the data does not have, or nil where v1 runs the statement. Whether v1
// fails is decided by qlbridge's planner: it checks the source field of every
// selected column that is not a function call or a literal, after a rewrite that
// splits qualified names and folds some of them to lower case. Restating those
// rules here is how v2 would drift from v1, so v1 plans the statement itself, over
// one row with the dataset's column names and no values - the planner decides on
// names alone. Going through v1's operator also takes the lock v1 holds around
// qlbridge's schema registry, which is not safe for concurrent use. Any other
// error of v1's is left to v2's own handling of the statement.
func v1MissingColumnError(headers []string, config *NewColumnConfiguration) error {
	configJSON, err := json.Marshal(config)
	if err != nil {
		return err
	}
	row := &types.DataRow{Columns: make([]*types.DataColumn, len(headers))}
	for i, name := range headers {
		row.Columns[i] = &types.DataColumn{ColumnName: name, CellValue: &types.CellValue{DataType: types.NilType}}
	}
	_, err = (&operator.NewColumnOperator{}).Transform(&types.DataSet{Rows: []*types.DataRow{row}}, string(configJSON), nil)
	if err != nil && strings.Contains(err.Error(), "Missing Column in source") {
		return err
	}
	return nil
}

// nameNewColumn gives a statement without an alias the name v1's engine would
// give it, so the column is called what v1 calls it rather than after the
// expression DuckDB runs, and fails when the name is one of existing's in any
// case - in a run (NewColumnOperatorv2.InRun), only when it is exactly one of
// them. A group-by statement can select several columns and is left to name its
// own.
func nameNewColumn(config *NewColumnConfiguration, existing []string, inRun bool) (*NewColumnConfiguration, error) {
	if config.GroupBy == "" && findSelectedColumnName(config) == nil {
		if name := qlbridgeColumnName(config.Statement); name != "" && !strings.Contains(name, "`") {
			named := *config
			named.Statement = config.Statement + " AS `" + name + "`"
			config = &named
		}
	}

	if selectedColName := findSelectedColumnName(config); selectedColName != nil {
		for _, h := range existing {
			if h == *selectedColName || (!inRun && strings.EqualFold(h, *selectedColName)) {
				return nil, errors.New("column already exists")
			}
		}
	}
	return config, nil
}

// buildQuery writes the whole operation as one DuckDB query. The three shapes it
// produces are v1's three (see operator/newColumn.go), differing only in how the
// aggregating one is expressed - v1 runs the aggregate as a second query and
// copies the single value onto every row in Go, where this leaves it to a scalar
// subquery.
func (t *NewColumnOperatorv2) buildQuery(typedConfig *NewColumnConfiguration, headers []string, columnTypeMap map[string]types.CellDataType) (string, error) {
	var sb strings.Builder
	sb.WriteString("SELECT ")

	// we can't select original columns if there is a group by statement
	if typedConfig.GroupBy == "" {
		// we need to execute multiple queries here
		// first do we have any aggregations in statement?
		plainStatement, aggs, err := splitAggs(typedConfig.Statement)
		if err != nil {
			return "", err
		}

		sb.WriteString(quotedColumnList(headers))

		// splitAggs allows exactly one statement and routes that one whole
		// statement into either bucket, so these two branches are exclusive -
		// a statement either aggregates or it does not.
		if len(plainStatement) > 0 {
			translated, err := translateNewColumnStatement(plainStatement, columnTypeMap)
			if err != nil {
				return "", err
			}
			sb.WriteString(", ")
			sb.WriteString(wrapNewColumnResult(translated))
			if t.WithKinds {
				if err := writeKindColumn(&sb, plainStatement, columnTypeMap); err != nil {
					return "", err
				}
			}
		}
		for _, agg := range aggs {
			// An aggregate with no GROUP BY is one value for the whole table,
			// shown against every row. v1 runs it as a separate query and
			// appends the result column to each row; a scalar subquery says the
			// same thing in one query and, unlike a window function, does not
			// reorder the rows it is selected alongside.
			//
			// The alias has to come out of the subquery for the output column to
			// carry the caller's name, so it is split off and reattached outside.
			cfg := &NewColumnConfiguration{Statement: agg}
			expr := agg
			alias := newColumnAggAlias
			if inner := getSelectedStatement(cfg); inner != nil {
				expr = *inner
				alias = *findSelectedColumnName(cfg)
			}
			translated, err := translateNewColumnStatement(expr, columnTypeMap)
			if err != nil {
				return "", err
			}
			sb.WriteString(fmt.Sprintf(", ( SELECT %s FROM %s ) AS %s",
				wrapNewColumnResult(translated), defaultTableName, quoteDuckIdentifier(alias)))
		}
	} else {
		if len(typedConfig.Statement) > 0 {
			translated, err := translateNewColumnStatement(typedConfig.Statement, columnTypeMap)
			if err != nil {
				return "", err
			}
			sb.WriteString(wrapNewColumnResult(translated))
		} else {
			sb.WriteString(quotedColumnList(headers))
		}
	}

	sb.WriteString(" FROM ")
	if typedConfig.GroupBy == "" {
		sb.WriteString(defaultTableName)
		return sb.String(), nil
	}

	if _, exists := columnTypeMap[typedConfig.GroupBy]; !exists {
		return "", buildColumnNotExistsError(typedConfig.GroupBy)
	}
	// Groups come out in the order of their first row, as Aggregate's and
	// GroupBy's do. A bare GROUP BY leaves the order to DuckDB's hash table,
	// which differs from run to run (v1's is random too: a Go map).
	sb.WriteString(defaultTableName)
	sb.WriteString(" GROUP BY ")
	sb.WriteString(quoteDuckIdentifier(typedConfig.GroupBy))
	sb.WriteString(" ORDER BY min(")
	sb.WriteString(duckRowPosition)
	sb.WriteString(")")

	return sb.String(), nil
}

// writeKindColumn selects the kind column of the statement's column (see
// kindColumnPrefix) when the statement is an IFEL whose branches v1 holds in
// different types.
func writeKindColumn(sb *strings.Builder, statement string, columnTypeMap map[string]types.CellDataType) error {
	cfg := &NewColumnConfiguration{Statement: statement}
	inner, alias := getSelectedStatement(cfg), findSelectedColumnName(cfg)
	if inner == nil || alias == nil {
		return nil
	}
	kinds, mixed, err := translateNewColumnKinds(*inner, columnTypeMap)
	if err != nil || !mixed {
		return err
	}
	sb.WriteString(", ")
	sb.WriteString(kinds)
	sb.WriteString(" AS ")
	sb.WriteString(quoteDuckIdentifier(kindColumnName(*alias)))
	return nil
}

func (t *NewColumnOperatorv2) buildConfiguration(config string) (*NewColumnConfiguration, error) {
	return buildNewColumnConfiguration(config)
}

func (t *NewColumnOperatorv2) ValidateConfiguration(config string) (bool, error) {
	typedConfig, err := t.buildConfiguration(config)
	return typedConfig != nil, err
}
