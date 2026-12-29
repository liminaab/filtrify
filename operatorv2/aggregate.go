//go:build duckdb_arrow

package operatorv2

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/liminaab/filtrify/types"
)

// The duckdb_arrow tag is required for the same reason as on groupby.go: this
// operator runs through executeSQLQueryDuck, which only exists under that tag.

type AggregateOperator struct {
}

type AggregateSelect struct {
	Columns []string `json:"columns"`
	Method  string   `json:"method"`
}

type AggregateConfiguration struct {
	Select  []*AggregateSelect `json:"select"`
	GroupBy []string           `json:"groupby"`
}

// TransformWithConfig aggregates the dataset by the configured group-by columns
// in DuckDB, producing v1's result: one row per group, with the aggregates in the
// input's column order followed by the group-by columns. Each aggregate is named
// after the first column it reads, with a numeric suffix for a second and later
// aggregate over the same column ("qty", "qty1", ...).
//
// Every method reproduces what v1's aggregator in lmnqlbridge/operator computes,
// including its result type, with these exceptions - in every case because v1 is
// losing data or not deciding anything, rather than making a choice a caller
// could depend on:
//
//   - mincol / maxcol. v1 seeds its running value at 0 instead of at the first
//     value it sees, and reads a null or non-numeric cell as 0, so mincol over
//     all-positive input and maxcol over all-negative input both return 0. Here
//     they are the real minimum / maximum of the group's numbers, and 0 - v1's
//     answer for a group with no numbers - when there are none. This is the
//     same correction GroupByOperator makes.
//   - Row order. v1 emits groups in the order qlbridge's hash map iterates,
//     which differs between runs over the same input. Here groups come out in
//     the order they first appear in the input.
//   - Configurations v1 turns into malformed SQL: an empty select list with more
//     than one group-by column (v1 runs the group-by columns together and
//     returns a single garbled column), and two aggregates over the same column
//     (v1 returns no rows at all). Both produce the result the configuration
//     describes here.
//   - Errors. Where v1 fails with a SQL parse error naming its generated query -
//     an unknown method, a select over a column that does not exist,
//     weighted_average without a weight column - this fails with an error naming
//     the problem.
func (t *AggregateOperator) TransformWithConfig(dataset *types.DataSetv2, typedConfig *AggregateConfiguration, _ map[string]*types.DataSetv2) (*types.DataSetv2, error) {
	if dataset == nil || dataset.Table == nil {
		return nil, errors.New("cannot aggregate a nil dataset")
	}
	// an aggregated row is no input row, so it has no key (as in v1)
	return dropRowKeys(dataset, func(dataset *types.DataSetv2) (*types.DataSetv2, error) {
		return t.aggregate(dataset, typedConfig)
	})
}

func (t *AggregateOperator) aggregate(dataset *types.DataSetv2, typedConfig *AggregateConfiguration) (*types.DataSetv2, error) {
	headers, columnTypeMap := schemaHeadersAndTypeMap(dataset)
	query, resultTypeMap, err := buildAggregateQuery(typedConfig, headers, columnTypeMap)
	if err != nil {
		return nil, err
	}
	return executeAggregateQuery(query, dataset, resultTypeMap)
}

// executeAggregateQuery runs an Aggregate or GroupBy query, with the internal
// SQL functions registered when the query reads a text column as a number.
func executeAggregateQuery(query string, dataset *types.DataSetv2, resultTypeMap map[string]types.CellDataType) (*types.DataSetv2, error) {
	return executeSQLQueryDuckWith(query, dataset, resultTypeMap, duckQueryOptions{
		withSQLFunctions: strings.Contains(query, v1NumberFunc),
	})
}

// aggregateColumn is one aggregate in the output: its name, its expression and
// the type v1 gives it.
type aggregateColumn struct {
	alias      string
	expr       string
	resultType types.CellDataType
}

// buildAggregateQuery writes the whole operation as one query and returns it
// together with the type every output column is to be materialised as.
func buildAggregateQuery(cfg *AggregateConfiguration, headers []string, columnTypeMap map[string]types.CellDataType) (string, map[string]types.CellDataType, error) {
	for _, gb := range cfg.GroupBy {
		if _, exists := columnTypeMap[gb]; !exists {
			return "", nil, buildColumnNotExistsError(gb)
		}
	}

	// The input's row number, which first/last order by and which orders the
	// groups. The prefix only grows as far as it has to to miss every input
	// column.
	ridCol := uniqueGroupByPrefix(headers) + "_rid"

	aggregates, err := buildAggregateColumns(cfg, headers, columnTypeMap, ridCol)
	if err != nil {
		return "", nil, err
	}

	resultTypeMap := make(map[string]types.CellDataType, len(aggregates)+len(cfg.GroupBy))
	for _, gb := range cfg.GroupBy {
		resultTypeMap[gb] = columnTypeMap[gb]
	}
	for _, agg := range aggregates {
		// An aggregate named after a group-by column - first(g) grouped by g,
		// say - is two output columns of the same name, which is what v1
		// produces. The result types are looked up by name, so that only works
		// when the aggregate keeps the group-by column's type; otherwise the
		// configuration cannot be represented.
		if gbType, isGroupBy := resultTypeMap[agg.alias]; isGroupBy && gbType != agg.resultType {
			return "", nil, fmt.Errorf("cannot aggregate into column “%s”: it is a groupby column", agg.alias)
		}
		resultTypeMap[agg.alias] = agg.resultType
	}

	var sb strings.Builder
	sb.WriteString("SELECT ")
	cols := make([]string, 0, len(aggregates)+len(cfg.GroupBy))
	for _, agg := range aggregates {
		cols = append(cols, agg.expr+" AS "+quoteDuckIdentifier(agg.alias))
	}
	for _, gb := range cfg.GroupBy {
		cols = append(cols, quoteDuckIdentifier(gb))
	}
	sb.WriteString(strings.Join(cols, ", "))
	sb.WriteString(fmt.Sprintf(" FROM ( SELECT *, %s AS %s FROM %s ) AS %s",
		duckRowPosition, quoteDuckIdentifier(ridCol), defaultTableName, quoteDuckIdentifier(ridCol+"_src")))
	if len(cfg.GroupBy) > 0 {
		sb.WriteString(" GROUP BY ")
		sb.WriteString(quotedColumnList(cfg.GroupBy))
	}
	sb.WriteString(fmt.Sprintf(" ORDER BY min(%s)", quoteDuckIdentifier(ridCol)))

	return sb.String(), resultTypeMap, nil
}

// selectsOnPresentColumns returns the selects whose column the data has, dropping
// the others, as v1 does: v1 builds its aggregates by walking the data's own
// columns and looks each one up among the selects by its first column, so a select
// of a column that is not there is never reached. When none is left, v1 fails, and
// so does this, naming the first missing column. A select without columns is an
// invalid configuration, as before.
func selectsOnPresentColumns(selects []*AggregateSelect, columnTypeMap map[string]types.CellDataType) ([]*AggregateSelect, error) {
	present := make([]*AggregateSelect, 0, len(selects))
	missing := ""
	for _, sel := range selects {
		if sel == nil || len(sel.Columns) < 1 {
			return nil, errors.New("invalid configuration")
		}
		if _, exists := columnTypeMap[sel.Columns[0]]; !exists {
			if missing == "" {
				missing = sel.Columns[0]
			}
			continue
		}
		present = append(present, sel)
	}
	if len(present) == 0 && missing != "" {
		return nil, buildColumnNotExistsError(missing)
	}
	return present, nil
}

// buildAggregateColumns turns the select list into output columns, in v1's
// order: the input's column order, and within a column the order the selects
// were configured in.
func buildAggregateColumns(cfg *AggregateConfiguration, headers []string, columnTypeMap map[string]types.CellDataType, ridCol string) ([]*aggregateColumn, error) {
	selects, err := selectsOnPresentColumns(cfg.Select, columnTypeMap)
	if err != nil {
		return nil, err
	}
	headerSelectMap := make(map[string][]*AggregateSelect, len(selects))
	for _, sel := range selects {
		for _, col := range sel.Columns {
			if _, exists := columnTypeMap[col]; !exists {
				return nil, buildColumnNotExistsError(col)
			}
		}
		headerSelectMap[sel.Columns[0]] = append(headerSelectMap[sel.Columns[0]], sel)
	}

	aggregates := make([]*aggregateColumn, 0, len(cfg.Select))
	for _, h := range headers {
		for i, sel := range headerSelectMap[h] {
			alias := h
			if i > 0 {
				alias = h + strconv.Itoa(i)
			}
			expr, resultType, err := aggregateExpr(sel, ridCol, columnTypeMap)
			if err != nil {
				return nil, err
			}
			aggregates = append(aggregates, &aggregateColumn{alias: alias, expr: expr, resultType: resultType})
		}
	}
	return aggregates, nil
}

// aggregateExpr writes v1's aggregator for one select, and returns the type v1
// gives its result.
//
// v1's numeric aggregators (sumx, average, mincol, maxcol, weighted_average)
// accumulate in float64 from a zero seed and skip every value that is not a
// number, so they always yield a double, a group with nothing to add up yields
// 0, and a text or bool column yields 0 rather than an error. They read a
// timestamp as its Unix time in milliseconds, which is how qlbridge hands one to
// an aggregator. aggregateNumericArg spells that reading out; COALESCE(..., 0)
// is the zero seed.
func aggregateExpr(sel *AggregateSelect, ridCol string, columnTypeMap map[string]types.CellDataType) (string, types.CellDataType, error) {
	col := sel.Columns[0]
	colType := columnTypeMap[col]
	arg := quoteDuckIdentifier(col)
	rid := quoteDuckIdentifier(ridCol)
	num := aggregateNumericArg(col, columnTypeMap)
	resultType := v1AggregateResultType(sel.Method, colType)

	switch strings.ToLower(sel.Method) {
	case "sumx":
		return fmt.Sprintf("COALESCE(sum(%s), 0)", num), resultType, nil
	case "average":
		// v1 divides by every row in the group, null or not.
		return fmt.Sprintf("( COALESCE(sum(%s), 0) / count(*) )", num), resultType, nil
	case "mincol":
		return fmt.Sprintf("COALESCE(min(%s), 0)", num), resultType, nil
	case "maxcol":
		return fmt.Sprintf("COALESCE(max(%s), 0)", num), resultType, nil
	case "weighted_average":
		if len(sel.Columns) != 2 {
			return "", types.NilType, fmt.Errorf("weighted_average needs two columns, a value and a weight; got %d", len(sel.Columns))
		}
		// sum(v * w) skips a row where either side is null, sum(w) only the rows
		// whose weight is null - which is v1's accumulation. A zero total weight
		// divides by zero; v1 hands the resulting NaN back as a null.
		weight := aggregateNumericArg(sel.Columns[1], columnTypeMap)
		wavg := fmt.Sprintf("round( COALESCE(sum(%s * %s), 0) / COALESCE(sum(%s), 0), 2 )", num, weight, weight)
		return fmt.Sprintf("CASE WHEN isnan(%s) THEN NULL ELSE %s END", wavg, wavg), resultType, nil
	case "first":
		// v1 takes the first non-null value in input order.
		return fmt.Sprintf("first(%s ORDER BY ( %s IS NULL ), %s)", arg, arg, rid), resultType, nil
	case "last":
		// v1 takes the last value in input order, null included.
		return fmt.Sprintf("last(%s ORDER BY %s)", arg, rid), resultType, nil
	case "median":
		if colType == types.BoolType {
			// v1's median has no case for a bool and returns nil for it.
			return "CAST(NULL AS BOOLEAN)", resultType, nil
		}
		return groupByMedianExpr(arg, colType), resultType, nil
	case "lmnagg":
		switch colType {
		case types.DateType, types.TimeOfDayType:
			// v1's lmnagg has no case for qlbridge's date and time-of-day
			// values, so it answers null for them whatever the group holds.
			return fmt.Sprintf("CAST(NULL AS %s)", duckSQLType(colType)), resultType, nil
		}
		// lmnagg is expanded per column type by translateToDuckSQL.
		return fmt.Sprintf("lmnagg(%s)", arg), resultType, nil
	}
	return "", types.NilType, fmt.Errorf("unknown aggregation method “%s”", sel.Method)
}

// v1AggregateResultType is the type v1 gives the result of method over a column
// of colType. The numeric aggregators accumulate in float64 and always yield a
// double; median computes an integer column's middle in int64; everything else
// keeps the column's own type.
func v1AggregateResultType(method string, colType types.CellDataType) types.CellDataType {
	switch strings.ToLower(method) {
	case "sumx", "average", "mincol", "maxcol", "weighted_average":
		return types.DoubleType
	case "median":
		if colType == types.IntType || colType == types.LongType {
			return types.LongType
		}
	}
	return colType
}

// aggregateNumericArg is how v1's numeric aggregators read col: numbers as
// themselves, text that reads as a number as that number (a CSV column of numbers
// is text), a timestamp as Unix milliseconds, anything else as no value.
func aggregateNumericArg(col string, columnTypeMap map[string]types.CellDataType) string {
	ref := quoteDuckIdentifier(col)
	switch columnTypeMap[col] {
	case types.IntType, types.LongType, types.DoubleType:
		return fmt.Sprintf("CAST(%s AS DOUBLE)", ref)
	case types.StringType:
		return fmt.Sprintf("%s(%s)", v1NumberFunc, ref)
	case types.TimestampType:
		return fmt.Sprintf("CAST(epoch_ms(%s) AS DOUBLE)", ref)
	}
	return "CAST(NULL AS DOUBLE)"
}

// duckSQLType is the DuckDB type a column of t is stored as.
func duckSQLType(t types.CellDataType) string {
	switch t {
	case types.IntType:
		return "INTEGER"
	case types.LongType:
		return "BIGINT"
	case types.DoubleType:
		return "DOUBLE"
	case types.BoolType:
		return "BOOLEAN"
	case types.DateType:
		return "DATE"
	case types.TimeOfDayType:
		return "TIME"
	case types.TimestampType:
		return "TIMESTAMPTZ"
	}
	return "VARCHAR"
}

func (t *AggregateOperator) Transform(dataset *types.DataSetv2, config string, _ map[string]*types.DataSetv2) (*types.DataSetv2, error) {
	typedConfig, err := t.buildConfiguration(config)
	if err != nil {
		return nil, err
	}
	return t.TransformWithConfig(dataset, typedConfig, nil)
}

func (t *AggregateOperator) buildConfiguration(config string) (*AggregateConfiguration, error) {
	if len(config) < 1 {
		return nil, errors.New("invalid configuration")
	}
	// config is a json declaration of our field configuration
	typedConfig := AggregateConfiguration{}
	err := json.Unmarshal([]byte(config), &typedConfig)
	if err != nil {
		return nil, err
	}

	if len(typedConfig.GroupBy) < 1 {
		return nil, errors.New("missing groupby in aggregate configuration")
	}

	return &typedConfig, nil
}

func (t *AggregateOperator) ValidateConfiguration(config string) (bool, error) {
	typedConfig, err := t.buildConfiguration(config)
	return typedConfig != nil, err
}
