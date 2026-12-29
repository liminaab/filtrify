//go:build duckdb_arrow

package operatorv2

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"cloud.google.com/go/civil"
	"github.com/araddon/dateparse"

	"github.com/liminaab/filtrify/types"
)

// The duckdb_arrow tag is required for the same reason as on groupby.go: the
// filter runs through executeSQLQueryDuck, which only exists under that tag.

type FilterOperator struct {
}

type FilterConfiguration struct {
	FilterCriteria *FilterCriteria `json:"filterCriteria"`
}

type FilterCriteria struct {
	NestedCriterias []*FilterCriteria `json:"nestedCriterias"`
	ChainWith       []string          `json:"chainWith"`
	Criteria        *Criteria         `json:"criteria"`
}

type Criteria struct {
	FieldName string `json:"field"`
	Operator  string `json:"operator"`
	Value     string `json:"value"`
}

func parsePercentage(data string) (float64, error) {
	newData := strings.ReplaceAll(data, " ", "")
	if strings.Contains(newData, "%") {
		newData = strings.ReplaceAll(newData, "%", "")
		return strconv.ParseFloat(newData, 64)
	}
	return 0, errors.New("invalid percentage format")
}

// formatFilterFloat writes a filter value with as many digits as it needs. v1
// uses %f, which rounds to six decimals, so a value with more digits than that
// never compares equal to itself.
func formatFilterFloat(f float64) string {
	return strconv.FormatFloat(f, 'g', -1, 64)
}

func (t *FilterOperator) getDynamicDateTime(c *Criteria) (string, error) {
	// t-1d
	// t-1w
	pattern := c.Value
	targetTime := time.Now()

	if len(pattern) < 3 {
		return targetTime.Format("2006-01-02 15:04:05"), nil
	}
	sign := pattern[1:2]
	amount, err := strconv.Atoi(pattern[2:])
	if err != nil {
		return "", err
	}
	if sign == "-" {
		targetTime = targetTime.AddDate(0, 0, -amount)
	} else if sign == "+" {
		targetTime = targetTime.AddDate(0, 0, amount)
	} else {
		return "", errors.New("invalid date pattern")
	}
	return targetTime.Format("2006-01-02 15:04:05"), nil
}

func (t *FilterOperator) buildTimestampQuery(c *Criteria) (string, error) {
	if strings.HasPrefix(c.Value, "t") || strings.HasPrefix(c.Value, "T") {
		// it means this is a dynamic date
		// let's process this
		// this is a dynamic date
		// we need to find out the date
		dynamicDate, err := t.getDynamicDateTime(c)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s %s todatetime('%s')", c.FieldName, c.Operator, dynamicDate), nil
	}

	value, ok := timestampFilterValue(c.Value)
	if !ok {
		return noTimeValueQuery(c.Operator), nil
	}
	return fmt.Sprintf("%s %s todatetime('%s')", c.FieldName, c.Operator, value), nil
}

// timestampFilterValue reads a filter value on a timestamp column as v1's
// todatetime does (dateparse.ParseAny: many layouts, a value without an offset
// is UTC, one with an offset is that instant) and writes it as UTC text that
// todatetime casts. ok is false where v1 reads no time from the value.
func timestampFilterValue(value string) (string, bool) {
	t, err := dateparse.ParseAny(value)
	if err != nil {
		return "", false
	}
	return t.UTC().Format("2006-01-02 15:04:05.999999"), true
}

// dateFilterValue reads a filter value on a date column as v1's todate does:
// only yyyy-MM-dd is a date; anything else, a time of day included, is none.
func dateFilterValue(value string) (string, bool) {
	d, err := civil.ParseDate(value)
	if err != nil {
		return "", false
	}
	return d.String(), true
}

// noTimeValueQuery is a criterion whose value v1 reads no time or date from:
// qlbridge then compares against no value, which only != answers, with true,
// so != keeps every row and every other operator none.
func noTimeValueQuery(operator string) string {
	if operator == "IS DISTINCT FROM" {
		return "TRUE"
	}
	return "FALSE"
}

func (t *FilterOperator) getDynamicDate(c *Criteria) (string, error) {
	// t-1d
	// t-1w
	pattern := c.Value
	targetTime := time.Now()
	if len(pattern) < 3 {
		return targetTime.Format("2006-01-02"), nil
	}
	sign := pattern[1:2]
	amount, err := strconv.Atoi(pattern[2:])
	if err != nil {
		return "", err
	}
	if sign == "-" {
		targetTime = targetTime.AddDate(0, 0, -amount)
	} else if sign == "+" {
		targetTime = targetTime.AddDate(0, 0, amount)
	} else {
		return "", errors.New("invalid date pattern")
	}
	return targetTime.Format("2006-01-02"), nil
}

func (t *FilterOperator) buildDateQuery(c *Criteria) (string, error) {
	if strings.HasPrefix(c.Value, "t") || strings.HasPrefix(c.Value, "T") {
		// it means this is a dynamic date
		// let's process this
		// this is a dynamic date
		// we need to find out the date
		dynamicDate, err := t.getDynamicDate(c)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s %s todate('%s')", c.FieldName, c.Operator, dynamicDate), nil
	}

	value, ok := dateFilterValue(c.Value)
	if !ok {
		return noTimeValueQuery(c.Operator), nil
	}
	return fmt.Sprintf("%s %s todate('%s')", c.FieldName, c.Operator, value), nil
}

func (t *FilterOperator) buildComparisonQuery(c *Criteria, colType types.CellDataType) (string, error) {
	switch colType {
	case types.IntType, types.LongType:
		i, err := strconv.ParseInt(c.Value, 10, 64)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s %s %d", c.FieldName, c.Operator, i), nil
	case types.DoubleType:
		i, err := parsePercentage(c.Value)
		if err != nil {
			i, err = strconv.ParseFloat(c.Value, 64)
			if err != nil {
				return "", err
			}
		}
		return fmt.Sprintf("%s %s %s", c.FieldName, c.Operator, formatFilterFloat(i)), nil
	case types.TimestampType:
		return t.buildTimestampQuery(c)
	case types.DateType:
		return t.buildDateQuery(c)
	default:
		return "", errors.New("invalid comparison on filter query")
	}
}

func (t *FilterOperator) buildContainsQuery(c *Criteria, colType types.CellDataType) (string, error) {
	switch colType {
	case types.StringType:
		return fmt.Sprintf("%s %s '%s'", c.FieldName, c.Operator, c.Value), nil
	default:
		return "", errors.New("invalid comparison on filter query")
	}
}

func (t *FilterOperator) buildEmptyQuery(c *Criteria, colType types.CellDataType) (string, error) {
	return fmt.Sprintf("(%s = NULL OR %s = '')", c.FieldName, c.FieldName), nil
}

func (t *FilterOperator) buildNotEmptyQuery(c *Criteria, colType types.CellDataType) (string, error) {
	return fmt.Sprintf("NOT (%s = NULL OR %s = '')", c.FieldName, c.FieldName), nil
}

func (t *FilterOperator) buildEqualsQuery(c *Criteria, colType types.CellDataType) (string, error) {

	switch colType {
	case types.IntType, types.LongType:
		i, err := strconv.ParseInt(c.Value, 10, 64)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s %s %d", c.FieldName, c.Operator, i), nil
	case types.TimestampType:
		// TODO define format smartly - think about this
		return t.buildTimestampQuery(c)
	case types.DateType:
		return t.buildDateQuery(c)
	case types.TimeOfDayType:
		return fmt.Sprintf("%s %s totime('%s')", c.FieldName, c.Operator, c.Value), nil
	case types.StringType:
		return fmt.Sprintf("%s %s '%s'", c.FieldName, c.Operator, c.Value), nil
	case types.DoubleType:
		i, err := strconv.ParseFloat(c.Value, 64)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s %s %s", c.FieldName, c.Operator, formatFilterFloat(i)), nil
	case types.BoolType:
		data := strings.ToLower(c.Value)
		if data == "true" {
			return fmt.Sprintf("%s %s %s", c.FieldName, c.Operator, data), nil
		} else if data == "false" {
			return fmt.Sprintf("%s %s %s", c.FieldName, c.Operator, data), nil
		} else {
			return "", errors.New("invalid boolean value")
		}
	default:
		return "", errors.New("unknown column type in where clause")
	}
}

// TODO think about lists
func (t *FilterOperator) buildCriteriaText(c *Criteria, columnTypeMap map[string]types.CellDataType) (string, error) {
	// <
	// <=
	// >
	// >=
	// = (single)
	// = (list)
	// != (single)
	// != (list)
	// CONTAINS
	// NOT CONTAINS
	// IS EMPTY

	// we need to find out criteria's column type to be able to do this comparison
	colType, exists := columnTypeMap[c.FieldName]
	if !exists {
		return "", buildColumnNotExistsError(c.FieldName)
	}

	// The builders below splice the field name and the value into the query
	// as they are, so both are made safe here, once: the name as a quoted
	// identifier and the value as the contents of a string literal. v1 does
	// neither, which makes a value like O'Brien a parse error there and a
	// column name with a backtick in it unusable. The value is only ever
	// written between single quotes or parsed as a number, a bool or a dynamic
	// date first, none of which a doubled quote changes.
	quoted := *c
	quoted.FieldName = quoteDuckIdentifier(c.FieldName)
	quoted.Value = strings.ReplaceAll(c.Value, "'", "''")
	c = &quoted

	switch c.Operator {
	case "<", "<=", ">", ">=":
		// valid for numerical and timestamp
		return t.buildComparisonQuery(c, colType)
	case "=", "!=":
		// valid for all data types
		if c.Operator == "!=" {
			// qlbridge answers true for a null compared unequal to a value, so
			// v1 keeps the rows where the field is empty. SQL's != is null for
			// them and would drop them; IS DISTINCT FROM is the null-aware form.
			c.Operator = "IS DISTINCT FROM"
		}
		return t.buildEqualsQuery(c, colType)
	case "CONTAINS", "NOT CONTAINS":
		// valid for string
		return t.buildContainsQuery(c, colType)
	case "IS EMPTY":
		// valid for all
		return t.buildEmptyQuery(c, colType)
	case "IS NOT EMPTY":
		// valid for all
		return t.buildNotEmptyQuery(c, colType)
	default:
		return "", errors.New("unknown comparison operator in filter")
	}
}

func (t *FilterOperator) isListComparison(statement *FilterCriteria) bool {
	if statement.Criteria == nil {
		return false
	}
	val := statement.Criteria.Value
	if strings.HasPrefix(val, "(") && strings.HasSuffix(val, ")") {
		val = val[1 : len(val)-1]
		if strings.Contains(val, ",") {
			return true
		}
	}
	return false
}

func (t *FilterOperator) compileListComparisonStatements(statement *FilterCriteria) *FilterCriteria {
	newStatement := &FilterCriteria{
		Criteria: nil,
	}
	newStatement.NestedCriterias = make([]*FilterCriteria, 0)
	newStatement.ChainWith = make([]string, 0)
	val := statement.Criteria.Value
	val = val[1 : len(val)-1]
	values := strings.Split(val, ",")
	// A list asks whether the field is one of the values. For a negated
	// operator that is "none of them", so the comparisons have to be ANDed: v1
	// ORs them regardless, and a != list then matches every row, since no value
	// equals both 2 and 3.
	chain := "OR"
	switch statement.Criteria.Operator {
	case "!=", "NOT CONTAINS":
		chain = "AND"
	}
	for i, v := range values {
		s := &FilterCriteria{
			Criteria: &Criteria{
				FieldName: statement.Criteria.FieldName,
				Operator:  statement.Criteria.Operator,
				Value:     strings.TrimSpace(v),
			},
		}
		newStatement.NestedCriterias = append(newStatement.NestedCriterias, s)
		if i != len(values)-1 {
			newStatement.ChainWith = append(newStatement.ChainWith, chain)
		}
	}

	return newStatement
}

// this should be a recursive function
func (t *FilterOperator) buildWhereClause(statement *FilterCriteria, columnTypeMap map[string]types.CellDataType) (string, error) {
	if t.isListComparison(statement) {
		statement = t.compileListComparisonStatements(statement)
	} else if statement.Criteria != nil {
		// but is this a list comparison query? let's check that out

		// this is a simple query
		return t.buildCriteriaText(statement.Criteria, columnTypeMap)
	}
	var query strings.Builder
	var err error
	if len(statement.NestedCriterias)-1 != len(statement.ChainWith) {
		return "", errors.New("invalid where clause configuration")
	}

	// chainWith is written into the query verbatim, so anything but a logical
	// connective would be SQL taken from the configuration. v1 has the same
	// hole; its parser happens to answer a stray token with no rows.
	for _, chain := range statement.ChainWith {
		switch strings.ToUpper(strings.TrimSpace(chain)) {
		case "AND", "OR":
		default:
			return "", fmt.Errorf("invalid chainWith value %q in filter: only AND and OR are allowed", chain)
		}
	}

	for i, stmt := range statement.NestedCriterias {
		var q string
		if t.isListComparison(stmt) {
			stmt = t.compileListComparisonStatements(stmt)
			q, err = t.buildWhereClause(stmt, columnTypeMap)
		} else if stmt.Criteria != nil {
			// this is a simple statement
			q, err = t.buildCriteriaText(stmt.Criteria, columnTypeMap)
		} else {
			q, err = t.buildWhereClause(stmt, columnTypeMap)
		}

		if err != nil {
			return "", err
		}

		// we need to wrap the query inside the paranthesis
		_, err = query.WriteString("( ")
		if err != nil {
			return "", err
		}
		_, err = query.WriteString(q)
		if err != nil {
			return "", err
		}
		_, err = query.WriteString(" ) ")
		if err != nil {
			return "", err
		}

		if i != len(statement.NestedCriterias)-1 {
			query.WriteString(statement.ChainWith[i])
			query.WriteString(" ")
		}
	}

	return query.String(), err
}

func (t *FilterOperator) Transform(dataset *types.DataSetv2, config string, _ map[string]*types.DataSetv2) (*types.DataSetv2, error) {

	typedConfig, err := t.buildConfiguration(config)
	if err != nil {
		return nil, err
	}

	newDataset, err := t.TransformTyped(dataset, typedConfig)
	if err != nil {
		return nil, err
	}
	return newDataset, nil
}

// TransformTyped runs the filter in DuckDB. The query is the one v1 builds -
// same where clause, same lmnqlbridge dialect, translated by
// executeSQLQueryDuck - with three differences, all where v1 loses something:
//
//   - The result keeps the input's schema. v1 re-infers every column from the
//     values that survived the filter, so an IntType column comes back LongType
//     and a filter that matches nothing, or leaves a column with nothing but
//     nulls, types those columns null - after which a second filter on them
//     fails with "unknown column type".
//   - Field names and values are quoted (see buildCriteriaText), so a value
//     like O'Brien filters instead of failing to parse.
//   - chainWith only accepts AND / OR (see buildWhereClause).
//
// Row keys are carried through the query, as v1 does: the key column is
// selected after the user columns, but is not a field a criterion can name.
func (t *FilterOperator) TransformTyped(dataset *types.DataSetv2, typedConfig *FilterConfiguration) (*types.DataSetv2, error) {
	if dataset == nil || dataset.Table == nil {
		return nil, errors.New("cannot filter a nil dataset")
	}

	headers, colTypeMap := schemaHeadersAndTypeMap(dataset)

	whereClause, err := t.buildWhereClause(typedConfig.FilterCriteria, colTypeMap)
	if err != nil {
		return nil, err
	}

	selected := headers
	if dataset.HasRowKeys() {
		selected = append(headers[:len(headers):len(headers)], types.RowKeyColumnName)
		colTypeMap[types.RowKeyColumnName] = types.StringType
	}

	var sb strings.Builder
	sb.WriteString("SELECT ")
	sb.WriteString(quotedColumnList(selected))
	sb.WriteString(" FROM ")
	sb.WriteString(defaultTableName)
	sb.WriteString(" WHERE ")
	sb.WriteString(whereClause)
	fullQuery := sb.String()

	return executeSQLQueryDuck(fullQuery, dataset, colTypeMap)
}

func (t *FilterOperator) buildConfiguration(config string) (*FilterConfiguration, error) {
	if len(config) < 1 {
		return nil, errors.New("invalid configuration")
	}
	// config is a json declaration of our field configuration
	typedConfig := FilterConfiguration{}
	err := json.Unmarshal([]byte(config), &typedConfig)
	if err != nil {
		return nil, err
	}

	if typedConfig.FilterCriteria == nil {
		return nil, errors.New("invalid configuration")
	}

	return &typedConfig, nil
}

func (t *FilterOperator) ValidateConfiguration(config string) (bool, error) {
	typedConfig, err := t.buildConfiguration(config)
	return typedConfig != nil, err
}
