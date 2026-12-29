//go:build duckdb_arrow

package operatorv2

import (
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/liminaab/filtrify/types"
)

// v1 reads a text operand as a number in two ways, depending on its side. A
// text left of a number goes through qlbridge's StringToFloat64 (v1NumberFunc),
// which also strips "$", ",", "£", "€" and spaces ("1,234.5" is 1234.5). A text
// right of a number is parsed strictly (v1StrictNumberFunc, strconv), so the
// same text there is no number. Text that is no number is a null.
const v1StrictNumberFunc = newColumnFuncPrefix + "v1parse"

func init() {
	f := SQLFunction{
		Args:   []types.CellDataType{types.StringType},
		Result: types.DoubleType,
		Fn: func(args []any) (any, error) {
			text, ok := args[0].(string)
			if !ok {
				return nil, nil
			}
			n, err := strconv.ParseFloat(text, 64)
			if err != nil || math.IsNaN(n) {
				return nil, nil
			}
			return n, nil
		},
	}
	if err := checkSQLFunction(v1StrictNumberFunc, f); err != nil {
		panic(err)
	}
	sqlFunctions[v1StrictNumberFunc] = f
}

// simpleComparisonRe matches a comparison of two simple operands (a column, a
// string literal or a number literal), as rewriteNullSafeEquality does.
var simpleComparisonRe = regexp.MustCompile(`(` + duckSimpleOperand + `)\s*(<=|>=|!=|<>|=|<|>)\s*(` + duckSimpleOperand + `)`)

// rewriteTextNumberComparisons answers a text column compared with a number - a
// number literal or a number column - the way v1 does:
//   - text left of the number is read leniently (v1NumberFunc). Where it is
//     no number, = is false, != is true and an ordering is false; an ordering
//     over a null is a null.
//   - text right of the number is read strictly (v1StrictNumberFunc), and where
//     it is no number the comparison is a null.
//
// DuckDB would cast the text to the number's type and fail on the first row
// that is no number, or refuse to compare a text with a number at all.
func rewriteTextNumberComparisons(skeleton string, columnTypeMap map[string]types.CellDataType, literals []string) string {
	isText := func(operand string) bool {
		return identOperandRe.MatchString(operand) && columnTypeMap[unquoteDuckIdentifier(operand)] == types.StringType
	}
	isNumber := func(operand string) bool {
		return operandKind(operand, columnTypeMap, literals) == kindNumber
	}
	var out strings.Builder
	last := 0
	for _, m := range simpleComparisonRe.FindAllStringSubmatchIndex(skeleton, -1) {
		before := strings.TrimRight(skeleton[:m[0]], " \t\n")
		after := strings.TrimLeft(skeleton[m[1]:], " \t\n")
		if bindsTighterThanComparison(before, after) {
			continue
		}
		left, op, right := skeleton[m[2]:m[3]], skeleton[m[4]:m[5]], skeleton[m[6]:m[7]]
		var replacement string
		switch {
		case isText(left) && isNumber(right):
			number := v1NumberFunc + "(" + left + ")"
			switch op {
			case "=":
				replacement = fmt.Sprintf("COALESCE(%s = %s, false)", number, right)
			case "!=", "<>":
				replacement = fmt.Sprintf("COALESCE(%s <> %s, true)", number, right)
			default:
				replacement = fmt.Sprintf("(CASE WHEN %s IS NULL OR %s IS NULL THEN NULL ELSE COALESCE(%s %s %s, false) END)",
					left, right, number, op, right)
			}
		case isNumber(left) && isText(right):
			replacement = fmt.Sprintf("(%s %s %s(%s))", left, op, v1StrictNumberFunc, right)
		default:
			continue
		}
		out.WriteString(skeleton[last:m[0]])
		out.WriteString(replacement)
		last = m[1]
	}
	out.WriteString(skeleton[last:])
	return out.String()
}

// rewriteTextOrderings answers <, >, <= and >= between two texts the way qlbridge
// does: it has no ordering for text and answers with an error value, which an IFEL
// takes as true, a result column holds as a null, and an AND or OR over it turns
// into no value whatever its other operand. Where either text is a null there is no
// value. So the comparison becomes an empty text (an IFEL's then branch, a null
// result), guarded for nulls, and an AND / OR operand becomes a text literal, which
// rewriteTextLogicOperands then answers for the whole AND / OR.
func rewriteTextOrderings(skeleton string, columnTypeMap map[string]types.CellDataType, literals []string) (string, []string) {
	isText := func(operand string) bool {
		k := operandKind(operand, columnTypeMap, literals)
		return k == kindText || k == kindEmptyText
	}
	var out strings.Builder
	last := 0
	for _, m := range simpleComparisonRe.FindAllStringSubmatchIndex(skeleton, -1) {
		before := strings.TrimRight(skeleton[:m[0]], " \t\n")
		after := strings.TrimLeft(skeleton[m[1]:], " \t\n")
		if bindsTighterThanComparison(before, after) {
			continue
		}
		left, op, right := skeleton[m[2]:m[3]], skeleton[m[4]:m[5]], skeleton[m[6]:m[7]]
		if op == "=" || op == "!=" || op == "<>" || !isText(left) || !isText(right) {
			continue
		}
		out.WriteString(skeleton[last:m[0]])
		if hasBoolKeywordSuffix(before) || hasBoolKeywordPrefix(after) {
			literals = append(literals, "'?'")
			out.WriteString(fmt.Sprintf("\x00L%d\x00", len(literals)-1))
		} else {
			literals = append(literals, "''")
			out.WriteString(fmt.Sprintf("(CASE WHEN %s IS NULL OR %s IS NULL THEN NULL ELSE \x00L%d\x00 END)",
				left, right, len(literals)-1))
		}
		last = m[1]
	}
	out.WriteString(skeleton[last:])
	return out.String(), literals
}

// simpleModulusRe matches % between two simple operands.
var simpleModulusRe = regexp.MustCompile(`(` + duckSimpleOperand + `)\s*%\s*(` + duckSimpleOperand + `)`)

// rewriteModulus gives % v1's answer: qlbridge truncates a float operand to an
// integer before taking the remainder (1.5 % 2 is 1), where DuckDB's % over a
// float keeps the fraction. A text operand is read as a number the way v1 reads
// it on that side (see rewriteTextNumberComparisons).
func rewriteModulus(skeleton string, columnTypeMap map[string]types.CellDataType) string {
	asNumber := func(operand, readText string) string {
		if identOperandRe.MatchString(operand) && columnTypeMap[unquoteDuckIdentifier(operand)] == types.StringType {
			return readText + "(" + operand + ")"
		}
		return operand
	}
	return simpleModulusRe.ReplaceAllStringFunc(skeleton, func(match string) string {
		g := simpleModulusRe.FindStringSubmatch(match)
		return fmt.Sprintf("%smod(%s, %s)", newColumnFuncPrefix,
			asNumber(g[1], v1NumberFunc), asNumber(g[2], v1StrictNumberFunc))
	})
}

// duckModulus is v1's %: two integers keep DuckDB's integer remainder (the sign
// of the dividend, as Go's), anything else is truncated to integers first.
const duckModulus = `CREATE MACRO ` + newColumnFuncPrefix + `mod(a, b) AS CASE
	WHEN typeof(a) IN ('FLOAT', 'DOUBLE') OR typeof(a) LIKE 'DECIMAL%' OR typeof(b) IN ('FLOAT', 'DOUBLE') OR typeof(b) LIKE 'DECIMAL%'
		THEN CAST(CAST(trunc(try_cast(a AS DOUBLE)) AS BIGINT) % CAST(trunc(try_cast(b AS DOUBLE)) AS BIGINT) AS DOUBLE)
	ELSE a % b END`

// ifelKindSkeleton turns a statement skeleton that is an IFEL tree, after
// rewriteIfelBranches, into the same tree with each branch replaced by a literal
// holding its kind label, and reports whether the branches have more than one
// kind. A branch the translator cannot type gets no label (a null): its rows keep
// the column's own type.
func ifelKindSkeleton(skeleton string, columnTypeMap map[string]types.CellDataType, literals []string) (string, []string, bool) {
	seen := map[string]bool{}
	var kindOf func(expr string) string
	kindOf = func(expr string) string {
		expr = strings.TrimSpace(expr)
		lower := strings.ToLower(expr)
		if inner, ok := wholeCallArgs(expr, newColumnFuncPrefix+"text"); ok {
			return kindOf(inner)
		}
		if strings.HasPrefix(lower, "cast(epoch_ms(") {
			return kindLiteral(&literals, seen, kindLabelTime)
		}
		if inner, ok := wholeCallArgs(expr, "ifel"); ok {
			if parts := splitStatements(inner); len(parts) == 3 {
				return "ifel(" + parts[0] + ", " + kindOf(parts[1]) + ", " + kindOf(parts[2]) + ")"
			}
		}
		if strings.HasPrefix(lower, "cast(") && strings.HasSuffix(lower, " as double)") {
			return kindOf(expr[len("cast(") : len(expr)-len(" AS DOUBLE)")])
		}
		label := ""
		switch operandKind(expr, columnTypeMap, literals) {
		case kindText:
			label = kindLabelText
		case kindTemporal:
			label = kindLabelTime
		case kindBool:
			label = kindLabelBool
		case kindNumber:
			label = numberKindLabel(expr, columnTypeMap)
		}
		if label == "" {
			return "NULL"
		}
		return kindLiteral(&literals, seen, label)
	}
	trimmed := strings.TrimSpace(skeleton)
	if _, ok := wholeCallArgs(trimmed, "ifel"); !ok {
		return skeleton, literals, false
	}
	kinds := kindOf(trimmed)
	return kinds, literals, len(seen) > 1
}

// wholeCallArgs returns the arguments of expr when expr is one call to name, in
// any case, and nothing else.
func wholeCallArgs(expr string, name string) (string, bool) {
	if len(expr) <= len(name) || !strings.EqualFold(expr[:len(name)], name) || expr[len(name)] != '(' {
		return "", false
	}
	closing, ok := matchParen(expr, len(name))
	if !ok || closing != len(expr)-1 {
		return "", false
	}
	return expr[len(name)+1 : closing], true
}

// kindLiteral appends a literal holding label and returns its placeholder.
func kindLiteral(literals *[]string, seen map[string]bool, label string) string {
	seen[label] = true
	*literals = append(*literals, "'"+label+"'")
	return fmt.Sprintf("\x00L%d\x00", len(*literals)-1)
}

// numberKindLabel is the type v1 holds a number branch in: an integer literal or
// an integer column as a Long, anything else - a decimal literal, a float column,
// a calculation - as a Double.
func numberKindLabel(expr string, columnTypeMap map[string]types.CellDataType) string {
	if identOperandRe.MatchString(expr) {
		switch columnTypeMap[unquoteDuckIdentifier(expr)] {
		case types.IntType, types.LongType:
			return kindLabelLong
		}
		return kindLabelDouble
	}
	if integerLiteralRe.MatchString(expr) {
		return kindLabelLong
	}
	return kindLabelDouble
}

var integerLiteralRe = regexp.MustCompile(`^-?\d+$`)
