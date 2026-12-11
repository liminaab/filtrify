package filtrify_test

import (
	"fmt"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/liminaab/filtrify"
	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/test"
	"github.com/liminaab/filtrify/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// rowKey is the key the row-key tests give row i: "row-<i>", and none for
// every fifth row, so a row without a key is covered too.
func rowKey(prefix string, i int) *string {
	if i%5 == 4 {
		return nil
	}
	k := fmt.Sprintf("%s-%d", prefix, i)
	return &k
}

func keyedv1(t *testing.T, raw [][]string, prefix string) *types.DataSet {
	t.Helper()
	ds, err := filtrify.ConvertToTypedData(raw, true, true, true)
	require.NoError(t, err)
	for i := range ds.Rows {
		ds.Rows[i].Key = rowKey(prefix, i)
	}
	return ds
}

func keyedv2(t *testing.T, raw [][]string, prefix string) *types.DataSetv2 {
	t.Helper()
	plain, err := filtrify.ConvertToTypedDatav2(raw, true, true, true)
	require.NoError(t, err)
	defer plain.Release()
	keys := make([]*string, plain.NumRows())
	for i := range keys {
		keys[i] = rowKey(prefix, i)
	}
	ds, err := plain.WithRowKeys(keys)
	require.NoError(t, err)
	return ds
}

func keyStrings(keys []*string) []string {
	out := make([]string, len(keys))
	for i, k := range keys {
		if k == nil {
			out[i] = "<nil>"
			continue
		}
		out[i] = *k
	}
	return out
}

// assertRowKeysLikeV1 runs steps over raw through Transform and Transformv2,
// with the same row keys on both inputs (and on the other sets, whose keys must
// not show up anywhere), and requires:
//   - every v2 result row to carry the key the v1 result row carries - nil
//     where v1 has none, and no key column at all where no v1 row has a key;
//   - the key column, when there is one, to be the last column;
//   - the v2 user data to be exactly what the same steps give without keys.
//
// It returns the v2 result, which the caller releases.
func assertRowKeysLikeV1(t *testing.T, raw [][]string, steps []*types.TransformationStep, others map[string][][]string) *types.DataSetv2 {
	t.Helper()

	otherv1 := make(map[string]*types.DataSet, len(others))
	otherv2 := make(map[string]*types.DataSetv2, len(others))
	plainOther := make(map[string]*types.DataSetv2, len(others))
	for name, data := range others {
		otherv1[name] = keyedv1(t, data, "right")
		otherv2[name] = keyedv2(t, data, "right")
		ds, err := filtrify.ConvertToTypedDatav2(data, true, true, true)
		require.NoError(t, err)
		plainOther[name] = ds
	}
	defer func() {
		for name := range others {
			otherv2[name].Release()
			plainOther[name].Release()
		}
	}()

	outv1, err := filtrify.Transform(keyedv1(t, raw, "row"), steps, otherv1)
	require.NoError(t, err)

	in := keyedv2(t, raw, "row")
	defer in.Release()
	out, err := filtrify.Transformv2(in, steps, otherv2)
	require.NoError(t, err)

	want := make([]*string, len(outv1.Rows))
	anyKey := false
	for i, r := range outv1.Rows {
		want[i] = r.Key
		anyKey = anyKey || r.Key != nil
	}
	switch {
	case len(want) == 0:
		// no rows to compare - and an empty v1 result cannot tell whether
		// the step would have kept its rows' keys
		assert.Len(t, out.RowKeys(), 0)
	case anyKey:
		assert.Equal(t, keyStrings(want), keyStrings(out.RowKeys()), "row keys differ from v1")
		last := out.Column(int(out.NumCols()) - 1)
		assert.Equal(t, types.RowKeyColumnName, last.Name(), "the row key column is not the last one")
		assert.Equal(t, arrow.BinaryTypes.String, last.DataType())
	default:
		assert.False(t, out.HasRowKeys(), "v1 has no row keys here, v2 still carries them")
	}

	plainIn, err := filtrify.ConvertToTypedDatav2(raw, true, true, true)
	require.NoError(t, err)
	defer plainIn.Release()
	plainOut, err := filtrify.Transformv2(plainIn, steps, plainOther)
	require.NoError(t, err)
	defer plainOut.Release()

	user := out.WithoutRowKeys()
	defer user.Release()
	if !assert.True(t, user.Schema().Equal(plainOut.Schema()), "row keys changed the schema:\n%s\nvs\n%s", user.Schema(), plainOut.Schema()) {
		return out
	}
	assert.True(t, array.TableEqual(user, plainOut), "row keys changed the data")
	return out
}

func stepOf(op types.TransformationOperatorType, config string) *types.TransformationStep {
	return &types.TransformationStep{Operator: op, Configuration: config}
}

// keyedPipeline is TestTransformv2DoesNotLeak's pipeline, without its last
// (aggregating) step: every step keeps its rows' keys.
var keyedPipeline = []*types.TransformationStep{
	stepOf(types.Filter, `{"filterCriteria":{"criteria":{"field":"Quantity","operator":">","value":"0"}}}`),
	stepOf(types.NewColumn, "{\"statement\": \"MULTIPLY(`Quantity`, 2) AS `Double`\"}"),
	stepOf(types.NewColumn, "{\"statement\": \"CONCAT(`Instrument name`, '-', `Instrument Type`) AS `Label`\"}"),
	stepOf(types.Sort, `{"orderBy":[{"columnName":"Double","ascending":false}]}`),
	stepOf(types.Lookup, `{"targetDataset":"right","columns":[{"left":"Instrument name","right":"Instrument name"}],"targetDatasetFilters":{"Region":{"value":"Europe","filter":"{\"filterCriteria\":{\"criteria\":{\"field\":\"Region\",\"operator\":\"=\",\"value\":\"Europe\"}}}"}}}`),
	stepOf(types.MappedValue, `{"mappedColumnName":"Instrument Type","newColumnName":"Mapped","targetData":[["Equity","EQ"],["Bill","BL"]]}`),
	stepOf(types.CumulativeSum, `{"column":"Quantity","newColumnName":"Running"}`),
	stepOf(types.JSON, `{"fields":["Label","Mapped"],"targetFieldName":"Obj"}`),
	stepOf(types.ChangeColumnType, `{"columns":{"Double":{"targetType":3}}}`),
	stepOf(types.RenameColumn, `{"columns":{"Double":"Twice","Running":"Total"}}`),
	stepOf(types.RemoveColumn, `{"columns":["Exposure %","Twice"]}`),
}

var keyedRight = [][]string{
	{"Instrument name", "Region"},
	{"ERIC B SS Equity", "Europe"},
	{"AMZN US Equity", "America"},
}

// TestRowKeysMatchV1 runs every operator, and pipelines of them, over keyed
// data through v1 and v2 and compares the keys row by row.
func TestRowKeysMatchV1(t *testing.T) {
	right := map[string][][]string{"right": keyedRight}
	for name, tc := range map[string]struct {
		steps  []*types.TransformationStep
		others map[string][][]string
	}{
		"filter":               {steps: keyedPipeline[:1]},
		"filter matching none": {steps: []*types.TransformationStep{stepOf(types.Filter, `{"filterCriteria":{"criteria":{"field":"Quantity","operator":">","value":"1000000000"}}}`)}},
		"new column":           {steps: keyedPipeline[1:2]},
		"new column aggregate": {steps: []*types.TransformationStep{stepOf(types.NewColumn, "{\"statement\": \"SUMX(`Quantity`) AS `Total`\"}")}},
		// the sort only makes the comparison possible: a group-by statement's
		// groups come back in no particular order
		"new column group by": {steps: []*types.TransformationStep{
			stepOf(types.NewColumn, "{\"statement\": \"SUMX(`Quantity`) AS `Total`\", \"groupby\": \"Instrument Type\"}"),
			stepOf(types.Sort, `{"orderBy":[{"columnName":"Total","ascending":true}]}`),
		}},
		"sort":                  {steps: []*types.TransformationStep{stepOf(types.Sort, `{"orderBy":[{"columnName":"Quantity","ascending":true}]}`)}},
		"sort descending":       {steps: []*types.TransformationStep{stepOf(types.Sort, `{"orderBy":[{"columnName":"Market Value (Base)","ascending":false}]}`)}},
		"lookup":                {steps: keyedPipeline[4:5], others: right},
		"mapped value embedded": {steps: keyedPipeline[5:6]},
		"mapped value dataset": {steps: []*types.TransformationStep{stepOf(types.MappedValue, `{"mappedColumnName":"Instrument Type","newColumnName":"Mapped","targetDataset":"map"}`)},
			others: map[string][][]string{"map": {{"Key", "Value"}, {"Equity", "EQ"}, {"Bill", "BL"}}}},
		"cumulative sum":     {steps: keyedPipeline[6:7]},
		"json":               {steps: []*types.TransformationStep{stepOf(types.JSON, `{"fields":["Instrument Type","Instrument name"],"targetFieldName":"Obj"}`)}},
		"change column type": {steps: []*types.TransformationStep{stepOf(types.ChangeColumnType, `{"columns":{"Quantity":{"targetType":4}}}`)}},
		"rename column":      {steps: []*types.TransformationStep{stepOf(types.RenameColumn, `{"columns":{"Quantity":"Q","Instrument Type":"Quantity"}}`)}},
		"remove column":      {steps: []*types.TransformationStep{stepOf(types.RemoveColumn, `{"columns":["Quantity","Market Value (Base)"]}`)}},
		"aggregate":          {steps: []*types.TransformationStep{stepOf(types.Aggregate, `{"groupby":["Instrument Type"],"select":[{"columns":["Quantity"],"method":"sumx"}]}`)}},
		"group by":           {steps: []*types.TransformationStep{stepOf(types.GroupBy, `{"groupby":["Instrument Type"],"select":[{"columns":["Quantity"],"method":"sumx"}]}`)}},
		"pipeline":           {steps: keyedPipeline, others: right},
		"pipeline then aggregate": {steps: append(append([]*types.TransformationStep{}, keyedPipeline...),
			stepOf(types.Aggregate, `{"groupby":["Instrument Type"],"select":[{"columns":["Quantity"],"method":"sumx"}]}`)), others: right},
		"group by then filter": {steps: []*types.TransformationStep{
			stepOf(types.GroupBy, `{"groupby":["Instrument Type"],"select":[{"columns":["Quantity"],"method":"sumx"}]}`),
			keyedPipeline[0],
		}},
	} {
		t.Run(name, func(t *testing.T) {
			out := assertRowKeysLikeV1(t, test.UAT1TestDataFormatted, tc.steps, tc.others)
			out.Release()
		})
	}
}

// TestRowKeysAreNotUserData checks that no configuration can reach the row key
// column: naming it is naming a column that does not exist (an error, or
// nothing to do, the way the operator treats any unknown column), and no step
// can make a user column of that name.
func TestRowKeysAreNotUserData(t *testing.T) {
	key := types.RowKeyColumnName
	for name, tc := range map[string]struct {
		step    *types.TransformationStep
		wantErr string
	}{
		"filter on it":            {step: stepOf(types.Filter, `{"filterCriteria":{"criteria":{"field":"`+key+`","operator":"=","value":"row-1"}}}`), wantErr: "no such column"},
		"sort by it":              {step: stepOf(types.Sort, `{"orderBy":[{"columnName":"`+key+`","ascending":false}]}`)},
		"remove it":               {step: stepOf(types.RemoveColumn, `{"columns":["`+key+`"]}`)},
		"rename it":               {step: stepOf(types.RenameColumn, `{"columns":{"`+key+`":"Key"}}`)},
		"rename onto it":          {step: stepOf(types.RenameColumn, `{"columns":{"Quantity":"`+key+`"}}`), wantErr: "reserved"},
		"change its type":         {step: stepOf(types.ChangeColumnType, `{"columns":{"`+key+`":{"targetType":2}}}`)},
		"new column from it":      {step: stepOf(types.NewColumn, "{\"statement\": \"`"+key+"` AS `Key`\"}"), wantErr: key},
		"new column named it":     {step: stepOf(types.NewColumn, "{\"statement\": \"`Quantity` AS `"+key+"`\"}"), wantErr: "reserved"},
		"group by it":             {step: stepOf(types.GroupBy, `{"groupby":["`+key+`"],"select":[{"columns":["Quantity"],"method":"sumx"}]}`), wantErr: key},
		"aggregate it":            {step: stepOf(types.Aggregate, `{"groupby":["Instrument Type"],"select":[{"columns":["`+key+`"],"method":"first"}]}`), wantErr: key},
		"aggregate into it":       {step: stepOf(types.Aggregate, `{"groupby":["`+key+`"],"select":[{"columns":["Quantity"],"method":"sumx"}]}`), wantErr: key},
		"cumulative sum of it":    {step: stepOf(types.CumulativeSum, `{"column":"`+key+`","newColumnName":"Running"}`), wantErr: key},
		"cumulative sum named it": {step: stepOf(types.CumulativeSum, `{"column":"Quantity","newColumnName":"`+key+`"}`), wantErr: "reserved"},
		"json field":              {step: stepOf(types.JSON, `{"fields":["`+key+`","Quantity"],"targetFieldName":"Obj"}`)},
		"json named it":           {step: stepOf(types.JSON, `{"fields":["Quantity"],"targetFieldName":"`+key+`"}`), wantErr: "reserved"},
		"map it":                  {step: stepOf(types.MappedValue, `{"mappedColumnName":"`+key+`","newColumnName":"Mapped","targetData":[["row-1","one"]]}`), wantErr: key},
		"look it up":              {step: stepOf(types.Lookup, `{"targetDataset":"right","columns":[{"left":"`+key+`","right":"Instrument name"}]}`), wantErr: key},
		"look up by it":           {step: stepOf(types.Lookup, `{"targetDataset":"right","columns":[{"left":"Instrument name","right":"`+key+`"}]}`), wantErr: key},
	} {
		t.Run(name, func(t *testing.T) {
			in := keyedv2(t, test.UAT1TestDataFormatted, "row")
			defer in.Release()
			right := keyedv2(t, keyedRight, "right")
			defer right.Release()

			out, err := filtrify.Transformv2(in, []*types.TransformationStep{tc.step}, map[string]*types.DataSetv2{"right": right})
			if tc.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.wantErr)
				return
			}
			require.NoError(t, err)
			defer out.Release()

			// the keys are where they were, in their order, and still keys
			assert.Equal(t, keyStrings(in.RowKeys()), keyStrings(out.RowKeys()))
			last := out.Column(int(out.NumCols()) - 1)
			assert.Equal(t, key, last.Name())
			assert.Equal(t, arrow.BinaryTypes.String, last.DataType())
			names := make(map[string]int)
			for i := range out.NumCols() {
				names[out.Column(int(i)).Name()]++
			}
			assert.Equal(t, 1, names[key])

			if obj := out.GetColumn("Obj"); obj != nil {
				for _, r := range rowsOf(t, out).Rows {
					assert.NotContains(t, r.GetColumn("Obj").CellValue.StringValue, key)
				}
			}
		})
	}
}

// TestLookupDropsRightRowKeys checks that the right-hand side's keys are
// neither brought along (prefixed or not) nor taking the left rows' place.
func TestLookupDropsRightRowKeys(t *testing.T) {
	for _, removePrefix := range []bool{false, true} {
		in := keyedv2(t, test.UAT1TestDataFormatted, "row")
		right := keyedv2(t, keyedRight, "right")
		out, err := filtrify.Transformv2(in, []*types.TransformationStep{stepOf(types.Lookup,
			fmt.Sprintf(`{"targetDataset":"right","columns":[{"left":"Instrument name","right":"Instrument name"}],"removeRightDatasetPrefix":%v}`, removePrefix))},
			map[string]*types.DataSetv2{"right": right})
		require.NoError(t, err)
		for i := range out.NumCols() {
			name := out.Column(int(i)).Name()
			if name != types.RowKeyColumnName {
				assert.NotContains(t, name, types.RowKeyColumnName)
			}
		}
		assert.Equal(t, keyStrings(in.RowKeys()), keyStrings(out.RowKeys()))
		out.Release()
		in.Release()
		right.Release()
	}
}

func TestRowKeysAPI(t *testing.T) {
	plain, err := filtrify.ConvertToTypedDatav2(test.UAT1TestDataFormatted, true, true, true)
	require.NoError(t, err)
	defer plain.Release()
	n := int(plain.NumRows())

	assert.False(t, plain.HasRowKeys())
	assert.Nil(t, plain.RowKeys())

	_, err = plain.WithRowKeys(make([]*string, n+1))
	assert.ErrorContains(t, err, "row keys")

	keys := make([]*string, n)
	for i := range keys {
		keys[i] = rowKey("row", i)
	}
	keyed, err := plain.WithRowKeys(keys)
	require.NoError(t, err)
	defer keyed.Release()
	assert.Equal(t, keyStrings(keys), keyStrings(keyed.RowKeys()))
	assert.Equal(t, plain.NumCols()+1, keyed.NumCols())

	t.Run("replace", func(t *testing.T) {
		other := make([]*string, n)
		other[0] = rowKey("new", 0)
		again, err := keyed.WithRowKeys(other)
		require.NoError(t, err)
		defer again.Release()
		assert.Equal(t, keyStrings(other), keyStrings(again.RowKeys()))
		assert.Equal(t, keyed.NumCols(), again.NumCols())
	})

	t.Run("without", func(t *testing.T) {
		user := keyed.WithoutRowKeys()
		defer user.Release()
		assert.True(t, array.TableEqual(plain, user))
		same := plain.WithoutRowKeys()
		defer same.Release()
		assert.True(t, array.TableEqual(plain, same))
	})

	t.Run("of", func(t *testing.T) {
		carried, err := plain.WithRowKeysOf(keyed)
		require.NoError(t, err)
		defer carried.Release()
		assert.Equal(t, keyStrings(keys), keyStrings(carried.RowKeys()))
		none, err := keyed.WithRowKeysOf(plain)
		require.NoError(t, err)
		defer none.Release()
		assert.False(t, none.HasRowKeys())

		short, err := filtrify.ConvertToTypedDatav2(test.UAT1TestDataFormatted[:2], true, true, true)
		require.NoError(t, err)
		defer short.Release()
		_, err = short.WithRowKeysOf(keyed)
		assert.Error(t, err)
	})

	t.Run("add columns keeps the key last", func(t *testing.T) {
		added, err := keyed.AddConstantColumn("Extra", "x", arrow.BinaryTypes.String)
		require.NoError(t, err)
		defer added.Release()
		assert.Equal(t, "Extra", added.Column(int(added.NumCols())-2).Name())
		assert.Equal(t, types.RowKeyColumnName, added.Column(int(added.NumCols())-1).Name())
		assert.Equal(t, keyStrings(keys), keyStrings(added.RowKeys()))

		_, err = plain.AddConstantColumn(types.RowKeyColumnName, "x", arrow.BinaryTypes.String)
		assert.ErrorContains(t, err, "reserved")
	})

	t.Run("parquet", func(t *testing.T) {
		b, err := keyed.SerializeToParquet()
		require.NoError(t, err)
		back, err := types.NewDataSetFromParquet(b)
		require.NoError(t, err)
		defer back.Release()
		assert.True(t, back.HasRowKeys())
		assert.Equal(t, keyStrings(keys), keyStrings(back.RowKeys()))
		// and they are keys again: an operator treats them as such
		out, err := filtrify.Transformv2(back, keyedPipeline[:4], nil)
		require.NoError(t, err)
		defer out.Release()
		want, err := filtrify.Transformv2(keyed, keyedPipeline[:4], nil)
		require.NoError(t, err)
		defer want.Release()
		assert.Equal(t, keyStrings(want.RowKeys()), keyStrings(out.RowKeys()))
	})

	t.Run("migrate from v1", func(t *testing.T) {
		v1 := keyedv1(t, test.UAT1TestDataFormatted, "row")
		migrated, err := conversion.MigrateToV2(v1)
		require.NoError(t, err)
		defer migrated.Release()
		assert.Equal(t, keyStrings(keys), keyStrings(migrated.RowKeys()))
		user := migrated.WithoutRowKeys()
		defer user.Release()
		assert.Equal(t, plain.NumCols(), user.NumCols())

		unkeyed, err := filtrify.ConvertToTypedData(test.UAT1TestDataFormatted, true, true, true)
		require.NoError(t, err)
		migrated2, err := conversion.MigrateToV2(unkeyed)
		require.NoError(t, err)
		defer migrated2.Release()
		assert.False(t, migrated2.HasRowKeys())
	})
}

// TestRowKeysStayWithTheirRows puts each row's number in a column and its key,
// over enough rows that DuckDB works in parallel, and checks after every kind of
// step that each key is still next to its own row.
func TestRowKeysStayWithTheirRows(t *testing.T) {
	const n = 50000
	raw := make([][]string, 0, n+1)
	raw = append(raw, []string{"n", "group", "text"})
	for i := range n {
		raw = append(raw, []string{fmt.Sprint(i), fmt.Sprint(i % 7), fmt.Sprintf("t%d", (i*7919)%n)})
	}
	plain, err := filtrify.ConvertToTypedDatav2(raw, true, true, true)
	require.NoError(t, err)
	defer plain.Release()
	keys := make([]*string, n)
	for i := range keys {
		k := fmt.Sprintf("k%d", i)
		keys[i] = &k
	}
	in, err := plain.WithRowKeys(keys)
	require.NoError(t, err)
	defer in.Release()

	for name, steps := range map[string][]*types.TransformationStep{
		"filter":         {stepOf(types.Filter, `{"filterCriteria":{"criteria":{"field":"group","operator":"!=","value":"3"}}}`)},
		"new column":     {stepOf(types.NewColumn, "{\"statement\": \"MULTIPLY(`n`, 2) AS `twice`\"}")},
		"new column agg": {stepOf(types.NewColumn, "{\"statement\": \"SUMX(`n`) AS `total`\"}")},
		"sort":           {stepOf(types.Sort, `{"orderBy":[{"columnName":"text","ascending":true}]}`)},
		"cumulative sum": {stepOf(types.CumulativeSum, `{"column":"n","newColumnName":"running"}`)},
		"chain": {
			stepOf(types.Sort, `{"orderBy":[{"columnName":"text","ascending":false}]}`),
			stepOf(types.Filter, `{"filterCriteria":{"criteria":{"field":"group","operator":"<","value":"5"}}}`),
			stepOf(types.NewColumn, "{\"statement\": \"PLUS(`n`, 1) AS `next`\"}"),
			stepOf(types.ChangeColumnType, `{"columns":{"group":{"targetType":4}}}`),
			stepOf(types.JSON, `{"fields":["group"],"targetFieldName":"obj"}`),
		},
	} {
		t.Run(name, func(t *testing.T) {
			out, err := filtrify.Transformv2(in, steps, nil)
			require.NoError(t, err)
			defer out.Release()
			require.True(t, out.HasRowKeys())
			got := out.RowKeys()
			i := 0
			for v := range out.ValuesByName[int32]("n") {
				require.NotNil(t, got[i])
				require.Equal(t, fmt.Sprintf("k%d", *v), *got[i], "row %d", i)
				i++
			}
			require.Equal(t, int(out.NumRows()), i)
		})
	}
}
