//go:build duckdb_arrow

package filtrify_test

import (
	"testing"

	"github.com/liminaab/filtrify"
	"github.com/liminaab/filtrify/conversion"
	"github.com/liminaab/filtrify/types"
	"github.com/stretchr/testify/require"
)

// mirabellaPositions is POSITIONS driver data of prod projects 4 "ACA Mirabella
// Positions" and 91 "AlphaTerra Positions", cut to the columns their price,
// quantity and exposure steps read: an FX forward, equities in USD and GBP, a
// total return swap and a bond.
var mirabellaPositions = [][]string{
	{"InstrumentFields.InstrumentClass", "InstrumentFields.InstrumentType", "InstrumentFields.Currency",
		"ValuationFields.AcquiredPriceAverageBalance", "ValuationFields.QuotedPrice",
		"ExposureFields.FxExposureLocal", "ExposureFields.ExposureNetLocal", "PositionFields.Quantity"},
	{"FX (Spot/Forward)", "FX Forward", "USD", "157.645109", "161.57547", "1250000.5", "0", "0"},
	{"Equity", "Exchange Traded Fund", "USD", "86.92", "2.135", "-113189.99999999999", "-113189.99999999999", "-1400"},
	{"Equity", "Common Stock", "GBP", "40.1", "43.66", "5000.25", "5000.25", "120"},
	{"Swap", "Total Return Swap", "USD", "1013.721", "646.1271", "-15806.537699999993", "27783.465300000003", "43"},
	{"Bond", "Zero Coupon Bond", "EUR", "98.396445333", "68.86", "23740822.79136691", "23740822.79136691", "24000000"},
}

func mirabellaChangeTypeStep(config string) *types.TransformationStep {
	return &types.TransformationStep{Operator: types.ChangeColumnType, Configuration: config}
}

// TestTransformv2MirabellaPriceChain runs the steps of prod projects 4 and 91 that
// build Price, Quantity and Exposure Local, verbatim, through v1 and v2 and
// requires v1's rows. _Price is an IFEL whose FX branch is text (the price
// already written with 6 decimals) and whose other branches are numbers; v1 keeps
// each row's own type, so the ChangeColumnType to String with 6 decimals that
// follows writes every number row with 6 decimals ("0.021350"). v2 gives the IFEL
// one text column, and the ChangeColumnType then leaves the number rows as they
// were rendered ("0.021349999999999997") - 592 of 1787 rows of project 4's file.
func TestTransformv2MirabellaPriceChain(t *testing.T) {
	steps := []*types.TransformationStep{
		// step 13
		mirabellaChangeTypeStep(`{"columns":{"PositionFields.Quantity":{"targetType":3,"stringNumericConfiguration":{"decimalSymbol":".","thousandSeperator":"","numberOfDecimals":2}}}}`),
		// step 23
		mirabellaChangeTypeStep(`{"columns":{"ExposureFields.ExposureNetLocal":{"targetType":3,"stringNumericConfiguration":{"decimalSymbol":".","thousandSeperator":"","numberOfDecimals":2}}}}`),
		// step 36
		mirabellaChangeTypeStep(`{"columns":{"ValuationFields.AcquiredPriceAverageBalance":{"targetType":3,"stringNumericConfiguration":{"decimalSymbol":".","thousandSeperator":"","numberOfDecimals":6}}}}`),
		// step 37
		newColumnStep(t, "IFEL(`InstrumentFields.InstrumentClass`==\"FX (Spot/Forward)\",`ExposureFields.FxExposureLocal`,`ExposureFields.ExposureNetLocal`)\n\n AS `Exposure Local`"),
		// step 43
		newColumnStep(t, "IFEL(`InstrumentFields.InstrumentClass`==\"FX (Spot/Forward)\",`ExposureFields.FxExposureLocal`,`PositionFields.Quantity`) AS `_Quantity`"),
		// step 44
		newColumnStep(t, "IFEL(`InstrumentFields.InstrumentClass`==\"FX (Spot/Forward)\",`ValuationFields.AcquiredPriceAverageBalance`,IFEL(`InstrumentFields.InstrumentType`!=\"Total Return Swap\" AND `InstrumentFields.Currency`=\"GBP\",`ValuationFields.QuotedPrice`,MULTIPLY(`ValuationFields.QuotedPrice`,0.01))) AS `_Price`"),
		// step 45
		mirabellaChangeTypeStep(`{"columns":{"_Price":{"targetType":3,"stringNumericConfiguration":{"decimalSymbol":".","thousandSeperator":"","numberOfDecimals":6}}}}`),
	}

	v1In, err := conversion.ConvertToTypedData(mirabellaPositions, true, true, nil, true)
	require.NoError(t, err)
	v2In, err := conversion.ConvertToTypedDatav2(mirabellaPositions, true, true, nil, true)
	require.NoError(t, err)
	defer v2In.Release()

	outV1, err := filtrify.Transform(v1In, steps, nil)
	require.NoError(t, err, "v1")
	outV2, err := filtrify.Transformv2(v2In, steps, nil)
	require.NoError(t, err, "v2")
	defer outV2.Release()

	require.Equal(t, renderRows(outV1), renderRows(rowsOf(t, outV2)))
}
