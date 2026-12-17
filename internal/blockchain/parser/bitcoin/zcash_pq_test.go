package bitcoin

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/coinbase/chainstorage/internal/blockchain/parser/internal"
	"github.com/coinbase/chainstorage/internal/utils/testutil"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

// Owners of PQ outputs in the fixture blocks: format 0, scheme 1, commitment.
const (
	zcashPqOwner3685001a = "00011d1e51c3f7c631bf5d962e69bffa3c4327656f493d2b98395cec135580146255"
	zcashPqOwner3685001b = "00010e94158ae8b32f9c09a3d919f949ece807d0d5a6a00bd20b5e8d4fff10e2a29c"
	zcashPqOwner3685005a = "00013bc4f4e4c70aa1bd440fa165b98b6d55a9d05250052ec6675a069de19901190a"
	zcashPqOwner3685005b = "0001c53acae41809697f82991674a4cc0c103f3580bfc6252fb63a4c173cc3488d6b"
	zcashPqOwner3685239  = "000163b2900f2c1a3c633678d4a7edf0c2d5689184e90b802b8c6a678e78a7c5d0b7"
)

func zcashPqOutput(index, value uint64, owner string) *api.BitcoinTransactionOutput {
	return &api.BitcoinTransactionOutput{
		Index:           index,
		Value:           value,
		ScriptPublicKey: &api.BitcoinScriptPublicKey{Hex: owner, Type: "pq_scripthash", Address: owner},
	}
}

func zcashTransactionByID(t *testing.T, transactions []*api.BitcoinTransaction, id string) *api.BitcoinTransaction {
	t.Helper()
	for _, transaction := range transactions {
		if transaction.TransactionId == id {
			return transaction
		}
	}
	require.FailNow(t, "transaction not found", id)
	return nil
}

func TestZcashNativeParser_PqOutputs(t *testing.T) {
	require := testutil.Require(t)
	transactions := parseZcashBothWays(t, loadZcashBlock(t, 3685001))

	var keptIndexes []uint64
	for _, transaction := range transactions {
		keptIndexes = append(keptIndexes, transaction.Index)
	}
	// 3 and 4 shield transparent value and stay dropped.
	require.Equal([]uint64{0, 1, 2}, keptIndexes)

	// A transparent input pays a transparent output and a PQ output.
	transaction := zcashTransactionByID(t, transactions, "5ac45d17ec2b68b8ec9f362bb053cce8593bcac37a219d961e9b864026eb2d29")
	require.Equal(uint64(3), transaction.OutputCount)
	require.Equal(zcashPqOutput(2, 1000000, zcashPqOwner3685001a), transaction.Outputs[2])
	require.Equal(uint64(15169507), transaction.InputValue)
	require.Equal(uint64(15164507), transaction.OutputValue)
	require.Equal(uint64(5000), transaction.Fee)

	// Shielded value pays a PQ output: no input of either kind.
	transaction = zcashTransactionByID(t, transactions, "afe8cdeb965b6a7aef88179a01362733fa829e13aefb609edd8c7f650f1db920")
	require.False(transaction.IsCoinbase)
	require.Empty(transaction.Inputs)
	require.Equal([]*api.BitcoinTransactionOutput{zcashPqOutput(0, 2000000, zcashPqOwner3685001b)}, transaction.Outputs)
	require.Zero(transaction.InputValue)
	require.Equal(uint64(2000000), transaction.OutputValue)
	require.Equal(uint64(4000), transaction.Fee)
}

func TestZcashNativeParser_PqInputs(t *testing.T) {
	require := testutil.Require(t)

	// Two PQ inputs of one owner pay a transparent output.
	transactions := parseZcashBothWays(t, loadZcashBlock(t, 3685239))
	transaction := zcashTransactionByID(t, transactions, "ef077d5e1faa970f4f8bbdf5b560e0fb8a9b3048a0d38c51a942249725c0f9a0")
	require.Len(transaction.Inputs, 2)
	for i, expected := range []struct {
		previous string
		value    uint64
	}{
		{"494029aed73dd96e404866bdf8a2f00f5e6bb9e46117136a5fd3c41042bfca0d", 145920},
		{"5e4228c43a69e26763ebe83ff0b108439f6e668c69af63ec1d9964ee52e0b87b", 35745},
	} {
		input := transaction.Inputs[i]
		require.Equal(uint64(i), input.Index)
		require.Equal(expected.previous, input.TransactionId)
		require.Zero(input.FromOutputIndex)
		require.Equal(uint64(4294967295), input.Sequence)
		require.Len(input.ScriptSignature.Hex, 2*7858)
		require.Equal(zcashPqOutput(0, expected.value, zcashPqOwner3685239), input.FromOutput)
	}
	require.Equal(uint64(181665), transaction.InputValue)
	require.Equal(uint64(75665), transaction.OutputValue)
	require.Equal(uint64(106000), transaction.Fee)

	transactions = parseZcashBothWays(t, loadZcashBlock(t, 3685005))

	// PQ to PQ, with change to the spending owner.
	transaction = zcashTransactionByID(t, transactions, "8c28b3a8ca399e1d0a1943fe6710663a7e0c55e5704fc12d5cef29b11769efb1")
	require.Len(transaction.Inputs, 1)
	require.Equal("83f66776cfa231520328e554f860648cc35b5fd8887a9dd87538803c9cc55024", transaction.Inputs[0].TransactionId)
	require.Equal(zcashPqOutput(0, 200000, zcashPqOwner3685005b), transaction.Inputs[0].FromOutput)
	require.Equal([]*api.BitcoinTransactionOutput{
		zcashPqOutput(0, 100000, zcashPqOwner3685005a),
		zcashPqOutput(1, 90000, zcashPqOwner3685005b),
	}, transaction.Outputs)
	require.Equal(uint64(10000), transaction.Fee)

	// PQ to shielded, spending an output of the same block: no output of either kind.
	transaction = zcashTransactionByID(t, transactions, "309b61c56ad4a7c971dd8a902592eba8c5f7495fc9ce3610290fd090b1413b45")
	require.Len(transaction.Inputs, 2)
	require.Equal(zcashPqOutput(0, 100000, zcashPqOwner3685005b), transaction.Inputs[0].FromOutput)
	require.Equal("8c28b3a8ca399e1d0a1943fe6710663a7e0c55e5704fc12d5cef29b11769efb1", transaction.Inputs[1].TransactionId)
	require.Equal(zcashPqOutput(1, 90000, zcashPqOwner3685005b), transaction.Inputs[1].FromOutput)
	require.Empty(transaction.Outputs)
	require.Equal(uint64(190000), transaction.InputValue)
	require.Zero(transaction.OutputValue)
	require.Equal(uint64(22000), transaction.Fee)
}

// Blocks stored before the client kept spent PQ outputs have none to look up.
func TestZcashNativeParser_PqInputsWithoutSpentOutputs(t *testing.T) {
	require := testutil.Require(t)
	block := loadZcashBlock(t, 3685239)
	// Transaction 1 has only PQ inputs, so its whole group is spent PQ outputs.
	block.GetBitcoin().InputTransactions[1].Data = nil

	transactions := parseZcashBothWays(t, block)
	transaction := zcashTransactionByID(t, transactions, "ef077d5e1faa970f4f8bbdf5b560e0fb8a9b3048a0d38c51a942249725c0f9a0")
	require.Len(transaction.Inputs, 2)
	require.Equal("494029aed73dd96e404866bdf8a2f00f5e6bb9e46117136a5fd3c41042bfca0d", transaction.Inputs[0].TransactionId)
	require.Nil(transaction.Inputs[0].FromOutput)
	require.Nil(transaction.Inputs[1].FromOutput)
	require.Zero(transaction.InputValue)
	require.Equal(uint64(106000), transaction.Fee)
}

// The owner survives SkipScripts, which drops script bytes before inputs look
// up the outputs they spend.
func TestZcashNativeParser_PqSkipScripts(t *testing.T) {
	require := testutil.Require(t)
	parser, app := newZcashNativeParser(t)
	defer app.Close()

	nativeBlock, err := parser.ParseBlock(context.Background(), loadZcashBlock(t, 3685239), internal.WithSkipScripts())
	require.NoError(err)
	transaction := zcashTransactionByID(t, nativeBlock.GetBitcoin().GetTransactions(), "ef077d5e1faa970f4f8bbdf5b560e0fb8a9b3048a0d38c51a942249725c0f9a0")
	require.Equal(&api.BitcoinTransactionOutput{
		Value:           145920,
		ScriptPublicKey: &api.BitcoinScriptPublicKey{Type: "pq_scripthash", Address: zcashPqOwner3685239},
	}, transaction.Inputs[0].FromOutput)
	require.Empty(transaction.Inputs[0].ScriptSignature.GetHex())
}

// A parser that predates PQ inputs reads the stored copy of a spent PQ output
// as a nonstandard legacy output, which nothing refers to.
func TestZcashNativeParser_PqSpentOutputWithoutMarker(t *testing.T) {
	require := testutil.Require(t)
	parser, app := newZcashNativeParser(t)
	defer app.Close()

	var stored BitcoinInputTransactionLit
	require.NoError(json.Unmarshal(loadZcashBlock(t, 3685239).GetBitcoin().InputTransactions[1].Data[0], &stored))
	require.NotNil(stored.Vout[0].PQ)
	stored.Vout[0].PQ = nil

	require.NoError(parser.(*bitcoinNativeParserImpl).validateStruct(stored))
	output, err := stored.Vout[0].ToApiBitcoinTransactionOutput(0, internal.ResolveParseOptions(nil))
	require.NoError(err)
	require.Equal(&api.BitcoinTransactionOutput{
		Value:           145920,
		ScriptPublicKey: &api.BitcoinScriptPublicKey{Hex: zcashPqOwner3685239, Type: "nonstandard"},
	}, output)
}

func TestZcashNativeParser_InputKindMustMatchOutputKind(t *testing.T) {
	require := testutil.Require(t)
	optView := internal.ResolveParseOptions(nil)
	legacy := &api.BitcoinTransactionOutput{Index: 0, ScriptPublicKey: &api.BitcoinScriptPublicKey{Type: "pubkeyhash", Address: "t1"}}
	pq := zcashPqOutput(0, 1, zcashPqOwner3685239)

	_, err := parseZcashPqVin(
		[]*ZcashPqInput{{TxId: "prev", Vout: 0}}, 0,
		map[string][]*api.BitcoinTransactionOutput{"prev": {legacy}}, optView)
	require.ErrorContains(err, "not a PQ output")

	_, err = parseVin(
		[]*BitcoinTransactionInput{{TxId: "prev", Vout: 0}},
		map[string][]*api.BitcoinTransactionOutput{"prev": {pq}}, optView)
	require.ErrorContains(err, "spends a PQ output")
}

func TestIsTransparentZcashTx(t *testing.T) {
	tests := []struct {
		name string
		tx   string
		keep bool
	}{
		{"v7 coinbase", `{"vin":[],"vout":[],"coinbase":{"coinbaseData":""}}`, true},
		{"transparent", `{"vin":[{"txid":"a"}],"vout":[{"n":0}]}`, true},
		{"shielding", `{"vin":[{"txid":"a"}],"vout":[]}`, false},
		{"deshielding", `{"vin":[],"vout":[{"n":0}]}`, false},
		{"shielded", `{"vin":[],"vout":[]}`, false},
		{"shielded to PQ", `{"vin":[],"vout":[],"pqvin":[],"pqvout":[{"n":0}]}`, true},
		{"PQ to shielded", `{"vin":[],"vout":[],"pqvin":[{"txid":"a"}],"pqvout":[]}`, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			keep, err := isTransparentZcashTx(json.RawMessage(tt.tx))
			require.NoError(t, err)
			require.Equal(t, tt.keep, keep)
		})
	}
}

func TestZcashStatedFee(t *testing.T) {
	require := testutil.Require(t)

	fee, err := zcashStatedFee([]*ZcashValuePoolDelta{{BundleType: 0, ValueZat: 5000}, {BundleType: 5, ValueZat: -5000}})
	require.NoError(err)
	require.Equal(uint64(5000), fee)

	// A delta of zero is left out, so a free transaction has no fee entry.
	fee, err = zcashStatedFee([]*ZcashValuePoolDelta{})
	require.NoError(err)
	require.Zero(fee)

	_, err = zcashStatedFee([]*ZcashValuePoolDelta{{BundleType: 5, ValueZat: 1}})
	require.Error(err)
}
