package bitcoin

import (
	"encoding/json"
	"testing"

	"github.com/coinbase/chainstorage/internal/blockchain/parser/bitcoin"
	"github.com/coinbase/chainstorage/internal/utils/testutil"
)

// Zcash block 3,685,239: transaction ef077d5e spends two PQ outputs, of
// transactions that have no legacy output.
const (
	zcashPqBlock = `{"hash":"0000","height":3685239,"time":1,"previousblockhash":"0001","tx":[
		{"txid":"cb","vin":[],"vout":[],"coinbase":{"coinbaseData":""}},
		{"txid":"ef077d5e1faa970f4f8bbdf5b560e0fb8a9b3048a0d38c51a942249725c0f9a0","vin":[],"pqvin":[
			{"txid":"494029aed73dd96e404866bdf8a2f00f5e6bb9e46117136a5fd3c41042bfca0d","vout":0},
			{"txid":"5e4228c43a69e26763ebe83ff0b108439f6e668c69af63ec1d9964ee52e0b87b","vout":0}]}]}`
	zcashPqParent1 = `{"txid":"494029aed73dd96e404866bdf8a2f00f5e6bb9e46117136a5fd3c41042bfca0d","version":7,
		"vin":[{"txid":"ceaee264ea","vout":0}],"vout":[],
		"pqvout":[{"value":0.0014592,"valueZat":145920,"n":0,"parameterSet":"bonsai","format":0,"scheme":1,
			"commitment":"63b2900f2c1a3c633678d4a7edf0c2d5689184e90b802b8c6a678e78a7c5d0b7"}]}`
	zcashPqParent2 = `{"txid":"5e4228c43a69e26763ebe83ff0b108439f6e668c69af63ec1d9964ee52e0b87b","version":7,
		"vin":[],"vout":[],
		"pqvout":[{"value":0.00035745,"valueZat":35745,"n":0,"parameterSet":"bonsai","format":0,"scheme":1,
			"commitment":"63b2900f2c1a3c633678d4a7edf0c2d5689184e90b802b8c6a678e78a7c5d0b7"}]}`
)

func TestZcashPqInputTransactions(t *testing.T) {
	require := testutil.Require(t)

	var block bitcoin.BitcoinBlockLit
	require.NoError(json.Unmarshal([]byte(zcashPqBlock), &block))
	require.Equal([]string{
		"494029aed73dd96e404866bdf8a2f00f5e6bb9e46117136a5fd3c41042bfca0d",
		"5e4228c43a69e26763ebe83ff0b108439f6e668c69af63ec1d9964ee52e0b87b",
	}, collectInputTransactionIDs(block.Transactions))

	parsed, err := parseInputTransactions(map[string][]byte{
		"494029aed73dd96e404866bdf8a2f00f5e6bb9e46117136a5fd3c41042bfca0d": []byte(zcashPqParent1),
		"5e4228c43a69e26763ebe83ff0b108439f6e668c69af63ec1d9964ee52e0b87b": []byte(zcashPqParent2),
	})
	require.NoError(err)

	results, err := buildInputTransactionResults(block.Transactions, parsed, "0000")
	require.NoError(err)
	require.Empty(results[0])
	// Readers that predate PQ inputs need a legacy output with no address here.
	require.Equal([]string{
		`{"txid":"494029aed73dd96e404866bdf8a2f00f5e6bb9e46117136a5fd3c41042bfca0d","vout":[{"value":0.0014592,"n":0,` +
			`"scriptPubKey":{"asm":"","hex":"000163b2900f2c1a3c633678d4a7edf0c2d5689184e90b802b8c6a678e78a7c5d0b7","reqSigs":0,"type":"nonstandard","addresses":null,"address":""},` +
			`"pq":{"format":0,"scheme":1,"commitment":"63b2900f2c1a3c633678d4a7edf0c2d5689184e90b802b8c6a678e78a7c5d0b7"}}]}`,
		`{"txid":"5e4228c43a69e26763ebe83ff0b108439f6e668c69af63ec1d9964ee52e0b87b","vout":[{"value":0.00035745,"n":0,` +
			`"scriptPubKey":{"asm":"","hex":"000163b2900f2c1a3c633678d4a7edf0c2d5689184e90b802b8c6a678e78a7c5d0b7","reqSigs":0,"type":"nonstandard","addresses":null,"address":""},` +
			`"pq":{"format":0,"scheme":1,"commitment":"63b2900f2c1a3c633678d4a7edf0c2d5689184e90b802b8c6a678e78a7c5d0b7"}}]}`,
	}, []string{string(results[1][0]), string(results[1][1])})
}

func TestZcashPqInputTransactions_SpentOutputMissing(t *testing.T) {
	require := testutil.Require(t)

	var block bitcoin.BitcoinBlockLit
	require.NoError(json.Unmarshal([]byte(zcashPqBlock), &block))
	block.Transactions[1].PqInputs[1].Vout = 1

	parsed, err := parseInputTransactions(map[string][]byte{
		"494029aed73dd96e404866bdf8a2f00f5e6bb9e46117136a5fd3c41042bfca0d": []byte(zcashPqParent1),
		"5e4228c43a69e26763ebe83ff0b108439f6e668c69af63ec1d9964ee52e0b87b": []byte(zcashPqParent2),
	})
	require.NoError(err)

	_, err = buildInputTransactionResults(block.Transactions, parsed, "0000")
	require.ErrorContains(err, "pqvout not found")
}

func TestParseInputTransactions_NeedsAnOutput(t *testing.T) {
	require := testutil.Require(t)
	_, err := parseInputTransactions(map[string][]byte{"a": []byte(`{"txid":"a","vin":[],"vout":[],"pqvout":[]}`)})
	require.ErrorContains(err, "vout must have at least 1 element")
}
