package bitcoin

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/fx"

	"github.com/coinbase/chainstorage/internal/blockchain/parser/internal"
	"github.com/coinbase/chainstorage/internal/utils/testapp"
	"github.com/coinbase/chainstorage/internal/utils/testutil"
	"github.com/coinbase/chainstorage/protos/coinbase/c3/common"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

func TestZcashNativeParser_FiltersPrivacyTransactionsAndPreservesOriginalIndex(t *testing.T) {
	require := require.New(t)
	parser, app := newZcashNativeParser(t)
	defer app.Close()

	block := &api.Block{
		Blockchain: common.Blockchain_BLOCKCHAIN_ZCASH,
		Network:    common.Network_NETWORK_ZCASH_MAINNET,
		Metadata: &api.BlockMetadata{
			Tag:          1,
			Hash:         "blockhash",
			ParentHash:   "parenthash",
			Height:       1,
			ParentHeight: 0,
		},
		Blobdata: &api.Block_Bitcoin{
			Bitcoin: &api.BitcoinBlobdata{
				Header: []byte(`{
					"hash":"blockhash",
					"height":1,
					"time":1,
					"nTx":3,
					"previousblockhash":"parenthash",
					"tx":[
						{
							"txid":"coinbase-tx",
							"hash":"coinbase-tx",
							"vin":[{"coinbase":"01","sequence":4294967295}],
							"vout":[
								{
									"value":12.5,
									"n":0,
									"scriptPubKey":{
										"asm":"OP_DUP OP_HASH160 1111111111111111111111111111111111111111 OP_EQUALVERIFY OP_CHECKSIG",
										"hex":"76a914111111111111111111111111111111111111111188ac",
										"type":"pubkeyhash",
										"address":"t1coinbase"
									}
								}
							]
						},
						{
							"txid":"privacy-tx",
							"hash":"privacy-tx",
							"vin":[],
							"vout":[],
							"vShieldedSpend":[{"dummy":"value"}]
						},
						{
							"txid":"transparent-tx",
							"hash":"transparent-tx",
							"vin":[
								{
									"txid":"prevtx",
									"vout":0,
									"scriptSig":{"asm":"","hex":""},
									"sequence":4294967295
								}
							],
							"vout":[
								{
									"value":0.999,
									"n":0,
									"scriptPubKey":{
										"asm":"OP_DUP OP_HASH160 2222222222222222222222222222222222222222 OP_EQUALVERIFY OP_CHECKSIG",
										"hex":"76a914222222222222222222222222222222222222222288ac",
										"type":"pubkeyhash",
										"address":"t1transparent"
									}
								}
							]
						}
					]
				}`),
				InputTransactions: []*api.RepeatedBytes{
					{Data: [][]byte{}},
					{Data: [][]byte{}},
					{
						Data: [][]byte{
							[]byte(`{
								"txid":"prevtx",
								"vout":[
									{
										"value":1.0,
										"n":0,
										"scriptPubKey":{
											"asm":"OP_DUP OP_HASH160 3333333333333333333333333333333333333333 OP_EQUALVERIFY OP_CHECKSIG",
											"hex":"76a914333333333333333333333333333333333333333388ac",
											"type":"pubkeyhash",
											"address":"t1prevout"
										}
									}
								]
							}`),
						},
					},
				},
			},
		},
	}

	nativeBlock, err := parser.ParseBlock(context.Background(), block)
	require.NoError(err)
	require.Equal(uint64(2), nativeBlock.NumTransactions)

	bitcoinBlock := nativeBlock.GetBitcoin()
	require.NotNil(bitcoinBlock)
	require.Len(bitcoinBlock.Transactions, 2)
	require.Equal(uint64(3), bitcoinBlock.Header.NumberOfTransactions)
	require.Equal(uint64(0), bitcoinBlock.Transactions[0].Index)
	require.Equal(uint64(2), bitcoinBlock.Transactions[1].Index)
}

func TestZcashNativeParser_FiltersTransactionsMissingEitherVinOrVout(t *testing.T) {
	require := require.New(t)
	parser, app := newZcashNativeParser(t)
	defer app.Close()

	block := &api.Block{
		Blockchain: common.Blockchain_BLOCKCHAIN_ZCASH,
		Network:    common.Network_NETWORK_ZCASH_MAINNET,
		Metadata: &api.BlockMetadata{
			Tag:          1,
			Hash:         "blockhash",
			ParentHash:   "parenthash",
			Height:       1,
			ParentHeight: 0,
		},
		Blobdata: &api.Block_Bitcoin{
			Bitcoin: &api.BitcoinBlobdata{
				Header: []byte(`{
					"hash":"blockhash",
					"height":1,
					"time":1,
					"nTx":2,
					"previousblockhash":"parenthash",
					"tx":[
						{
							"txid":"coinbase-tx",
							"hash":"coinbase-tx",
							"vin":[{"coinbase":"01","sequence":4294967295}],
							"vout":[
								{
									"value":12.5,
									"n":0,
									"scriptPubKey":{
										"asm":"OP_DUP OP_HASH160 1111111111111111111111111111111111111111 OP_EQUALVERIFY OP_CHECKSIG",
										"hex":"76a914111111111111111111111111111111111111111188ac",
										"type":"pubkeyhash",
										"address":"t1coinbase"
									}
								}
							]
						},
						{
							"txid":"privacy-tx",
							"hash":"privacy-tx",
							"vin":[
								{
									"txid":"prevtx",
									"vout":0,
									"scriptSig":{"asm":"","hex":""},
									"sequence":4294967295
								}
							],
							"vout":[],
							"valueBalance":"0.0"
						}
					]
				}`),
				InputTransactions: []*api.RepeatedBytes{
					{Data: [][]byte{}},
					{
						Data: [][]byte{
							[]byte(`{
								"txid":"prevtx",
								"vout":[
									{
										"value":1.0,
										"n":0,
										"scriptPubKey":{
											"asm":"OP_DUP OP_HASH160 3333333333333333333333333333333333333333 OP_EQUALVERIFY OP_CHECKSIG",
											"hex":"76a914333333333333333333333333333333333333333388ac",
											"type":"pubkeyhash",
											"address":"t1prevout"
										}
									}
								]
							}`),
						},
					},
				},
			},
		},
	}

	nativeBlock, err := parser.ParseBlock(context.Background(), block)
	require.NoError(err)

	bitcoinBlock := nativeBlock.GetBitcoin()
	require.NotNil(bitcoinBlock)
	require.Equal(uint64(1), nativeBlock.NumTransactions)
	require.Len(bitcoinBlock.Transactions, 1)
	require.Equal("coinbase-tx", bitcoinBlock.Transactions[0].TransactionId)
}

func TestZcashNativeParser_ParseOptionsPassthrough(t *testing.T) {
	require := require.New(t)
	parser, app := newZcashNativeParser(t)
	defer app.Close()

	block := &api.Block{
		Blockchain: common.Blockchain_BLOCKCHAIN_ZCASH,
		Network:    common.Network_NETWORK_ZCASH_MAINNET,
		Metadata: &api.BlockMetadata{
			Tag: 1, Hash: "blockhash", ParentHash: "parenthash",
			Height: 1, ParentHeight: 0,
		},
		Blobdata: &api.Block_Bitcoin{
			Bitcoin: &api.BitcoinBlobdata{
				Header: []byte(`{
					"hash":"blockhash","height":1,"time":1,"nTx":1,
					"previousblockhash":"parenthash",
					"tx":[{
						"txid":"coinbase-tx","hash":"coinbase-tx",
						"vin":[{"coinbase":"01","sequence":4294967295}],
						"vout":[{"value":12.5,"n":0,"scriptPubKey":{
							"asm":"OP_DUP OP_HASH160 1111111111111111111111111111111111111111 OP_EQUALVERIFY OP_CHECKSIG",
							"hex":"76a914111111111111111111111111111111111111111188ac",
							"type":"pubkeyhash","address":"t1coinbase"
						}}]
					}],
					"vShieldedSpend":[{"dummy":"value"}]
				}`),
				InputTransactions: []*api.RepeatedBytes{{Data: [][]byte{}}},
			},
		},
	}

	// All three options applied; should not break zcash parse.
	nb, err := parser.ParseBlock(context.Background(),
		block,
		internal.WithSkipScripts(),
		internal.WithSkipWitnesses(),
		internal.WithSkipShielded(),
	)
	require.NoError(err)
	require.NotNil(nb.GetBitcoin())
	require.Equal(uint64(1), nb.NumTransactions)

	tx := nb.GetBitcoin().Transactions[0]
	require.Empty(tx.Hex)
	for _, out := range tx.Outputs {
		require.Empty(out.ScriptPublicKey.Assembly)
		require.Empty(out.ScriptPublicKey.Hex)
	}
}

// TestZcashNativeParser_Coinbase covers real blocks on both sides of the NU8
// upgrade (height 3,685,000), after which a coinbase is version 5, 6 or 7.
func TestZcashNativeParser_Coinbase(t *testing.T) {
	tests := []struct {
		name          string
		height        uint64
		transactionID string
		version       uint64
		coinbase      string
		sequence      uint64
		outputValues  []uint64
		// keptIndexes are the block positions of the transactions the parser keeps.
		keptIndexes []uint64
	}{
		{
			name:          "v6 before NU8",
			height:        3684999,
			transactionID: "26dcabb78348f4f003c9537f5d2635f35c35016375060e26b2f0d8dbc4821496",
			version:       6,
			coinbase:      "03873a3804f09fa693",
			sequence:      math.MaxUint32,
			outputValues:  []uint64{41696668, 4166666},
			keptIndexes:   []uint64{0, 1, 2},
		},
		{
			name:          "v7 with a transparent transaction",
			height:        3685000,
			transactionID: "0b9e90950dcef00659a365ea95b701641a66062aa69b82f508fbd63d553756df",
			version:       7,
			coinbase:      "f09f8cb82f4d696e6564206279204c75786f722f",
			outputValues:  []uint64{41712668},
			// 2 to 4 pay PQ outputs.
			keptIndexes: []uint64{0, 1, 2, 3, 4},
		},
		{
			name:          "v7 with no transparent transaction",
			height:        3685002,
			transactionID: "a3ec54159640b43f80015337aa6ade75dc8d019eb3f89a98299223449d1a127e",
			version:       7,
			coinbase:      "f09f8cb8",
			outputValues:  []uint64{41672268},
			// 1 and 2 pay PQ outputs.
			keptIndexes: []uint64{0, 1, 2},
		},
		{
			name:          "v7 alone in the block",
			height:        3685003,
			transactionID: "fa840f62395d469fb36fcd4fadb84d8278ca16b812d70f6e385e5088ef0c570f",
			version:       7,
			coinbase:      "f09f8cb8",
			outputValues:  []uint64{41666668},
			keptIndexes:   []uint64{0},
		},
		{
			name:          "v7 paid to a shielded address",
			height:        3685032,
			transactionID: "29404f52f5320efb02b95a7d4e124c46cea6d9171c6ea5f3378af1c1aee1c8a6",
			version:       7,
			coinbase:      "f09f8cb83a207a65636d696e696e67706f6f6c2e636f6d",
			keptIndexes:   []uint64{0},
		},
		{
			name:          "v5 after NU8",
			height:        3685006,
			transactionID: "4bfa4d0b1c8ef3b2c575ba19b730e5b138b5c19a6d5c02dd784cec5dc3b0dfa3",
			version:       5,
			coinbase:      "038e3a3804f09f8cb8184d696e65642062792068756e6763756f6e67303330333837510a085c20880e25",
			sequence:      math.MaxUint32,
			outputValues:  []uint64{41675468},
			// 2 and 3 pay PQ outputs.
			keptIndexes: []uint64{0, 2, 3},
		},
		{
			name:          "v6 after NU8, paid to a shielded address",
			height:        3685011,
			transactionID: "4287e76d98eb8c58ddc519be1102b8fb47733144f5ab6bb12eeb4ba93828c322",
			version:       6,
			coinbase:      "03933a3822f09f8cb83a2047657420536c75696365792059616c6c20736c75696365792e78797a",
			sequence:      math.MaxUint32,
			keptIndexes:   []uint64{0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require := testutil.Require(t)
			transactions := parseZcashBothWays(t, loadZcashBlock(t, tt.height))

			var keptIndexes []uint64
			for _, transaction := range transactions {
				keptIndexes = append(keptIndexes, transaction.Index)
				require.Equal(transaction.Index == 0, transaction.IsCoinbase)
			}
			require.Equal(tt.keptIndexes, keptIndexes)

			coinbase := transactions[0]
			require.Equal(tt.transactionID, coinbase.TransactionId)
			require.Equal(tt.version, coinbase.Version)
			require.Len(coinbase.Inputs, 1)
			require.Equal(&api.BitcoinTransactionInput{Coinbase: tt.coinbase, Sequence: tt.sequence}, coinbase.Inputs[0])
			require.Equal(uint64(1), coinbase.InputCount)
			require.Zero(coinbase.InputValue)
			require.Zero(coinbase.Fee)

			var outputValues []uint64
			var outputValue uint64
			for _, output := range coinbase.Outputs {
				outputValues = append(outputValues, output.Value)
				outputValue += output.Value
			}
			require.Equal(tt.outputValues, outputValues)
			require.Equal(uint64(len(tt.outputValues)), coinbase.OutputCount)
			require.Equal(outputValue, coinbase.OutputValue)
		})
	}
}

// ZIP 248 lets a miner leave the coinbase data empty. Ingestion parses every
// block, so rejecting one of these would stop the chain.
func TestZcashNativeParser_CoinbaseWithoutData(t *testing.T) {
	require := testutil.Require(t)
	block := loadZcashBlock(t, 3685003)
	blobdata := block.GetBitcoin()
	withData := []byte(`"coinbaseData":"f09f8cb8"`)
	require.Equal(1, bytes.Count(blobdata.Header, withData))
	blobdata.Header = bytes.Replace(blobdata.Header, withData, []byte(`"coinbaseData":""`), 1)

	transactions := parseZcashBothWays(t, block)
	require.Len(transactions, 1)
	require.True(transactions[0].IsCoinbase)
	require.Len(transactions[0].Inputs, 1)
	require.Equal(&api.BitcoinTransactionInput{}, transactions[0].Inputs[0])
	require.Equal(uint64(41666668), transactions[0].OutputValue)
	require.Zero(transactions[0].Fee)
}

func loadZcashBlock(t *testing.T, height uint64) *api.Block {
	t.Helper()

	block, err := testutil.LoadRawBlock(fmt.Sprintf("parser/bitcoin/zcash_raw_block_%d.json", height))
	require.NoError(t, err)
	return block
}

// parseZcashBothWays returns the transactions of ParseBlock after checking that
// StreamBlockIter yields the same ones.
func parseZcashBothWays(t *testing.T, block *api.Block) []*api.BitcoinTransaction {
	t.Helper()

	require := testutil.Require(t)
	parser, app := newZcashNativeParser(t)
	defer app.Close()

	nativeBlock, err := parser.ParseBlock(context.Background(), block)
	require.NoError(err)
	transactions := nativeBlock.GetBitcoin().GetTransactions()
	require.Equal(uint64(len(transactions)), nativeBlock.NumTransactions)

	streamer, ok := parser.(internal.BitcoinStreamer)
	require.True(ok)
	blobdata := block.GetBitcoin()
	stream := streamer.StreamBlockIter(
		context.Background(),
		func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(blobdata.Header)), nil },
		NewInMemoryInputTxGroupLoader(blobdata.InputTransactions),
	)
	var streamed []*api.BitcoinTransaction
	for transaction, err := range stream.Transactions() {
		require.NoError(err)
		streamed = append(streamed, transaction)
	}

	require.Len(streamed, len(transactions))
	for i := range transactions {
		require.Equal(transactions[i], streamed[i])
	}
	return transactions
}

func newZcashNativeParser(t *testing.T) (internal.NativeParser, testapp.TestApp) {
	t.Helper()

	var parser internal.NativeParser
	app := testapp.New(t,
		testapp.WithBlockchainNetwork(common.Blockchain_BLOCKCHAIN_ZCASH, common.Network_NETWORK_ZCASH_MAINNET),
		fx.Provide(NewZcashNativeParser),
		fx.Populate(&parser),
	)

	return parser, app
}
