package activity

import (
	"context"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/trie"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/coinbase/chainstorage/internal/blockchain/jsonrpc"
	jsonrpcmocks "github.com/coinbase/chainstorage/internal/blockchain/jsonrpc/mocks"
	"github.com/coinbase/chainstorage/internal/config"
	storage_utils "github.com/coinbase/chainstorage/internal/storage/utils"
	"github.com/coinbase/chainstorage/internal/utils/retry"
	c3 "github.com/coinbase/chainstorage/protos/coinbase/c3/common"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

func opJSON(t *testing.T, obj any) []byte {
	t.Helper()
	data, err := json.Marshal(obj)
	require.NoError(t, err)
	return data
}

func opFields(t *testing.T, data []byte, fields map[string]any) []byte {
	t.Helper()
	var obj map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(data, &obj))
	for k, v := range fields {
		obj[k] = opJSON(t, v)
	}
	return opJSON(t, obj)
}

// Commit both receipts before substituting a placeholder, so the second
// transaction and the deposit nonce are part of the proof.
func opDepositBlock(t *testing.T) (*api.Block, *api.BlockFile, []byte, string) {
	t.Helper()
	from := common.HexToAddress("0xdeaddeaddeaddeaddeaddeaddeaddeaddead0001")
	to := common.HexToAddress("0x4200000000000000000000000000000000000015")
	txs := types.Transactions{
		types.NewTx(&types.DepositTx{From: from, To: &to, Gas: 1_000_000, Value: big.NewInt(0), Data: common.FromHex("0x3db6be2b")}),
		types.NewTx(&types.LegacyTx{To: &from, Gas: 21000, Value: big.NewInt(10)}),
	}
	nonce, version := uint64(55671350), types.CanyonDepositReceiptVersion
	receipts := types.Receipts{
		{Type: types.DepositTxType, TxHash: txs[0].Hash(), Status: 1, GasUsed: 46230, CumulativeGasUsed: 46230, Logs: []*types.Log{}, DepositNonce: &nonce, DepositReceiptVersion: &version},
		{TxHash: txs[1].Hash(), TransactionIndex: 1, Status: 1, GasUsed: 21000, CumulativeGasUsed: 67230, Logs: []*types.Log{}},
	}
	header := &types.Header{
		Number: big.NewInt(160906381), Difficulty: big.NewInt(0), GasUsed: 67230, GasLimit: 30_000_000,
		TxHash: types.DeriveSha(txs, trie.NewStackTrie(nil)), ReceiptHash: types.DeriveSha(receipts, trie.NewStackTrie(nil)),
	}
	mined := make([]json.RawMessage, len(txs))
	for i, r := range receipts {
		mined[i] = opFields(t, opJSON(t, txs[i]), map[string]any{
			"transactionIndex": hexutil.Uint64(i), "blockHash": header.Hash(), "blockNumber": hexutil.Uint64(header.Number.Uint64()),
		})
		r.BlockHash = header.Hash()
		r.BlockNumber = header.Number
	}
	replacement := opFields(t, opJSON(t, receipts[0]), map[string]any{"from": from, "to": to, "l1GasUsed": "0x71d", "l1GasPrice": "0x5a64354"})
	stub := opFields(t, replacement, map[string]any{
		"type": "0x0", "status": "0x0", "gasUsed": "0x0", "cumulativeGasUsed": "0x0",
		"from": "", "to": "", "logsBloom": "", "logs": nil, "depositNonce": nil, "depositReceiptVersion": nil, "l1GasUsed": nil, "l1GasPrice": nil,
	})
	file := &api.BlockFile{Tag: 1, Height: header.Number.Uint64(), Hash: header.Hash().Hex(), BlockTimestamp: timestamppb.New(time.Unix(1797411539, 0))}
	block := &api.Block{
		Blockchain: c3.Blockchain_BLOCKCHAIN_OPTIMISM, Network: c3.Network_NETWORK_OPTIMISM_MAINNET,
		Metadata: &api.BlockMetadata{Tag: 1, Hash: file.Hash, Height: file.Height, Timestamp: file.BlockTimestamp},
		Blobdata: &api.Block_Ethereum{Ethereum: &api.EthereumBlobdata{
			Header:              opFields(t, opJSON(t, header), map[string]any{"transactions": mined}),
			TransactionReceipts: [][]byte{stub, opJSON(t, receipts[1])},
			TransactionTraces:   [][]byte{[]byte("first"), []byte("second")},
		}},
	}
	return block, file, replacement, txs[0].Hash().Hex()
}

func TestPrepareOptimismDeposit(t *testing.T) {
	for _, tc := range []struct {
		name           string
		source, target api.Compression
	}{
		{"raw", api.Compression_NONE, api.Compression_NONE},
		{"gzip", api.Compression_GZIP, api.Compression_GZIP},
		{"transcode", api.Compression_GZIP, api.Compression_ZSTD},
		{"decompress", api.Compression_ZSTD, api.Compression_NONE},
		{"compress", api.Compression_NONE, api.Compression_ZSTD},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block, file, replacement, txHash := opDepositBlock(t)
			raw, err := proto.Marshal(block)
			require.NoError(t, err)
			body, err := storage_utils.Compress(raw, tc.source)
			require.NoError(t, err)
			serve := func(data []byte) string {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(data) }))
				t.Cleanup(srv.Close)
				return srv.URL
			}
			file.FileUrl, file.Compression = serve(body), tc.source
			ctrl := gomock.NewController(t)
			rpc := jsonrpcmocks.NewMockClient(ctrl)
			rpc.EXPECT().Call(gomock.Any(), gomock.Eq(&jsonrpc.RequestMethod{Name: "eth_getTransactionReceipt", Timeout: 20 * time.Second}), jsonrpc.Params{txHash}).Return(&jsonrpc.Response{Result: replacement}, nil)
			a := &Replicator{
				config: &config.Config{Chain: config.ChainConfig{Blockchain: block.Blockchain, Network: block.Network}},
				logger: zap.NewNop(), masterRPC: rpc, receiptFallbackRPC: jsonrpcmocks.NewMockClient(ctrl), httpClient: http.DefaultClient,
				retry: retry.NewWithResult[[]byte](retry.WithLogger(zap.NewNop())),
			}
			out, err := a.prepareRawBlockData(t.Context(), file, tc.target)
			require.NoError(t, err)
			require.Equal(t, tc.target, out.BlockDataCompression)
			decoded, err := storage_utils.Decompress(out.BlockData, tc.target)
			require.NoError(t, err)
			var got api.Block
			require.NoError(t, proto.Unmarshal(decoded, &got))
			block.GetEthereum().TransactionReceipts[0] = replacement
			require.True(t, proto.Equal(block, &got))

			// A verified block is byte-preserving on replay, with no more node calls.
			file.FileUrl, file.Compression = serve(out.BlockData), tc.target
			again, err := a.prepareRawBlockData(t.Context(), file, tc.target)
			require.NoError(t, err)
			require.Equal(t, out.BlockData, again.BlockData)
		})
	}
}

func TestOptimismDepositReceiptFallback(t *testing.T) {
	block, file, replacement, hash := opDepositBlock(t)
	raw, err := proto.Marshal(block)
	require.NoError(t, err)
	valid := &jsonrpc.Response{Result: replacement}
	missing := &jsonrpc.Response{Result: json.RawMessage("null")}
	wrongBlock := &jsonrpc.Response{Result: opFields(t, replacement, map[string]any{"blockHash": common.Hash{1}})}
	wrongRoot := &jsonrpc.Response{Result: opFields(t, replacement, map[string]any{"depositNonce": "0x5"})}
	oversizedBlobPrice := &jsonrpc.Response{Result: opFields(t, replacement, map[string]any{"blobGasPrice": "0x10000000000000000"})}
	method := &jsonrpc.RequestMethod{Name: "eth_getTransactionReceipt", Timeout: 20 * time.Second}
	for _, tc := range []struct {
		name       string
		primary    *jsonrpc.Response
		primaryErr error
		fallback   *jsonrpc.Response
		wantErr    string
	}{
		{"null", missing, nil, valid, ""},
		{"transport failure", nil, errors.New("unavailable"), valid, ""},
		{"provider timeout", nil, context.DeadlineExceeded, valid, ""},
		{"rpc error", &jsonrpc.Response{Error: &jsonrpc.RPCError{Code: -32001}}, nil, valid, ""},
		{"wrong block", wrongBlock, nil, valid, ""},
		{"wrong receipt root", wrongRoot, nil, valid, ""},
		{"unrepresentable master blob price", oversizedBlobPrice, nil, valid, ""},
		{"both missing", missing, nil, missing, "no replacement receipt"},
		{"unrepresentable fallback blob price", missing, nil, oversizedBlobPrice, "invalid deposit metadata"},
		{"fallback on wrong block", missing, nil, wrongBlock, "block position"},
		{"unverified fallback", wrongBlock, nil, wrongRoot, "receipt root mismatch"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			master, fallback := jsonrpcmocks.NewMockClient(ctrl), jsonrpcmocks.NewMockClient(ctrl)
			gomock.InOrder(
				master.EXPECT().Call(gomock.Any(), method, jsonrpc.Params{hash}).Return(tc.primary, tc.primaryErr),
				fallback.EXPECT().Call(gomock.Any(), method, jsonrpc.Params{hash}).Return(tc.fallback, nil),
			)
			a := &Replicator{masterRPC: master, receiptFallbackRPC: fallback, logger: zap.NewNop()}
			out, changed, err := a.repairOptimismDeposit(t.Context(), file, raw)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.ErrorContains(t, err, "fallback")
				require.False(t, changed)
				require.Nil(t, out)
				return
			}
			require.NoError(t, err)
			require.True(t, changed)
			var got api.Block
			require.NoError(t, proto.Unmarshal(out, &got))
			want := proto.Clone(block).(*api.Block)
			want.GetEthereum().TransactionReceipts[0] = replacement
			require.True(t, proto.Equal(want, &got))

			// Both mock clients have exhausted their single permitted call.
			again, changed, err := a.repairOptimismDeposit(t.Context(), file, out)
			require.NoError(t, err)
			require.False(t, changed)
			require.Equal(t, out, again)
		})
	}
}

func TestOptimismDepositCancellationSkipsFallback(t *testing.T) {
	block, file, _, hash := opDepositBlock(t)
	raw, err := proto.Marshal(block)
	require.NoError(t, err)
	ctrl := gomock.NewController(t)
	master := jsonrpcmocks.NewMockClient(ctrl)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	master.EXPECT().Call(gomock.Any(), gomock.Any(), jsonrpc.Params{hash}).DoAndReturn(
		func(context.Context, *jsonrpc.RequestMethod, jsonrpc.Params, ...jsonrpc.Option) (*jsonrpc.Response, error) {
			cancel()
			return nil, context.Canceled
		})
	a := &Replicator{masterRPC: master, receiptFallbackRPC: jsonrpcmocks.NewMockClient(ctrl)}
	out, changed, err := a.repairOptimismDeposit(ctx, file, raw)
	require.ErrorIs(t, err, context.Canceled)
	require.False(t, changed)
	require.Nil(t, out)
}

func TestOptimismDepositProofRequired(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change map[string]any
		want   string
	}{
		{"block", map[string]any{"blockHash": common.Hash{1}}, "block position"},
		{"transaction", map[string]any{"transactionHash": common.Hash{2}}, "block position"},
		{"index", map[string]any{"transactionIndex": nil}, "identify"},
		{"oversized type", map[string]any{"type": "0x17e"}, "identify"},
		{"sender", map[string]any{"from": common.Address{3}}, "identify"},
		{"contract creation", map[string]any{"contractAddress": common.Address{4}}, "deposit metadata"},
		{"fee", map[string]any{"l1Fee": "0x1"}, "deposit metadata"},
		{"gas price", map[string]any{"effectiveGasPrice": "0x1"}, "deposit metadata"},
		{"unrepresentable L1 gas", map[string]any{"l1GasUsed": "0x10000000000000000"}, "deposit metadata"},
		{"unrepresentable L1 price", map[string]any{"l1GasPrice": "0x10000000000000000"}, "deposit metadata"},
		{"conflicting L1 gas", map[string]any{"gasUsedForL1": "0x42"}, "identify"},
		{"gas", map[string]any{"gasUsed": "0x123"}, "inconsistent gas"},
		{"failed", map[string]any{"status": "0x0"}, "invalid L1 attributes"},
		{"nonce", map[string]any{"depositNonce": "0x5"}, "receipt root mismatch"},
		{"version", map[string]any{"depositReceiptVersion": nil}, "receipt root mismatch"},
		{"no result", nil, "no replacement receipt"},
		{"node error", nil, "retrieve deposit receipt"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block, file, replacement, hash := opDepositBlock(t)
			raw, err := proto.Marshal(block)
			require.NoError(t, err)
			rpc := jsonrpcmocks.NewMockClient(gomock.NewController(t))
			call := rpc.EXPECT().Call(gomock.Any(), gomock.Any(), jsonrpc.Params{hash})
			switch tc.name {
			case "node error":
				call.Return(nil, errors.New("node unavailable"))
			case "no result":
				call.Return(&jsonrpc.Response{Result: json.RawMessage("null")}, nil)
			default:
				call.Return(&jsonrpc.Response{Result: opFields(t, replacement, tc.change)}, nil)
			}
			a := &Replicator{masterRPC: rpc, logger: zap.NewNop()}
			out, changed, err := a.repairOptimismDeposit(t.Context(), file, raw)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, out)
			require.False(t, changed)
		})
	}
}

func TestOptimismDepositRejectsUnverifiedSource(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*api.EthereumBlobdata)
		want   string
	}{
		{"missing receipts", func(b *api.EthereumBlobdata) { b.TransactionReceipts = nil }, "missing L1 attributes"},
		{"wrong source position", func(b *api.EthereumBlobdata) {
			b.TransactionReceipts[0] = opFields(t, b.TransactionReceipts[0], map[string]any{"transactionIndex": "0x1"})
		}, "unrecognized"},
		{"missing status", func(b *api.EthereumBlobdata) {
			b.TransactionReceipts[0] = opFields(t, b.TransactionReceipts[0], map[string]any{"status": nil})
		}, "unrecognized"},
		{"populated sender", func(b *api.EthereumBlobdata) {
			b.TransactionReceipts[0] = opFields(t, b.TransactionReceipts[0], map[string]any{"from": common.Address{1}})
		}, "unrecognized"},
		{"invalid bloom bytes", func(b *api.EthereumBlobdata) {
			b.TransactionReceipts[0] = opFields(t, b.TransactionReceipts[0], map[string]any{"logsBloom": "0x" + strings.Repeat("z", 512)})
		}, "invalid deposit bloom"},
		{"nonempty gas", func(b *api.EthereumBlobdata) {
			b.TransactionReceipts[0] = opFields(t, b.TransactionReceipts[0], map[string]any{"gasUsed": "0x1"})
		}, "unrecognized"},
		{"wrong transaction", func(b *api.EthereumBlobdata) {
			b.TransactionReceipts[0] = opFields(t, b.TransactionReceipts[0], map[string]any{"transactionHash": common.Hash{2}})
		}, "unverified"},
		{"tampered header", func(b *api.EthereumBlobdata) {
			b.Header = opFields(t, b.Header, map[string]any{"receiptsRoot": common.Hash{4}})
		}, "inconsistent block"},
		{"missing sibling", func(b *api.EthereumBlobdata) { b.TransactionReceipts = b.TransactionReceipts[:1] }, "inconsistent block"},
		{"no independent node", func(b *api.EthereumBlobdata) {}, "missing master RPC"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block, file, _, _ := opDepositBlock(t)
			tc.change(block.GetEthereum())
			raw, err := proto.Marshal(block)
			require.NoError(t, err)
			out, changed, err := new(Replicator).repairOptimismDeposit(t.Context(), file, raw)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, out)
			require.False(t, changed)
		})
	}
}

func TestOptimismDepositChecksWholeBlock(t *testing.T) {
	for _, tc := range []struct {
		field string
		value any
		want  string
	}{
		{"transactionHash", common.Hash{2}, "block position"},
		{"gasUsed", "0x1", "inconsistent gas"},
		{"status", "0x0", "receipt root mismatch"},
		{"status", "0x2", "invalid receipt status"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			block, file, replacement, hash := opDepositBlock(t)
			receipts := block.GetEthereum().TransactionReceipts
			receipts[1] = opFields(t, receipts[1], map[string]any{tc.field: tc.value})
			raw, err := proto.Marshal(block)
			require.NoError(t, err)
			rpc := jsonrpcmocks.NewMockClient(gomock.NewController(t))
			rpc.EXPECT().Call(gomock.Any(), gomock.Any(), jsonrpc.Params{hash}).Return(&jsonrpc.Response{Result: replacement}, nil)
			a := &Replicator{masterRPC: rpc, logger: zap.NewNop()}
			out, changed, err := a.repairOptimismDeposit(t.Context(), file, raw)
			require.ErrorContains(t, err, tc.want)
			require.Nil(t, out)
			require.False(t, changed)
		})
	}
}

func TestOptimismDepositRejectsWrongNetwork(t *testing.T) {
	block, file, _, _ := opDepositBlock(t)
	block.Network = c3.Network_NETWORK_ETHEREUM_MAINNET
	raw, err := proto.Marshal(block)
	require.NoError(t, err)
	_, _, err = new(Replicator).repairOptimismDeposit(t.Context(), file, raw)
	require.ErrorContains(t, err, "block identity")
}

func TestReplicationOutsideOptimismDepositScope(t *testing.T) {
	opaque := []byte("opaque source payload")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(opaque) }))
	defer srv.Close()
	for _, tc := range []struct {
		network c3.Network
		height  uint64
	}{
		{c3.Network_NETWORK_ETHEREUM_MAINNET, 105_235_064},
		{c3.Network_NETWORK_OPTIMISM_MAINNET, 105_235_063},
	} {
		a := &Replicator{config: &config.Config{Chain: config.ChainConfig{Network: tc.network}}, httpClient: srv.Client(), retry: retry.NewWithResult[[]byte](retry.WithLogger(zap.NewNop()))}
		file := &api.BlockFile{Height: tc.height, FileUrl: srv.URL, BlockTimestamp: timestamppb.Now()}
		out, err := a.prepareRawBlockData(t.Context(), file, api.Compression_GZIP)
		require.NoError(t, err)
		raw, err := storage_utils.Decompress(out.BlockData, api.Compression_GZIP)
		require.NoError(t, err)
		require.Equal(t, opaque, raw)
	}
}

func TestOptimismDepositRejectsInconsistentTransactionMetadata(t *testing.T) {
	for key, value := range map[string]any{
		"hash": common.Hash{3}, "transactionIndex": "0x1", "blockHash": common.Hash{4}, "blockNumber": "0x1",
	} {
		t.Run(key, func(t *testing.T) {
			block, file, _, _ := opDepositBlock(t)
			blob := block.GetEthereum()
			var body struct {
				Transactions []json.RawMessage `json:"transactions"`
			}
			require.NoError(t, json.Unmarshal(blob.Header, &body))
			body.Transactions[0] = opFields(t, body.Transactions[0], map[string]any{key: value})
			blob.Header = opFields(t, blob.Header, map[string]any{"transactions": body.Transactions})
			raw, err := proto.Marshal(block)
			require.NoError(t, err)
			out, changed, err := new(Replicator).repairOptimismDeposit(t.Context(), file, raw)
			require.ErrorContains(t, err, "transaction metadata")
			require.False(t, changed)
			require.Nil(t, out)
		})
	}
}
