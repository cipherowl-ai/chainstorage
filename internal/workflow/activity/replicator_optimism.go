package activity

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/trie"
	"go.uber.org/zap"
	"google.golang.org/protobuf/proto"

	"github.com/coinbase/chainstorage/internal/blockchain/jsonrpc"
	c3 "github.com/coinbase/chainstorage/protos/coinbase/c3/common"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

// The upstream duplicate-transaction fallback copies identifiers but drops the
// execution result. Only this shape warrants a node request and trie verification.
func (a *Replicator) repairOptimismDeposit(ctx context.Context, file *api.BlockFile, raw []byte) ([]byte, bool, error) {
	var block api.Block
	if err := proto.Unmarshal(raw, &block); err != nil {
		return nil, false, fmt.Errorf("decode Optimism block: %w", err)
	}
	if block.Blockchain != c3.Blockchain_BLOCKCHAIN_OPTIMISM || block.Network != c3.Network_NETWORK_OPTIMISM_MAINNET ||
		block.Metadata.GetHash() != file.Hash || block.Metadata.GetHeight() != file.Height {
		return nil, false, fmt.Errorf("unexpected Optimism block identity")
	}
	blob := block.GetEthereum()
	receipts := blob.GetTransactionReceipts()
	if len(receipts) == 0 {
		return nil, false, fmt.Errorf("missing L1 attributes receipt")
	}

	var first struct {
		Hash       common.Hash       `json:"transactionHash"`
		Index      *hexutil.Uint64   `json:"transactionIndex"`
		BlockHash  common.Hash       `json:"blockHash"`
		Height     hexutil.Uint64    `json:"blockNumber"`
		Type       *hexutil.Uint64   `json:"type"`
		Status     *hexutil.Uint64   `json:"status"`
		GasUsed    *hexutil.Uint64   `json:"gasUsed"`
		Cumulative *hexutil.Uint64   `json:"cumulativeGasUsed"`
		LogsBloom  *string           `json:"logsBloom"`
		From       string            `json:"from"`
		To         string            `json:"to"`
		Logs       []json.RawMessage `json:"logs"`
	}
	if err := json.Unmarshal(receipts[0], &first); err != nil {
		return nil, false, fmt.Errorf("decode L1 attributes receipt: %w", err)
	}
	if first.Index == nil || *first.Index != 0 || first.BlockHash.Hex() != file.Hash || uint64(first.Height) != file.Height {
		return nil, false, fmt.Errorf("unrecognized L1 attributes receipt position")
	}
	if first.LogsBloom != nil && *first.LogsBloom != "" {
		var bloom types.Bloom
		if err := bloom.UnmarshalText([]byte(*first.LogsBloom)); err != nil {
			return nil, false, fmt.Errorf("invalid deposit bloom: %w", err)
		}
		return raw, false, nil
	}
	if first.LogsBloom == nil || first.Logs != nil || first.From != "" || first.To != "" ||
		first.Status == nil || *first.Status != 0 || first.Type == nil || *first.Type != 0 ||
		first.GasUsed == nil || *first.GasUsed != 0 || first.Cumulative == nil || *first.Cumulative != 0 {
		return nil, false, fmt.Errorf("unrecognized malformed deposit receipt")
	}

	header, txs, err := verifyOptimismTransactions(blob, file.Height, first.BlockHash, first.Hash)
	if err != nil {
		return nil, false, err
	}
	if a.masterRPC == nil {
		return nil, false, fmt.Errorf("missing master RPC client for deposit repair")
	}
	replacement, primaryErr := fetchVerifiedOptimismReceipt(ctx, a.masterRPC, header, txs, receipts)
	if primaryErr != nil {
		if a.receiptFallbackRPC == nil || ctx.Err() != nil {
			return nil, false, primaryErr
		}
		replacement, err = fetchVerifiedOptimismReceipt(ctx, a.receiptFallbackRPC, header, txs, receipts)
		if err != nil {
			return nil, false, fmt.Errorf("master RPC: %w, fallback RPC: %w", primaryErr, err)
		}
	}
	receipts[0] = replacement
	encoded, err := proto.Marshal(&block)
	if err != nil {
		return nil, false, fmt.Errorf("marshal repaired block: %w", err)
	}
	a.logger.Warn("Recovered Optimism L1 attributes receipt", zap.Uint64("height", file.Height),
		zap.String("transaction_hash", first.Hash.Hex()), zap.Bool("used_fallback", primaryErr != nil))
	return encoded, true, nil
}

func fetchVerifiedOptimismReceipt(ctx context.Context, client jsonrpc.Client, header *types.Header, txs types.Transactions, receipts [][]byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Bound the whole provider attempt, including the JSON-RPC client's transport retries.
	method := &jsonrpc.RequestMethod{Name: "eth_getTransactionReceipt", Timeout: 20 * time.Second}
	ctx, cancel := context.WithTimeout(ctx, method.Timeout)
	defer cancel()
	hash := txs[0].Hash()
	resp, err := client.Call(ctx, method, jsonrpc.Params{hash.Hex()})
	if err != nil {
		return nil, fmt.Errorf("retrieve deposit receipt: %w", err)
	}
	if resp == nil || resp.Error != nil || jsonrpc.IsNullOrEmpty(resp.Result) {
		return nil, fmt.Errorf("no replacement receipt for %s", hash)
	}
	if err := verifyOptimismReceipts(header, txs, receipts, resp.Result); err != nil {
		return nil, err
	}
	return resp.Result, nil
}

func verifyOptimismTransactions(blob *api.EthereumBlobdata, height uint64, blockHash, depositHash common.Hash) (*types.Header, types.Transactions, error) {
	var header types.Header
	if err := json.Unmarshal(blob.Header, &header); err != nil {
		return nil, nil, fmt.Errorf("decode header: %w", err)
	}
	var body struct {
		Hash         common.Hash       `json:"hash"`
		Transactions []json.RawMessage `json:"transactions"`
	}
	if err := json.Unmarshal(blob.Header, &body); err != nil {
		return nil, nil, fmt.Errorf("decode transactions: %w", err)
	}
	if header.Number == nil || !header.Number.IsUint64() || header.Number.Uint64() != height ||
		header.Hash() != blockHash || body.Hash != blockHash || len(body.Transactions) != len(blob.TransactionReceipts) {
		return nil, nil, fmt.Errorf("inconsistent block header or transaction count")
	}
	// op-geth computes transaction hashes from the signed payload. The native
	// parser also consumes the separate mined transaction fields as supplied.
	txs := make(types.Transactions, len(body.Transactions))
	for i, data := range body.Transactions {
		var id struct {
			Hash      common.Hash     `json:"hash"`
			Index     *hexutil.Uint64 `json:"transactionIndex"`
			BlockHash common.Hash     `json:"blockHash"`
			Height    hexutil.Uint64  `json:"blockNumber"`
		}
		if err := json.Unmarshal(data, &id); err != nil {
			return nil, nil, fmt.Errorf("decode transaction metadata %d: %w", i, err)
		}
		if err := json.Unmarshal(data, &txs[i]); err != nil {
			return nil, nil, fmt.Errorf("decode transaction %d: %w", i, err)
		}
		if txs[i] == nil || id.Hash != txs[i].Hash() || id.BlockHash != body.Hash ||
			uint64(id.Height) != height || id.Index == nil || uint64(*id.Index) != uint64(i) {
			return nil, nil, fmt.Errorf("inconsistent transaction metadata at index %d", i)
		}
	}
	tx := txs[0]
	if !tx.IsDepositTx() || tx.Hash() != depositHash || tx.From() != common.HexToAddress("0xdeaddeaddeaddeaddeaddeaddeaddeaddead0001") ||
		tx.To() == nil || *tx.To() != common.HexToAddress("0x4200000000000000000000000000000000000015") ||
		types.DeriveSha(txs, trie.NewStackTrie(nil)) != header.TxHash {
		return nil, nil, fmt.Errorf("unverified L1 attributes deposit")
	}
	return &header, txs, nil
}

// Receipt roots commit to the ordered cumulative gas and logs, but not to
// transaction identities, sender, recipient, or the per-transaction gas fields.
func verifyOptimismReceipts(header *types.Header, txs types.Transactions, raw [][]byte, replacement []byte) error {
	var id struct {
		// op-geth narrows the wire quantity to uint8 before checking the trie.
		Type  hexutil.Uint64  `json:"type"`
		Index *hexutil.Uint64 `json:"transactionIndex"`
		From  common.Address  `json:"from"`
		To    common.Address  `json:"to"`
		// The native parser gives this Arbitrum field precedence over OP fees.
		GasUsedForL1 *hexutil.Uint64 `json:"gasUsedForL1"`
	}
	if err := json.Unmarshal(replacement, &id); err != nil {
		return err
	}
	if id.Type != types.DepositTxType || id.Index == nil || *id.Index != 0 ||
		id.From != txs[0].From() || id.To != *txs[0].To() || id.GasUsedForL1 != nil {
		return fmt.Errorf("replacement does not identify the L1 attributes deposit")
	}

	receipts := make(types.Receipts, len(raw))
	blockHash := header.Hash()
	var cumulative uint64
	for i, data := range raw {
		if i == 0 {
			data = replacement
		}
		var receipt types.Receipt
		if err := json.Unmarshal(data, &receipt); err != nil {
			return fmt.Errorf("decode receipt %d: %w", i, err)
		}
		// The trie encoder maps every nonzero status to success.
		if receipt.Status > types.ReceiptStatusSuccessful || len(receipt.PostState) != 0 {
			return fmt.Errorf("invalid receipt status at index %d", i)
		}
		if receipt.TxHash != txs[i].Hash() || receipt.BlockHash != blockHash || receipt.Type != txs[i].Type() ||
			receipt.BlockNumber == nil || receipt.BlockNumber.Cmp(header.Number) != 0 || receipt.TransactionIndex != uint(i) {
			return fmt.Errorf("receipt %d does not belong to this block position", i)
		}
		if receipt.CumulativeGasUsed < cumulative || receipt.CumulativeGasUsed-cumulative != receipt.GasUsed {
			return fmt.Errorf("inconsistent gas for receipt %d", i)
		}
		cumulative = receipt.CumulativeGasUsed
		receipts[i] = &receipt
	}
	deposit := receipts[0]
	if deposit.Status != types.ReceiptStatusSuccessful || deposit.GasUsed == 0 ||
		len(deposit.Logs) != 0 || deposit.Bloom != (types.Bloom{}) || cumulative != header.GasUsed {
		return fmt.Errorf("invalid L1 attributes receipt or block gas total")
	}
	// Deposits pay no fees. The native parser stores L1 quantities and blob gas price as uint64.
	if deposit.ContractAddress != (common.Address{}) ||
		(deposit.EffectiveGasPrice != nil && deposit.EffectiveGasPrice.Sign() != 0) ||
		(deposit.L1Fee != nil && deposit.L1Fee.Sign() != 0) ||
		(deposit.BlobGasPrice != nil && !deposit.BlobGasPrice.IsUint64()) ||
		(deposit.L1GasUsed != nil && !deposit.L1GasUsed.IsUint64()) ||
		(deposit.L1GasPrice != nil && !deposit.L1GasPrice.IsUint64()) {
		return fmt.Errorf("invalid deposit metadata")
	}
	if root := types.DeriveSha(receipts, trie.NewStackTrie(nil)); root != header.ReceiptHash {
		return fmt.Errorf("receipt root mismatch: calculated %s, expected %s", root, header.ReceiptHash)
	}
	return nil
}
