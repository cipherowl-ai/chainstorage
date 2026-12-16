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
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

// OP Mainnet begins each L2 block after the Bedrock transition with an L1 attributes deposit.
const optimismBedrockHeight = 105_235_063

// The upstream duplicate-transaction fallback copies identifiers but drops the
// execution result. Only this shape warrants a node request and trie verification.
func (a *Replicator) repairOptimismDeposit(ctx context.Context, file *api.BlockFile, raw []byte) ([]byte, bool, error) {
	var block api.Block
	if err := proto.Unmarshal(raw, &block); err != nil {
		return nil, false, fmt.Errorf("decode Optimism block: %w", err)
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
		Type       hexutil.Uint64    `json:"type"`
		Status     hexutil.Uint64    `json:"status"`
		GasUsed    hexutil.Uint64    `json:"gasUsed"`
		Cumulative hexutil.Uint64    `json:"cumulativeGasUsed"`
		LogsBloom  string            `json:"logsBloom"`
		Logs       []json.RawMessage `json:"logs"`
	}
	if err := json.Unmarshal(receipts[0], &first); err != nil {
		return nil, false, fmt.Errorf("decode L1 attributes receipt: %w", err)
	}
	if len(first.LogsBloom) == 2+2*types.BloomByteLength {
		return raw, false, nil
	}
	if first.LogsBloom != "" || first.Logs != nil || first.Status != 0 || first.Type != 0 ||
		first.GasUsed != 0 || first.Cumulative != 0 || first.Index == nil || *first.Index != 0 ||
		first.BlockHash.Hex() != file.Hash || uint64(first.Height) != file.Height {
		return nil, false, fmt.Errorf("unrecognized malformed deposit receipt")
	}

	var header types.Header
	if err := json.Unmarshal(blob.Header, &header); err != nil {
		return nil, false, fmt.Errorf("decode header: %w", err)
	}
	var body struct {
		Hash         common.Hash       `json:"hash"`
		Transactions []json.RawMessage `json:"transactions"`
	}
	if err := json.Unmarshal(blob.Header, &body); err != nil {
		return nil, false, fmt.Errorf("decode transactions: %w", err)
	}
	if header.Hash() != first.BlockHash || body.Hash != first.BlockHash || !header.Number.IsUint64() ||
		header.Number.Uint64() != file.Height || len(body.Transactions) != len(receipts) ||
		block.GetMetadata().GetHash() != file.Hash || block.GetMetadata().GetHeight() != file.Height {
		return nil, false, fmt.Errorf("inconsistent block header or transaction count")
	}
	// op-geth computes transaction hashes from the signed payload. The native
	// parser also consumes the separate mined transaction fields as supplied.
	txs := make(types.Transactions, len(receipts))
	for i, data := range body.Transactions {
		var id struct {
			Hash      common.Hash     `json:"hash"`
			Index     *hexutil.Uint64 `json:"transactionIndex"`
			BlockHash common.Hash     `json:"blockHash"`
			Height    hexutil.Uint64  `json:"blockNumber"`
		}
		if err := json.Unmarshal(data, &id); err != nil {
			return nil, false, fmt.Errorf("decode transaction metadata %d: %w", i, err)
		}
		if err := json.Unmarshal(data, &txs[i]); err != nil {
			return nil, false, fmt.Errorf("decode transaction %d: %w", i, err)
		}
		if txs[i] == nil || id.Hash != txs[i].Hash() || id.BlockHash != body.Hash ||
			uint64(id.Height) != file.Height || id.Index == nil || uint64(*id.Index) != uint64(i) {
			return nil, false, fmt.Errorf("inconsistent transaction metadata at index %d", i)
		}
	}
	tx := txs[0]
	if !tx.IsDepositTx() || tx.Hash() != first.Hash || tx.From() != common.HexToAddress("0xdeaddeaddeaddeaddeaddeaddeaddeaddead0001") ||
		tx.To() == nil || *tx.To() != common.HexToAddress("0x4200000000000000000000000000000000000015") ||
		types.DeriveSha(txs, trie.NewStackTrie(nil)) != header.TxHash {
		return nil, false, fmt.Errorf("unverified L1 attributes deposit")
	}

	if a.masterRPC == nil {
		return nil, false, fmt.Errorf("missing master RPC client for deposit repair")
	}
	resp, err := a.masterRPC.Call(ctx, &jsonrpc.RequestMethod{Name: "eth_getTransactionReceipt", Timeout: 20 * time.Second}, jsonrpc.Params{tx.Hash().Hex()})
	if err != nil {
		return nil, false, fmt.Errorf("retrieve deposit receipt: %w", err)
	}
	if resp == nil || resp.Error != nil || jsonrpc.IsNullOrEmpty(resp.Result) {
		return nil, false, fmt.Errorf("no replacement receipt for %s", tx.Hash())
	}
	if err := verifyOptimismReceipts(&header, txs, receipts, resp.Result); err != nil {
		return nil, false, err
	}
	receipts[0] = resp.Result
	encoded, err := proto.Marshal(&block)
	if err != nil {
		return nil, false, fmt.Errorf("marshal repaired block: %w", err)
	}
	a.logger.Warn("Recovered Optimism L1 attributes receipt", zap.Uint64("height", file.Height), zap.String("transaction_hash", tx.Hash().Hex()))
	return encoded, true, nil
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
	}
	if err := json.Unmarshal(replacement, &id); err != nil {
		return err
	}
	if id.Type != types.DepositTxType || id.Index == nil || *id.Index != 0 || id.From != txs[0].From() || id.To != *txs[0].To() {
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
	if receipts[0].Status != types.ReceiptStatusSuccessful || receipts[0].GasUsed == 0 ||
		len(receipts[0].Logs) != 0 || receipts[0].Bloom != (types.Bloom{}) || cumulative != header.GasUsed {
		return fmt.Errorf("invalid L1 attributes receipt or block gas total")
	}
	if root := types.DeriveSha(receipts, trie.NewStackTrie(nil)); root != header.ReceiptHash {
		return fmt.Errorf("receipt root mismatch: calculated %s, expected %s", root, header.ReceiptHash)
	}
	return nil
}
