package bitcoin

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/btcsuite/btcd/btcutil"
	"github.com/go-playground/validator/v10"
	"golang.org/x/xerrors"

	"github.com/coinbase/chainstorage/internal/blockchain/parser/internal"
	"github.com/coinbase/chainstorage/internal/utils/log"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

// Post-quantum (PQ) transparent outputs carry no script. Their owner is the
// commitment to the script that may spend them (ZIP 273), so outputs and the
// inputs that spend them name it as the format byte, the scheme byte and the
// commitment, in hex.
const bitcoinScriptTypePqScriptHash = "pq_scripthash"

// zcashFeeBundleType identifies the fee entry of a v7 transaction's value
// pool deltas: https://zips.z.cash/zip-0248#protocol-bundles
const zcashFeeBundleType = 5

// zcashTxForFilter is a lightweight view over a raw transaction used by
// the shielded-tx filter. Raw JSON fields are kept opaque so we can
// classify without allocating into the shared BitcoinTransaction struct.
type zcashTxForFilter map[string]json.RawMessage

// ZcashCoinbaseBundle identifies a v7 coinbase transaction. It replaces the
// transparent input that identifies a coinbase in earlier versions.
// https://zips.z.cash/zip-0248#coinbase-bundle
type ZcashCoinbaseBundle struct {
	// CoinbaseData is chosen by the miner. Unlike the coinbase script of earlier
	// versions, it does not start with the block height.
	CoinbaseData BitcoinHexString `json:"coinbaseData"`
}

// ZcashPqOutput is an entry of a v7 transaction's pqvout.
// https://zips.z.cash/zip-0273#pq-outputs
type ZcashPqOutput struct {
	Value BitcoinDecimalQuantity `json:"value"`
	// N shares the index space of the legacy outputs and follows them.
	N          BitcoinQuantity  `json:"n"`
	Format     BitcoinQuantity  `json:"format"`
	Scheme     BitcoinQuantity  `json:"scheme"`
	Commitment BitcoinHexString `json:"commitment" validate:"required"`
}

// ZcashPqInput is an entry of a v7 transaction's pqvin. Its value and owner
// are those of the PQ output it spends.
type ZcashPqInput struct {
	TxId      BitcoinHexString  `json:"txid" validate:"required"`
	Vout      BitcoinQuantity   `json:"vout"`
	ScriptSig *BitcoinScriptSig `json:"scriptSig"`
	Sequence  BitcoinQuantity   `json:"sequence"`
}

// ZcashPqCoin marks the stored copy of a spent PQ output in the input
// transactions of a block. See ZcashPqOutput.SpentOutput.
type ZcashPqCoin struct {
	Format     BitcoinQuantity  `json:"format"`
	Scheme     BitcoinQuantity  `json:"scheme"`
	Commitment BitcoinHexString `json:"commitment" validate:"required"`
}

// ZcashValuePoolDelta is an entry of a v7 transaction's valuePoolDeltas: the
// net value one bundle adds to the transaction's transparent value pool.
// https://zips.z.cash/zip-0248#transaction-format
type ZcashValuePoolDelta struct {
	BundleType BitcoinQuantity `json:"bundleType"`
	ValueZat   int64           `json:"valueZat"`
}

// SpentOutput returns the copy of the PQ output that the client stores with
// the transaction spending it. The copy has the shape of a legacy output, so
// readers that predate PQ inputs accept it, and never look it up, because only
// a PQ input refers to it. Parsers read the PQ fields from its marker.
func (o *ZcashPqOutput) SpentOutput() *BitcoinTransactionOutput {
	return &BitcoinTransactionOutput{
		Value: o.Value,
		N:     o.N,
		ScriptPubKey: &BitcoinScriptPubKey{
			Hex:  BitcoinHexString(fmt.Sprintf("%02x%02x%s", o.Format.Value(), o.Scheme.Value(), strings.ToLower(o.Commitment.Value()))),
			Type: BitcoinString(bitcoinScriptTypeNonstandard),
		},
		PQ: &ZcashPqCoin{Format: o.Format, Scheme: o.Scheme, Commitment: o.Commitment},
	}
}

func (o *ZcashPqOutput) toApiBitcoinTransactionOutput(optView internal.ParseOptionsView) (*api.BitcoinTransactionOutput, error) {
	value, err := btcutil.NewAmount(o.Value.Value())
	if err != nil {
		return nil, xerrors.Errorf("failed to convert value %v to btc amount: %w", o.Value.Value(), err)
	}

	scriptPublicKey, err := zcashPqScriptPublicKey(o.Format.Value(), o.Scheme.Value(), o.Commitment.Value(), optView)
	if err != nil {
		return nil, err
	}

	return &api.BitcoinTransactionOutput{
		Value:           uint64(value),
		Index:           o.N.Value(),
		ScriptPublicKey: scriptPublicKey,
	}, nil
}

// zcashPqScriptPublicKey names the owner of a PQ output. ZIP 273 defines no
// address encoding for a PQ destination on its own, so the address is the hex of
// the format byte, the scheme byte and the commitment, which is what the output
// commits to.
func zcashPqScriptPublicKey(format, scheme uint64, commitment string, optView internal.ParseOptionsView) (*api.BitcoinScriptPublicKey, error) {
	if format > 0xff || scheme > 0xff {
		return nil, xerrors.Errorf("PQ output format %d or scheme %d is not a byte", format, scheme)
	}
	if _, err := hex.DecodeString(commitment); err != nil || len(commitment) == 0 {
		return nil, xerrors.Errorf("PQ output commitment %q is not hex", commitment)
	}

	owner := fmt.Sprintf("%02x%02x%s", format, scheme, strings.ToLower(commitment))
	scriptPublicKey := &api.BitcoinScriptPublicKey{
		Hex:     owner,
		Type:    bitcoinScriptTypePqScriptHash,
		Address: owner,
	}
	if optView.SkipScripts() {
		scriptPublicKey.Hex = ""
	}
	return scriptPublicKey, nil
}

func parseZcashPqVout(pqVout []*ZcashPqOutput, optView internal.ParseOptionsView) ([]*api.BitcoinTransactionOutput, error) {
	outputs := make([]*api.BitcoinTransactionOutput, len(pqVout))
	for i, pqOutput := range pqVout {
		output, err := pqOutput.toApiBitcoinTransactionOutput(optView)
		if err != nil {
			return nil, xerrors.Errorf("failed to convert PQ output [%d]: %w", i, err)
		}
		outputs[i] = output
	}
	return outputs, nil
}

// parseZcashPqVin returns the PQ inputs, numbered after the legacy inputs. A
// block stored before the client kept spent PQ outputs has none to look up:
// such an input keeps its outpoint but has no value or owner.
func parseZcashPqVin(
	pqVin []*ZcashPqInput, firstIndex uint64,
	metadataMap map[string][]*api.BitcoinTransactionOutput, optView internal.ParseOptionsView,
) ([]*api.BitcoinTransactionInput, error) {
	inputs := make([]*api.BitcoinTransactionInput, len(pqVin))
	for j, pqInput := range pqVin {
		input := &api.BitcoinTransactionInput{
			TransactionId:   pqInput.TxId.Value(),
			FromOutputIndex: pqInput.Vout.Value(),
			ScriptSignature: pqInput.ScriptSig.ToApiBitcoinScriptSignature(optView),
			Sequence:        pqInput.Sequence.Value(),
			Index:           firstIndex + uint64(j),
		}
		for _, output := range metadataMap[input.TransactionId] {
			if output.Index != input.FromOutputIndex {
				continue
			}
			if output.GetScriptPublicKey().GetType() != bitcoinScriptTypePqScriptHash {
				return nil, xerrors.Errorf("PQ input [%d] spends an output that is not a PQ output: %+v", j, output)
			}
			input.FromOutput = output
			break
		}
		inputs[j] = input
	}
	return inputs, nil
}

// zcashStatedFee returns the fee a v7 transaction states, which is the
// negation of its fee bundle's value pool delta.
func zcashStatedFee(deltas []*ZcashValuePoolDelta) (uint64, error) {
	for _, delta := range deltas {
		if delta.BundleType.Value() != zcashFeeBundleType {
			continue
		}
		if delta.ValueZat > 0 {
			return 0, xerrors.Errorf("fee bundle adds %d zatoshi to a transaction that is not a coinbase", delta.ValueZat)
		}
		return uint64(-delta.ValueZat), nil
	}
	return 0, nil
}

func NewZcashNativeParser(params internal.ParserParams, opts ...internal.ParserFactoryOption) (internal.NativeParser, error) {
	v := validator.New()
	v.RegisterStructValidation(validateBitcoinScriptPubKey, BitcoinScriptPubKey{})
	// Note: validateBitcoinTransactionVinVout is intentionally NOT registered.
	// Zcash shielded transactions can have empty vin (shielded-to-transparent)
	// or empty vout (transparent-to-shielded) and must pass struct validation
	// even though the subsequent txFilter will drop them from the output. A v7
	// coinbase has an empty vin too, and the txFilter keeps it.
	return &bitcoinNativeParserImpl{
		logger:       log.WithPackage(params.Logger),
		validate:     v,
		preprocessTx: backfillTxHashSingle,
		txFilter:     isTransparentZcashTx,
	}, nil
}

// isTransparentZcashTx keeps coinbase transactions, transactions with both
// vin and vout, and transactions with a PQ input or output. A PQ transaction
// is kept even when its other side is shielded, so that a PQ owner's history
// has no gaps; it is always v7, which states its fee. Matches the
// bitcoinNativeParserImpl.txFilter signature so it can be wired directly.
func isTransparentZcashTx(txRaw json.RawMessage) (bool, error) {
	var tx zcashTxForFilter
	if err := json.Unmarshal(txRaw, &tx); err != nil {
		return false, err
	}

	coinbase, err := isZcashCoinbaseTx(tx)
	if err != nil {
		return false, err
	}
	if coinbase {
		return true, nil
	}

	if hasMeaningfulJSONField(tx["pqvin"]) || hasMeaningfulJSONField(tx["pqvout"]) {
		return true, nil
	}

	return hasMeaningfulJSONField(tx["vin"]) && hasMeaningfulJSONField(tx["vout"]), nil
}

// isZcashCoinbaseTx checks whether a transaction is a coinbase: v7 has a
// coinbase bundle, earlier versions a "coinbase" field in the first vin entry.
func isZcashCoinbaseTx(tx zcashTxForFilter) (bool, error) {
	if hasMeaningfulJSONField(tx["coinbase"]) {
		return true, nil
	}

	vinRaw, ok := tx["vin"]
	if !ok || !hasMeaningfulJSONField(vinRaw) {
		return false, nil
	}

	var vin []json.RawMessage
	if err := json.Unmarshal(vinRaw, &vin); err != nil {
		return false, err
	}
	if len(vin) == 0 {
		return false, nil
	}

	var firstVin map[string]json.RawMessage
	if err := json.Unmarshal(vin[0], &firstVin); err != nil {
		return false, err
	}

	return hasMeaningfulJSONField(firstVin["coinbase"]), nil
}

func hasMeaningfulJSONField(raw json.RawMessage) bool {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return false
	}

	switch string(trimmed) {
	case "null", "[]", "{}":
		return false
	default:
		return true
	}
}
