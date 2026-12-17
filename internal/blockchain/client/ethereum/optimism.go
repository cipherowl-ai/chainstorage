package ethereum

import (
	"github.com/coinbase/chainstorage/internal/blockchain/client/internal"
	"github.com/coinbase/chainstorage/protos/coinbase/c3/common"
)

// HasOptimismL1Attributes identifies OP Mainnet blocks whose first transaction
// must be an L1 attributes deposit. Bedrock's transition block is the L2 genesis.
func HasOptimismL1Attributes(network common.Network, height uint64) bool {
	const bedrockGenesis = 105_235_063
	return network == common.Network_NETWORK_OPTIMISM_MAINNET && height > bedrockGenesis
}

func NewOptimismClientFactory(params internal.JsonrpcClientParams) internal.ClientFactory {
	// Optimism shares the same data schema as Ethereum since it is an EVM chain.
	return NewEthereumClientFactory(params)
}
