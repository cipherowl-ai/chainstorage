package activity

import (
	"context"

	"go.temporal.io/sdk/workflow"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"golang.org/x/xerrors"

	"github.com/coinbase/chainstorage/internal/cadence"
	"github.com/coinbase/chainstorage/internal/config"
	"github.com/coinbase/chainstorage/internal/gateway"
	"github.com/coinbase/chainstorage/internal/utils/fxparams"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

type (
	LatestBlock struct {
		baseActivity
		byTag  baseActivity
		config *config.Config
		logger *zap.Logger
		client gateway.Client
	}

	LatestBlockParams struct {
		fx.In
		fxparams.Params
		Runtime cadence.Runtime
		Client  gateway.Client
	}

	LatestBlockRequest struct {
		Tag uint32 `json:",omitempty"`
	}

	LatestBlockResponse struct {
		Height uint64
	}
)

func NewLatestBlock(params LatestBlockParams) *LatestBlock {
	r := &LatestBlock{
		baseActivity: newBaseActivity(ActivityLatestBlock, params.Runtime),
		byTag:        newBaseActivity(ActivityLatestBlockByTag, params.Runtime),
		config:       params.Config,
		logger:       params.Logger,
		client:       params.Client,
	}
	r.register(r.execute)
	r.byTag.register(r.execute)
	return r
}

func (r *LatestBlock) Execute(ctx workflow.Context, request *LatestBlockRequest) (*LatestBlockResponse, error) {
	var response LatestBlockResponse
	handler := &r.baseActivity
	if request.Tag != 0 {
		handler = &r.byTag
	}
	err := handler.executeActivity(ctx, request, &response)
	return &response, err
}

func (r *LatestBlock) execute(ctx context.Context, request *LatestBlockRequest) (*LatestBlockResponse, error) {
	if err := r.validateRequest(request); err != nil {
		return nil, err
	}

	logger := r.getLogger(ctx).With(zap.Reflect("request", request))

	latestBlock, err := r.client.GetLatestBlock(ctx, &api.GetLatestBlockRequest{Tag: request.Tag})
	if err != nil {
		return nil, xerrors.Errorf("failed to get chainstorage latest block: %w", err)
	}
	if request.Tag != 0 && latestBlock.GetTag() != request.Tag {
		return nil, xerrors.Errorf("latest block tag %d does not match requested tag %d", latestBlock.GetTag(), request.Tag)
	}

	logger.Debug("GetLatestBlock",
		zap.Uint64("height", latestBlock.GetHeight()),
		zap.String("hash", latestBlock.GetHash()),
	)

	return &LatestBlockResponse{
		Height: latestBlock.GetHeight(),
	}, nil
}
