package activity

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdkactivity "go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
	"go.uber.org/fx"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"

	"github.com/coinbase/chainstorage/internal/cadence"
	"github.com/coinbase/chainstorage/internal/config"
	"github.com/coinbase/chainstorage/internal/s3"
	"github.com/coinbase/chainstorage/internal/storage/blobstorage"
	"github.com/coinbase/chainstorage/internal/storage/blobstorage/cscb"
	"github.com/coinbase/chainstorage/internal/storage/metastorage"
	metastoragemocks "github.com/coinbase/chainstorage/internal/storage/metastorage/mocks"
	storageutils "github.com/coinbase/chainstorage/internal/storage/utils"
	"github.com/coinbase/chainstorage/internal/utils/testapp"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

func TestStreamingConsolidationReusesUploadedObjectAfterPersistenceFailure(t *testing.T) {
	const count = 5
	records, blocks := makeConsolidatorFixture(count, 1000)
	cfg, err := config.New(config.WithBlockchain(blocks[0].Blockchain), config.WithNetwork(blocks[0].Network))
	require.NoError(t, err)
	cfg.AWS.Bucket = "test-blocks"
	cfg.AWS.Storage.Consolidation = config.ConsolidationConfig{
		Enabled: true, Mode: config.ConsolidationModeAutoConsolidate, DedicatedStreamingWorker: true,
		Codec: api.Compression_ZSTD, CodecLevel: 1,
		MaxBlocks: count, CompressionChunkBlocks: 2, ShardSize: 10000,
		MaxInflightRawBlocks: 2, MaxInflightRawBytes: 8192, MaxRawBlockBytes: 4096, MaxSourceBlockBytes: 4096,
		MaxCompressedBytes: 1 << 20, MaxUncompressedBytes: 1 << 20,
		// Force the compressed object onto disk so a cleanup check exercises the spill path.
		MemoryBudgetBytes: aws.Uint64(256), LocalSpillDir: t.TempDir(), LocalSpillMaxBytes: aws.Uint64(1 << 20),
		SingleBlockObjectRetention: config.DefaultSingleBlockObjectRetention,
	}
	spillDir := cfg.AWS.Storage.Consolidation.LocalSpillDir
	store := &streamingS3Fixture{t: t, spillDir: spillDir, inputs: make(map[string][]byte)}
	for i, block := range blocks {
		block.Blobdata = &api.Block_Ethereum{Ethereum: &api.EthereumBlobdata{Header: []byte(block.Metadata.Hash)}}
		blocks[i] = storageutils.CloneBlockWithoutStoragePlacement(block)
		raw, err := proto.Marshal(blocks[i])
		require.NoError(t, err)
		store.inputs[block.Metadata.ObjectKeyMain], err = storageutils.Compress(raw, api.Compression_GZIP)
		require.NoError(t, err)
	}
	server := httptest.NewServer(store)
	defer server.Close()
	client := awss3.New(awss3.Options{
		Region: "us-east-1", BaseEndpoint: aws.String(server.URL), UsePathStyle: true,
		Credentials: aws.AnonymousCredentials{}, RetryMaxAttempts: 1,
	})

	env := &cadence.TestEnv{TestWorkflowEnvironment: new(testsuite.WorkflowTestSuite).NewTestWorkflowEnvironment()}
	meta := metastoragemocks.NewMockMetaStorage(gomock.NewController(t))
	var activity *BatchConsolidator
	app := testapp.NewWithoutEndpoints(t, Module, blobstorage.Module, testapp.WithConfig(cfg), cadence.WithTestEnv(env),
		fx.Provide(func() metastorage.MetaStorage { return meta }),
		fx.Provide(func() s3.Client { return client }),
		fx.Provide(func() s3.Downloader { return manager.NewDownloader(client) }),
		fx.Provide(func() s3.Uploader { return manager.NewUploader(client) }),
		fx.Populate(&activity),
	)
	defer app.Close()

	request := &BatchConsolidatorRequest{
		Mode: config.ConsolidationModeAutoConsolidate, Tag: 2, StartHeight: 1000, EndHeight: 1000 + count, MaxBlocks: count,
	}
	window := func() *gomock.Call {
		return meta.EXPECT().GetBlocksByHeightRange(gomock.Any(), request.Tag, request.StartHeight, request.EndHeight).
			Return(makeCanonicalWindow(count, request.StartHeight), nil)
	}
	promote := func(n uint64) *gomock.Call {
		return meta.EXPECT().PromoteBlockConsolidationShadows(gomock.Any(), request.Tag, request.StartHeight, request.EndHeight, request.MaxBlocks, config.DefaultSingleBlockObjectRetention).
			Return(&metastorage.ConsolidationPromotionResult{Blocks: n}, nil)
	}
	scan := func() *gomock.Call {
		return meta.EXPECT().GetBlocksMissingConsolidationShadow(gomock.Any(), request.Tag, request.StartHeight, request.EndHeight, request.MaxBlocks).
			Return(records, nil)
	}
	var persisted [][]*metastorage.ConsolidationShadowPlacement
	persist := func(attempt int32, err error) *gomock.Call {
		return meta.EXPECT().PersistBlockConsolidationShadows(gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, placements []*metastorage.ConsolidationShadowPlacement) error {
				assert.Equal(t, attempt, sdkactivity.GetInfo(ctx).Attempt)
				store.mu.Lock()
				defer store.mu.Unlock()
				assert.NotEmpty(t, store.object)
				assert.Equal(t, int(attempt), store.verified)
				entries, readErr := os.ReadDir(spillDir)
				assert.NoError(t, readErr)
				assert.Empty(t, entries)
				persisted = append(persisted, placements)
				return err
			})
	}
	// Pre-scan promotion finds no shadows on either attempt. Only the successful write can advance the window.
	gomock.InOrder(
		window(), promote(0), scan(), persist(1, errors.New("transient metadata write failure")),
		window(), promote(0), scan(), persist(2, nil), promote(count),
	)
	env.ExecuteWorkflow(func(ctx workflow.Context) (*BatchConsolidatorResponse, error) {
		ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
			StartToCloseTimeout: time.Minute, RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 2},
		})
		return activity.Execute(ctx, request)
	})
	require.NoError(t, env.GetWorkflowError())
	var result BatchConsolidatorResponse
	require.NoError(t, env.GetWorkflowResult(&result))
	store.mu.Lock()
	defer store.mu.Unlock()
	require.Equal(t, BatchConsolidatorResponse{
		StartHeight: request.StartHeight, EndHeight: request.EndHeight,
		ScannedBlocks: count, ConsolidatedBlocks: count, PromotedBlocks: count, ObjectKey: store.key,
	}, result)
	require.Len(t, persisted, 2)
	require.Equal(t, persisted[0], persisted[1])
	require.Len(t, persisted[1], count)

	// Decode the actual PUT body directly. BlobStorage.Download would replace embedded metadata.
	index, err := cscb.ParseIndex(store.object)
	require.NoError(t, err)
	require.Len(t, index.Blocks, count)
	var offset uint64
	for i, placement := range persisted[1] {
		source := records[i]
		length := uint64(proto.Size(blocks[i]))
		require.Equal(t, uint64(source.ID), index.Blocks[i].MetadataID)
		require.Equal(t, &metastorage.ConsolidationShadowPlacement{
			BlockMetadataID: source.ID, Tag: source.Metadata.Tag, Height: source.Metadata.Height, Hash: source.Metadata.Hash,
			SingleBlockObjectKeyMain: source.Metadata.ObjectKeyMain, ConsolidatedObjectKeyMain: store.key,
			ObjectFormat: api.BlockObjectFormat_BLOCK_OBJECT_FORMAT_CSCB_BATCH,
			ByteOffset:   offset, ByteLength: length, UncompressedLength: length,
		}, placement)
		offset += length
		descriptor, chunk, err := index.LookupBlock(&api.BlockMetadata{
			Height: placement.Height, Hash: placement.Hash, ByteOffset: placement.ByteOffset, ByteLength: placement.ByteLength,
		})
		require.NoError(t, err)
		frame := store.object[chunk.CompressedPayloadOffset : chunk.CompressedPayloadOffset+chunk.CompressedLength]
		payloads, err := cscb.ExtractBlockPayloadsFromChunkFrame(bytes.NewReader(frame), index.Header.Codec, chunk, []*cscb.BlockDescriptor{descriptor})
		require.NoError(t, err)
		require.Len(t, payloads, 1)
		var decoded api.Block
		require.NoError(t, proto.Unmarshal(payloads[0], &decoded))
		require.True(t, proto.Equal(blocks[i], &decoded), "payload at height %d changed", placement.Height)
	}
}

type streamingS3Fixture struct {
	t        *testing.T
	spillDir string
	inputs   map[string][]byte
	mu       sync.Mutex
	key      string
	object   []byte
	verified int
}

func (s *streamingS3Fixture) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := strings.TrimPrefix(r.URL.Path, "/test-blocks/")
	if r.Method == http.MethodGet {
		data, ok := s.inputs[key]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(data)))
		_, _ = w.Write(data)
		return
	}

	entries, err := os.ReadDir(s.spillDir)
	assert.NoError(s.t, err)
	assert.Len(s.t, entries, 1, "only the encoded object may remain during publication")
	switch r.Method {
	case http.MethodHead:
		if s.object == nil {
			http.NotFound(w, r)
			return
		}
		assert.Equal(s.t, s.key, key)
		w.Header().Set("Content-Length", strconv.Itoa(len(s.object)))
		w.Header().Set("X-Amz-Meta-Chainstorage-Sha256", fmt.Sprintf("%x", sha256.Sum256(s.object)))
		s.verified++
	case http.MethodPut:
		assert.Nil(s.t, s.object, "retry must reuse the uploaded object")
		assert.Equal(s.t, "*", r.Header.Get("If-None-Match"))
		s.key = key
		s.object, err = io.ReadAll(r.Body)
		assert.NoError(s.t, err)
		assert.Equal(s.t, r.ContentLength, int64(len(s.object)))
		digest := fmt.Sprintf("%x", sha256.Sum256(s.object))
		assert.Equal(s.t, digest, r.Header.Get("X-Amz-Meta-Chainstorage-Sha256"))
		assert.Contains(s.t, key, digest)
	default:
		http.Error(w, "unexpected request", http.StatusBadRequest)
	}
}

func (s *BatchConsolidatorTestSuite) TestDedicatedWorkerRefusesStagingBeforeStorageAccess() {
	c := &s.batchConsolidator.config.AWS.Storage.Consolidation
	c.DedicatedStreamingWorker = true
	c.Mode = config.ConsolidationModeAutoConsolidate
	for _, mode := range []config.ConsolidationMode{config.ConsolidationModeHistoricalBackfill, config.ConsolidationModeRepairExistingCSCB, config.ConsolidationModeShadowDualWrite} {
		_, err := s.batchConsolidator.execute(context.Background(), &BatchConsolidatorRequest{Tag: 2, StartHeight: 100, EndHeight: 200, MaxBlocks: 100, Mode: mode})
		require.ErrorContains(s.T(), err, "dedicated streaming worker refuses")
	}
}
