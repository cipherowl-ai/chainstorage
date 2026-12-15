package s3

import (
	"bytes"
	"context"
	"io"
	"testing"
	"testing/iotest"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/uber-go/tally/v4"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"

	"github.com/coinbase/chainstorage/internal/config"
	s3mocks "github.com/coinbase/chainstorage/internal/s3/mocks"
	storageutils "github.com/coinbase/chainstorage/internal/storage/utils"
	"github.com/coinbase/chainstorage/internal/utils/testutil"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

type consolidationBody struct {
	io.Reader
	closed bool
}

func (b *consolidationBody) Close() error {
	b.closed = true
	return nil
}

func newConsolidationLoader(t *testing.T, sourceLimit, rawLimit int) (*blobStorageImpl, *s3mocks.MockClient) {
	t.Helper()
	cfg := &config.Config{}
	cfg.AWS.Bucket = "legacy"
	cfg.AWS.BlockStorage.Generations = map[string]config.BlockStorageGenerationConfig{"v2": {Bucket: "v2-blocks"}}
	cfg.AWS.Storage.Consolidation.MaxSourceBlockBytes = uint64(sourceLimit)
	cfg.AWS.Storage.Consolidation.MaxRawBlockBytes = uint64(rawLimit)
	client := s3mocks.NewMockClient(gomock.NewController(t))
	return &blobStorageImpl{config: cfg, client: client, blobStorageMetrics: newBlobStorageMetrics(tally.NoopScope)}, client
}

func TestLoadConsolidationInput(t *testing.T) {
	for _, codec := range []api.Compression{api.Compression_NONE, api.Compression_GZIP, api.Compression_ZSTD} {
		t.Run(codec.String(), func(t *testing.T) {
			require := testutil.Require(t)
			key, err := storageutils.GetObjectKey("block", codec)
			require.NoError(err)
			metadata := &api.BlockMetadata{Tag: 1, Hash: "abc", Height: 42, ParentHash: "def", ObjectKeyMain: key, StorageGeneration: "v2"}
			original := proto.Clone(metadata)
			block := &api.Block{
				Metadata: &api.BlockMetadata{Tag: 1, Hash: "abc", Height: 42, ParentHash: "old", ObjectKeyMain: "stale"},
				Blobdata: &api.Block_Ethereum{Ethereum: &api.EthereumBlobdata{Header: bytes.Repeat([]byte{1}, 4096)}},
			}
			raw, err := proto.Marshal(block)
			require.NoError(err)
			source, err := storageutils.Compress(raw, codec)
			require.NoError(err)
			block.Metadata = metadata
			want, err := proto.Marshal(storageutils.CloneBlockWithoutStoragePlacement(block))
			require.NoError(err)

			storage, client := newConsolidationLoader(t, len(source), len(raw))
			for _, length := range []*int64{aws.Int64(int64(len(source))), nil} {
				body := &consolidationBody{Reader: bytes.NewReader(source)}
				client.EXPECT().GetObject(gomock.Any(), &awss3.GetObjectInput{Bucket: aws.String("v2-blocks"), Key: aws.String(key)}).
					Return(&awss3.GetObjectOutput{Body: body, ContentLength: length}, nil)
				got, err := storage.loadConsolidationInput(t.Context(), metadata)
				require.NoError(err)
				require.Equal(want, got)
				require.Equal(original, metadata)
				require.True(body.closed)
			}
		})
	}
}

func TestLoadConsolidationInputInvalidPlacement(t *testing.T) {
	storage, _ := newConsolidationLoader(t, 100, 100)
	for name, metadata := range map[string]*api.BlockMetadata{
		"nil":        nil,
		"no key":     {Hash: "abc"},
		"no hash":    {ObjectKeyMain: "block"},
		"skipped":    {ObjectKeyMain: "block", Hash: "abc", Skipped: true},
		"CSCB":       {ObjectKeyMain: "block", Hash: "abc", ObjectFormat: api.BlockObjectFormat_BLOCK_OBJECT_FORMAT_CSCB_BATCH},
		"offset":     {ObjectKeyMain: "block", Hash: "abc", ByteOffset: 1},
		"length":     {ObjectKeyMain: "block", Hash: "abc", ByteLength: 1},
		"generation": {ObjectKeyMain: "block", Hash: "abc", StorageGeneration: "v3"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := storage.loadConsolidationInput(t.Context(), metadata)
			testutil.Require(t).Error(err)
		})
	}
}

func TestLoadConsolidationInputIdentity(t *testing.T) {
	metadata := &api.BlockMetadata{Tag: 1, Hash: "abc", Height: 42, ObjectKeyMain: "block"}
	for name, embedded := range map[string]*api.BlockMetadata{
		"missing": nil,
		"skipped": {Tag: 1, Hash: "abc", Height: 42, Skipped: true},
		"tag":     {Tag: 2, Hash: "abc", Height: 42},
		"hash":    {Tag: 1, Hash: "xyz", Height: 42},
		"height":  {Tag: 1, Hash: "abc", Height: 41},
	} {
		t.Run(name, func(t *testing.T) {
			require := testutil.Require(t)
			storage, client := newConsolidationLoader(t, 100, 100)
			raw, err := proto.Marshal(&api.Block{Metadata: embedded})
			require.NoError(err)
			body := &consolidationBody{Reader: bytes.NewReader(raw)}
			client.EXPECT().GetObject(gomock.Any(), gomock.Any()).Return(&awss3.GetObjectOutput{Body: body}, nil)
			_, err = storage.loadConsolidationInput(t.Context(), metadata)
			require.ErrorContains(err, "does not match")
			require.True(body.closed)
		})
	}
}

func TestLoadConsolidationInputLimits(t *testing.T) {
	require := testutil.Require(t)
	raw, err := proto.Marshal(&api.Block{
		Metadata: &api.BlockMetadata{Hash: "abc"},
		Blobdata: &api.Block_Ethereum{Ethereum: &api.EthereumBlobdata{Header: bytes.Repeat([]byte{1}, 4096)}},
	})
	require.NoError(err)
	gzip, err := storageutils.Compress(raw, api.Compression_GZIP)
	require.NoError(err)
	zstd, err := storageutils.Compress(raw, api.Compression_ZSTD)
	require.NoError(err)
	// A Zstd frame header advertising a 16 KiB window before any payload.
	largeWindow := []byte{0x28, 0xb5, 0x2f, 0xfd, 0, 0x20}

	for _, tc := range []struct {
		name        string
		key         string
		data        []byte
		length      *int64
		sourceLimit int
		rawLimit    int
		wantError   string
	}{
		{"oversized header", "block.gzip", gzip, aws.Int64(1 << 40), len(gzip), len(raw), "invalid content length"},
		{"negative header", "block", raw, aws.Int64(-1), len(raw), len(raw), "invalid content length"},
		{"short body", "block", raw, aws.Int64(int64(len(raw) + 1)), len(raw) + 1, len(raw) + 1, "source length mismatch"},
		{"long body", "block", raw, aws.Int64(int64(len(raw) - 1)), len(raw), len(raw), "source length mismatch"},
		{"missing length overflow", "block.gzip", gzip, nil, len(gzip) - 1, len(raw), "source exceeds"},
		{"gzip expansion", "block.gzip", gzip, nil, len(gzip), len(raw) - 1, "decoded input exceeds"},
		{"zstd expansion", "block.zstd", bytes.Repeat(zstd, 2), nil, 2 * len(zstd), len(raw), "decoded input exceeds"},
		{"zstd window", "block.zstd", largeWindow, nil, len(largeWindow), len(raw), "window size exceeded"},
		{"metadata expansion", "block", raw, nil, len(raw), len(raw), "normalized consolidation input"},
		{"truncated gzip", "block.gzip", gzip[:len(gzip)-1], nil, len(gzip), len(raw), "unexpected EOF"},
		{"truncated zstd", "block.zstd", zstd[:len(zstd)-1], nil, len(zstd), len(raw), "unexpected EOF"},
		{"malformed protobuf", "block", []byte{0xff}, nil, 1, 1, "unmarshal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require := testutil.Require(t)
			storage, client := newConsolidationLoader(t, tc.sourceLimit, tc.rawLimit)
			reader := bytes.NewReader(tc.data)
			body := &consolidationBody{Reader: reader}
			client.EXPECT().GetObject(gomock.Any(), &awss3.GetObjectInput{Bucket: aws.String("legacy"), Key: aws.String(tc.key)}).
				Return(&awss3.GetObjectOutput{Body: body, ContentLength: tc.length}, nil)
			got, err := storage.loadConsolidationInput(t.Context(), &api.BlockMetadata{Hash: "abc", ObjectKeyMain: tc.key, ParentHash: "parent"})
			require.ErrorContains(err, tc.wantError)
			require.Nil(got)
			require.True(body.closed)
			if tc.wantError == "invalid content length" {
				require.Equal(len(tc.data), reader.Len())
			}
		})
	}
}

func TestLoadConsolidationInputReadFailure(t *testing.T) {
	require := testutil.Require(t)
	storage, client := newConsolidationLoader(t, 100, 100)
	metadata := &api.BlockMetadata{Hash: "abc", ObjectKeyMain: "block"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := storage.loadConsolidationInput(ctx, metadata)
	require.ErrorIs(err, context.Canceled)

	client.EXPECT().GetObject(gomock.Any(), gomock.Any()).Return(&awss3.GetObjectOutput{}, nil)
	_, err = storage.loadConsolidationInput(t.Context(), metadata)
	require.ErrorContains(err, "missing S3 body")

	for _, readErr := range []error{context.Canceled, context.DeadlineExceeded} {
		body := &consolidationBody{Reader: iotest.ErrReader(readErr)}
		client.EXPECT().GetObject(gomock.Any(), gomock.Any()).Return(&awss3.GetObjectOutput{Body: body}, nil)
		_, err = storage.loadConsolidationInput(t.Context(), metadata)
		require.ErrorIs(err, readErr)
		require.True(body.closed)
	}
}

func TestLoadConsolidationInputInterruptedBody(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int
	}{
		{"retry", 1},
		{"exhausted", manager.DefaultPartBodyMaxRetries + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require := testutil.Require(t)
			storage, client := newConsolidationLoader(t, 1024, 1024)
			metadata := &api.BlockMetadata{Hash: "abc", ObjectKeyMain: "block.zstd"}
			raw, err := proto.Marshal(&api.Block{Metadata: &api.BlockMetadata{Hash: "abc"}})
			require.NoError(err)
			frame, err := storageutils.Compress(raw, api.Compression_ZSTD)
			require.NoError(err)
			attempts := min(tc.failures+1, manager.DefaultPartBodyMaxRetries+1)
			var previous *consolidationBody
			client.EXPECT().GetObject(gomock.Any(), gomock.Any()).Times(attempts).
				DoAndReturn(func(context.Context, *awss3.GetObjectInput, ...func(*awss3.Options)) (*awss3.GetObjectOutput, error) {
					if previous != nil {
						require.True(previous.closed)
					}
					var r io.Reader = bytes.NewReader(frame)
					if tc.failures > 0 {
						tc.failures--
						r = io.MultiReader(bytes.NewReader(frame[:4]), iotest.ErrReader(io.ErrUnexpectedEOF))
					}
					previous = &consolidationBody{Reader: r}
					return &awss3.GetObjectOutput{Body: previous, ContentLength: aws.Int64(int64(len(frame)))}, nil
				})
			got, err := storage.loadConsolidationInput(t.Context(), metadata)
			if tc.name == "exhausted" {
				require.ErrorIs(err, io.ErrUnexpectedEOF)
				require.Nil(got)
			} else {
				require.NoError(err)
				require.Equal(raw, got)
			}
			require.True(previous.closed)
		})
	}
}
