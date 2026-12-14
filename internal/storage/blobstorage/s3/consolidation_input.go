package s3

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/protobuf/proto"

	storageutils "github.com/coinbase/chainstorage/internal/storage/utils"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

func (s *blobStorageImpl) loadConsolidationInput(ctx context.Context, metadata *api.BlockMetadata) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	key := metadata.GetObjectKeyMain()
	if key == "" || metadata.GetHash() == "" || metadata.GetSkipped() ||
		metadata.GetObjectFormat() != api.BlockObjectFormat_BLOCK_OBJECT_FORMAT_SINGLE_BLOCK ||
		metadata.GetByteOffset() != 0 || metadata.GetByteLength() != 0 {
		return nil, fmt.Errorf("expected single-block source for height %d", metadata.GetHeight())
	}
	bucket, err := s.bucketForMetadata(metadata)
	if err != nil {
		return nil, err
	}
	data, err := s.readConsolidationInput(ctx, bucket, key)
	if err != nil {
		return nil, fmt.Errorf("read consolidation input (bucket=%s, key=%s): %w", bucket, key, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var block api.Block
	if err := proto.Unmarshal(data, &block); err != nil {
		return nil, fmt.Errorf("unmarshal consolidation input %s: %w", key, err)
	}
	actual := block.Metadata
	if actual == nil || actual.Skipped || actual.Tag != metadata.Tag || actual.Height != metadata.Height || actual.Hash != metadata.Hash {
		return nil, fmt.Errorf("consolidation input %s does not match block at height %d", key, metadata.Height)
	}

	// Only the authoritative metadata is shared. Cloning the private payload would duplicate every trace.
	block.Metadata = storageutils.CloneBlockWithoutStoragePlacement(&api.Block{Metadata: metadata}).Metadata
	if uint64(proto.Size(&block)) > s.config.AWS.Storage.Consolidation.MaxRawBlockBytes {
		return nil, fmt.Errorf("normalized consolidation input %s exceeds raw block limit", key)
	}
	return proto.Marshal(&block)
}

func (s *blobStorageImpl) readConsolidationInput(ctx context.Context, bucket, key string) ([]byte, error) {
	output, err := s.client.GetObject(ctx, &awss3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		return nil, err
	}
	if output == nil || output.Body == nil {
		return nil, fmt.Errorf("missing S3 body")
	}
	defer func() { _ = output.Body.Close() }()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	limits := s.config.AWS.Storage.Consolidation
	sourceLimit := limits.MaxSourceBlockBytes
	codec := storageutils.GetCompressionType(key)
	if codec == api.Compression_NONE {
		sourceLimit = min(sourceLimit, limits.MaxRawBlockBytes)
	}
	if length := output.ContentLength; length != nil {
		if *length <= 0 || uint64(*length) > sourceLimit {
			return nil, fmt.Errorf("invalid content length %d (limit %d)", *length, sourceLimit)
		}
		sourceLimit = uint64(*length)
	}

	// Probe one byte past each bound. A decoder can accept EOF at a frame boundary,
	// so a plain LimitReader at the advertised length could hide a longer body.
	source := &io.LimitedReader{R: output.Body, N: int64(sourceLimit) + 1}
	decoded, err := consolidationDecoder(source, codec, limits.MaxRawBlockBytes)
	if err != nil {
		return nil, err
	}
	defer func() { _ = decoded.Close() }()
	data, err := io.ReadAll(io.LimitReader(decoded, int64(limits.MaxRawBlockBytes)+1))
	if err != nil {
		return nil, err
	}
	if uint64(len(data)) > limits.MaxRawBlockBytes {
		return nil, fmt.Errorf("decoded input exceeds raw block limit %d", limits.MaxRawBlockBytes)
	}
	size := int64(sourceLimit) + 1 - source.N
	if output.ContentLength != nil && size != *output.ContentLength {
		return nil, fmt.Errorf("source length mismatch: read %d, expected %d", size, *output.ContentLength)
	}
	if source.N == 0 {
		return nil, fmt.Errorf("source exceeds block limit %d", sourceLimit)
	}
	s.blobStorageMetrics.blobDownloadedSize.Record(time.Duration(size) * time.Millisecond)
	return data, nil
}

func consolidationDecoder(source io.Reader, codec api.Compression, rawLimit uint64) (io.ReadCloser, error) {
	if codec != api.Compression_ZSTD {
		return storageutils.DecompressReader(source, codec)
	}
	// A frame can request a large history window before returning any decoded bytes.
	// Keep the shared decoder's ceiling, tightened to this worker's per-block limit.
	window := max(zstd.MinWindowSize, min(rawLimit, 256<<20))
	decoder, err := zstd.NewReader(source,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderLowmem(true),
		zstd.WithDecoderMaxMemory(window),
	)
	if err != nil {
		return nil, err
	}
	return decoder.IOReadCloser(), nil
}
