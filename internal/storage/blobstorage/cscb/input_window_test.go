package cscb

import (
	"context"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coinbase/chainstorage/internal/storage/blobstorage/internal"
	"github.com/coinbase/chainstorage/internal/utils/testutil"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

func singleBlockInputs() []internal.ConsolidatedBlockPayload {
	blocks := testPayloads()
	for i := range blocks {
		blocks[i].RawBlockPayload = nil
		blocks[i].UncompressedLength = 0
		blocks[i].LoadFromSingleBlock = true
	}
	return blocks
}

func TestEncodeSingleBlockInputsInOrder(t *testing.T) {
	require := testutil.Require(t)
	cfg := testEncodeConfig(api.Compression_ZSTD)
	expected, err := Encode(t.Context(), cfg, testPayloads())
	require.NoError(err)
	defer expected.Close()

	// The first read cannot complete until the second starts. The budget fits only two reads.
	second := make(chan struct{})
	cfg.SingleBlockSource = &SingleBlockSource{MaxBlocks: 3, MaxBlockBytes: 16, MaxBytes: 32, Load: func(ctx context.Context, m *api.BlockMetadata) ([]byte, error) {
		switch m.Height {
		case 100:
			select {
			case <-second:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		case 101:
			close(second)
		}
		return []byte([]string{"alpha", "bravo-bravo", "charlie"}[m.Height-100]), nil
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	blocks := singleBlockInputs()
	object, err := Encode(ctx, cfg, blocks)
	require.NoError(err)
	defer object.Close()
	require.Equal(expected.Key, object.Key)
	require.Equal(expected.Placements, object.Placements)
	for _, b := range blocks {
		require.Nil(b.RawBlockPayload)
	}
}

func TestSingleBlockInputReservations(t *testing.T) {
	for _, tt := range []struct {
		bytes, blocks uint64
		admitted      int
	}{
		{16, 3, 1}, {31, 3, 1}, {32, 3, 2}, {48, 2, 2}, {48, 3, 3},
	} {
		require := testutil.Require(t)
		source := &SingleBlockSource{MaxBlocks: tt.blocks, MaxBytes: tt.bytes, MaxBlockBytes: 16, Load: func(ctx context.Context, m *api.BlockMetadata) ([]byte, error) {
			return make([]byte, 16, 32), nil
		}}
		w, err := newInputWindow(t.Context(), source, singleBlockInputs())
		require.NoError(err)
		w.fill(0)
		require.Equal(tt.admitted, w.next)
		require.Equal(uint64(16*tt.admitted), w.reserved)
		for i := range w.blocks {
			raw, err := w.take(i)
			require.NoError(err)
			require.Equal(16, cap(raw))
			require.LessOrEqual(w.reserved+uint64(len(raw)), tt.bytes)
			require.LessOrEqual(uint64(w.next-i), tt.blocks)
		}
		w.close()
		require.Empty(w.ready)
		require.Zero(w.reserved)
	}
}

func TestSingleBlockReadFailureCancelsAndJoins(t *testing.T) {
	require := testutil.Require(t)
	cfg := testEncodeConfig(api.Compression_GZIP)
	failed := errors.New("read failed")
	var active atomic.Int32
	started := make(chan struct{})
	cfg.SingleBlockSource = &SingleBlockSource{MaxBlocks: 2, MaxBytes: 32, MaxBlockBytes: 16, Load: func(ctx context.Context, m *api.BlockMetadata) ([]byte, error) {
		active.Add(1)
		defer active.Add(-1)
		if m.Height == 100 {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		<-started
		return nil, failed
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := Encode(ctx, cfg, singleBlockInputs())
	require.ErrorIs(err, failed)
	require.Zero(active.Load())
}

func TestSingleBlockInputFailureRemovesSpills(t *testing.T) {
	for _, tc := range []struct {
		name string
		size int
		disk uint64
		want string
	}{
		{"empty", 0, 4096, "invalid CSCB input size"},
		{"oversize", 17, 4096, "invalid CSCB input size"},
		{"spill", 16, 1, "local_spill_max_bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require := testutil.Require(t)
			cfg := testEncodeConfig(api.Compression_GZIP)
			budget := uint64(1)
			cfg.MemoryBudgetBytes = &budget
			cfg.CompressionChunkBlocks = 1
			cfg.LocalSpillMaxBytes = &tc.disk
			cfg.LocalSpillDir = t.TempDir()
			cfg.SingleBlockSource = &SingleBlockSource{MaxBlocks: 1, MaxBytes: 16, MaxBlockBytes: 16, Load: func(ctx context.Context, m *api.BlockMetadata) ([]byte, error) {
				if m.Height == 102 {
					return make([]byte, tc.size), nil
				}
				return []byte("first"), nil
			}}
			_, err := Encode(t.Context(), cfg, singleBlockInputs())
			require.ErrorContains(err, tc.want)
			files, err := os.ReadDir(cfg.LocalSpillDir)
			require.NoError(err)
			require.Empty(files)
		})
	}
}

func TestSingleBlockInputRequiresConsistentSources(t *testing.T) {
	require := testutil.Require(t)
	cfg := testEncodeConfig(api.Compression_ZSTD)
	inputs := singleBlockInputs()
	_, err := Encode(t.Context(), cfg, inputs)
	require.ErrorContains(err, "requires a configured source")
	cfg.SingleBlockSource = &SingleBlockSource{MaxBlocks: 1, MaxBlockBytes: 16, MaxBytes: 15, Load: func(context.Context, *api.BlockMetadata) ([]byte, error) {
		panic("invalid input must fail before any read")
	}}
	_, err = Encode(t.Context(), cfg, inputs)
	require.ErrorContains(err, "input limits")
	cfg.SingleBlockSource.MaxBytes = 16
	inputs[1] = testPayloads()[1]
	_, err = Encode(t.Context(), cfg, inputs)
	require.ErrorContains(err, "invalid CSCB single-block input")
}
