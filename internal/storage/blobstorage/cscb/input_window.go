package cscb

import (
	"context"
	"sync"

	"golang.org/x/xerrors"

	"github.com/coinbase/chainstorage/internal/storage/blobstorage/internal"
	api "github.com/coinbase/chainstorage/protos/coinbase/chainstorage"
)

// SingleBlockSource loads storage-neutral payloads from the original objects.
// Load must enforce its own limits before decompression and honor cancellation.
type SingleBlockSource struct {
	MaxBlocks     uint64
	MaxBytes      uint64
	MaxBlockBytes uint64
	Load          func(context.Context, *api.BlockMetadata) ([]byte, error)
}

type inputResult struct {
	index int
	data  []byte
	err   error
}

// Only the encoder advances the window. Reserve the largest possible payload
// before starting a read, then shrink the reservation to its actual size.
// Admitting in order keeps space for a slow head even when later reads finish first.
type inputWindow struct {
	ctx       context.Context
	cancel    context.CancelFunc
	source    *SingleBlockSource
	blocks    []internal.ConsolidatedBlockPayload
	workers   sync.WaitGroup
	completed chan inputResult
	ready     map[int][]byte
	next      int
	reserved  uint64
}

func newInputWindow(ctx context.Context, source *SingleBlockSource, blocks []internal.ConsolidatedBlockPayload) (*inputWindow, error) {
	if source.Load == nil || source.MaxBlocks == 0 || source.MaxBlockBytes == 0 || source.MaxBytes < source.MaxBlockBytes {
		return nil, xerrors.New("invalid CSCB single-block input limits")
	}
	for i, b := range blocks {
		if !b.LoadFromSingleBlock || b.RawBlockPayload != nil || b.Metadata == nil || b.Metadata.Skipped {
			return nil, xerrors.Errorf("invalid CSCB single-block input at index %d", i)
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	return &inputWindow{ctx: ctx, cancel: cancel, source: source, blocks: blocks, completed: make(chan inputResult), ready: make(map[int][]byte)}, nil
}

func (w *inputWindow) close() {
	w.cancel()
	w.workers.Wait()
}

func (w *inputWindow) fill(head int) {
	for w.next < len(w.blocks) && uint64(w.next-head) < w.source.MaxBlocks && w.reserved <= w.source.MaxBytes-w.source.MaxBlockBytes && w.ctx.Err() == nil {
		i := w.next
		w.next++
		w.reserved += w.source.MaxBlockBytes
		w.workers.Go(func() {
			b, err := w.source.Load(w.ctx, w.blocks[i].Metadata)
			select {
			case w.completed <- inputResult{index: i, data: b, err: err}:
			case <-w.ctx.Done():
			}
		})
	}
}

func (w *inputWindow) take(i int) ([]byte, error) {
	for {
		w.fill(i)
		if b, ok := w.ready[i]; ok {
			delete(w.ready, i)
			// No new work is admitted until the encoder has consumed this payload.
			w.reserved -= uint64(len(b))
			return b, nil
		}
		select {
		case <-w.ctx.Done():
			return nil, w.ctx.Err()
		case r := <-w.completed:
			height := w.blocks[r.index].Metadata.Height
			if r.err != nil {
				return nil, xerrors.Errorf("load CSCB input at height %d: %w", height, r.err)
			}
			size := uint64(len(r.data))
			if size == 0 || size > w.source.MaxBlockBytes {
				return nil, xerrors.Errorf("invalid CSCB input size %d at height %d (limit %d)", size, height, w.source.MaxBlockBytes)
			}
			if cap(r.data) > len(r.data) {
				// A subslice can otherwise retain more bytes than its reservation.
				data := make([]byte, len(r.data))
				copy(data, r.data)
				r.data = data
			}
			w.reserved -= w.source.MaxBlockBytes - size
			w.ready[r.index] = r.data
		}
	}
}
