package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/coinbase/chainstorage/internal/config"
)

func TestPrepareStreamingWorker(t *testing.T) {
	dir := t.TempDir()
	spill := filepath.Join(dir, "chainstorage-cscb-object-123.tmp")
	require.NoError(t, os.WriteFile(spill, []byte("abandoned"), 0600))
	maxSpill := uint64(1024)
	cfg := new(config.Config)
	c := &cfg.AWS.Storage.Consolidation
	*c = config.ConsolidationConfig{
		Enabled: true, Mode: config.ConsolidationModeAutoConsolidate,
		LocalSpillDir: dir, LocalSpillMaxBytes: &maxSpill,
		MaxInflightRawBytes: 128, MaxRawBlockBytes: 64, MaxSourceBlockBytes: 16,
	}
	cfg.Workflows.BatchConsolidator.TaskList = "batch"
	cfg.Workflows.Workers = []config.WorkerConfig{{TaskList: "batch", MaxConcurrentActivityExecutionSize: 1}}
	prepare := func() error { return prepareStreamingWorker(cfg, zap.NewNop()) }
	require.NoError(t, prepare())
	require.FileExists(t, spill)
	c.DedicatedStreamingWorker = true
	cfg.Workflows.Workers[0].MaxConcurrentActivityExecutionSize = 2
	require.ErrorContains(t, prepare(), "single batch queue")
	cfg.Workflows.Workers[0].MaxConcurrentActivityExecutionSize = 1
	cfg.Workflows.Workers[0].TaskList = "other"
	require.ErrorContains(t, prepare(), "single batch queue")
	cfg.Workflows.Workers[0].TaskList = "batch"
	w := &cfg.Workflows
	require.ErrorContains(t, prepare(), "isolated batch queue")
	require.FileExists(t, spill)
	w.BatchConsolidator.HistoricalTaskList = "history"
	for _, queue := range []*string{
		&w.Backfiller.TaskList, &w.Poller.TaskList, &w.Benchmarker.TaskList,
		&w.Monitor.TaskList, &w.Streamer.TaskList, &w.CrossValidator.TaskList,
		&w.EventBackfiller.TaskList, &w.Replicator.TaskList, &w.Migrator.TaskList,
		&w.SingleBlockRetention.TaskList, &w.BatchConsolidator.HistoricalTaskList,
	} {
		original := *queue
		*queue = w.BatchConsolidator.TaskList
		require.ErrorContains(t, prepare(), "isolated batch queue")
		require.FileExists(t, spill)
		*queue = original
	}
	c.MaxInflightRawBytes = 0
	require.ErrorContains(t, prepare(), "bounded automatic")
	c.MaxInflightRawBytes = 128
	c.Mode = config.ConsolidationModeShadowDualWrite
	require.ErrorContains(t, prepare(), "bounded automatic")
	c.Mode = config.ConsolidationModeAutoConsolidate
	c.LocalSpillDir = filepath.Join(dir, "missing")
	require.Error(t, prepare())
	c.LocalSpillDir = dir
	require.FileExists(t, spill)
	require.NoError(t, prepare())
	require.NoFileExists(t, spill)
}
