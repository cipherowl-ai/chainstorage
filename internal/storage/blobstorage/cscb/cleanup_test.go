package cscb

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRemoveStaleSpills(t *testing.T) {
	dir := t.TempDir()
	for _, pattern := range []string{"chainstorage-cscb-payload-*.tmp", "chainstorage-cscb-object-*.tmp"} {
		file, err := createTemp(dir, pattern)
		require.NoError(t, err)
		require.NoError(t, file.Close())
	}
	keep := []string{"other.tmp", "chainstorage-cscb-object-.tmp", "chainstorage-cscb-payload-123.tmp.bak", "chainstorage-cscb-raw-block-123.pb"}
	for _, name := range keep {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("keep"), 0600))
	}
	removed, err := RemoveStaleSpills(dir)
	require.NoError(t, err)
	require.Equal(t, 2, removed)
	for _, name := range keep {
		require.FileExists(t, filepath.Join(dir, name))
	}
	removed, err = RemoveStaleSpills(dir)
	require.NoError(t, err)
	require.Zero(t, removed)
}

func TestRemoveStaleSpillsRefusesUnsafePaths(t *testing.T) {
	parent, dir := t.TempDir(), t.TempDir()
	link := filepath.Join(parent, "link")
	require.NoError(t, os.Symlink(dir, link))
	for _, invalid := range []string{"", ".", "/", "./spill", link, filepath.Join(parent, "missing")} {
		_, err := RemoveStaleSpills(invalid)
		require.Error(t, err, invalid)
	}
	target := filepath.Join(parent, "keep")
	require.NoError(t, os.WriteFile(target, []byte("keep"), 0600))
	require.NoError(t, os.Symlink(target, filepath.Join(dir, "chainstorage-cscb-object-123.tmp")))
	_, err := RemoveStaleSpills(dir)
	require.ErrorContains(t, err, "non-regular")
	require.FileExists(t, target)
}
