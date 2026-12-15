package cscb

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
)

var encoderSpillName = regexp.MustCompile(`^chainstorage-cscb-(payload|object)-[0-9]+\.tmp$`)

// RemoveStaleSpills runs before polling on a worker with an exclusive spill volume.
// Nothing on this volume is needed to resume an upload after a process exit.
func RemoveStaleSpills(dir string) (int, error) {
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir || dir == "/" {
		return 0, fmt.Errorf("invalid dedicated spill directory %q", dir)
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return 0, err
	}
	if !info.IsDir() {
		return 0, fmt.Errorf("expected a dedicated spill directory at %q", dir)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return 0, err
	}
	defer func() { _ = root.Close() }()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, entry := range entries {
		if !encoderSpillName.MatchString(entry.Name()) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return removed, err
		}
		if !info.Mode().IsRegular() {
			return removed, fmt.Errorf("unexpected non-regular spill file %q", entry.Name())
		}
		if err := root.Remove(entry.Name()); err != nil {
			return removed, err
		}
		removed++
	}
	return removed, nil
}
