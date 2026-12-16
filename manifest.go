package lsm

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

const manifestName = "MANIFEST"

// manifest lists the files that make up the database. It is replaced in
// one step (write a temporary file, sync, rename), so after a crash it
// names either the old set of files or the new one, never a mix.
type manifest struct {
	NextFile uint64   `json:"next_file"`
	WAL      uint64   `json:"wal"`
	Tables   []uint64 `json:"tables"` // newest first
}

func readManifest(dir string) (manifest, bool, error) {
	var m manifest
	data, err := os.ReadFile(filepath.Join(dir, manifestName))
	if errors.Is(err, fs.ErrNotExist) {
		return m, false, nil
	}
	if err != nil {
		return m, false, err
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return m, false, err
	}
	return m, true, nil
}

func writeManifest(dir string, m manifest) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, manifestName+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, manifestName)); err != nil {
		return err
	}
	syncDir(dir)
	return nil
}

// syncDir makes a rename in dir durable. Windows cannot sync a directory,
// so this is best effort there.
func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		d.Sync()
		d.Close()
	}
}
