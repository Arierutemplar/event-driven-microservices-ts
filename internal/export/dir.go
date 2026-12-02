package export

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// DirStore lee un data lake Parquet desde un directorio local.
type DirStore struct {
	root string
}

func NewDirStore(root string) (*DirStore, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("export: ruta del lago: %w", err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("export: ruta del lago: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("export: %s no es un directorio", abs)
	}
	return &DirStore{root: abs}, nil
}

func (d *DirStore) ListKeys(_ context.Context, prefix string) ([]string, error) {
	dir, err := d.safePath(prefix)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(dir)
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, nil
	}
	var keys []string
	err = filepath.WalkDir(dir, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(d.root, path)
		if err != nil {
			return err
		}
		keys = append(keys, filepath.ToSlash(rel))
		return nil
	})
	return keys, err
}

func (d *DirStore) Get(_ context.Context, key string) ([]byte, error) {
	path, err := d.safePath(key)
	if err != nil {
		return nil, err
	}
	return os.ReadFile(path)
}

func (d *DirStore) safePath(key string) (string, error) {
	clean := filepath.Clean(filepath.FromSlash(key))
	if clean == ".." || strings.HasPrefix(clean, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("export: clave fuera del lago")
	}
	full := filepath.Join(d.root, clean)
	rel, err := filepath.Rel(d.root, full)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("export: clave fuera del lago")
	}
	return full, nil
}
