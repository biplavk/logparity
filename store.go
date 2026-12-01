package logparity

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// ErrNotFound is returned by Get and Stat when the key does not exist.
var ErrNotFound = errors.New("not found")

// Store is one target: a bucket on one provider, or a local directory.
// Keys are flat names like "<chunkid>.s3" and "<chunkid>.json".
type Store interface {
	Name() string
	Put(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
	Stat(ctx context.Context, key string) (int64, error)
	List(ctx context.Context) ([]string, error)
}

// Initializer is implemented by stores that can create their own container.
type Initializer interface {
	Init(ctx context.Context) error
}

// DirStore keeps objects as files in a directory. Writes are atomic (temp file + rename).
type DirStore struct{ Root string }

func (d *DirStore) Name() string { return d.Root }

func (d *DirStore) Init(ctx context.Context) error { return os.MkdirAll(d.Root, 0o755) }

func (d *DirStore) Put(ctx context.Context, key string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.MkdirAll(d.Root, 0o755); err != nil {
		return err
	}
	tmp := filepath.Join(d.Root, "."+key+".tmp")
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(d.Root, key)); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

func (d *DirStore) Get(ctx context.Context, key string) ([]byte, error) {
	b, err := os.ReadFile(filepath.Join(d.Root, key))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, ErrNotFound
	}
	return b, err
}

func (d *DirStore) Stat(ctx context.Context, key string) (int64, error) {
	fi, err := os.Stat(filepath.Join(d.Root, key))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, ErrNotFound
	}
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

func (d *DirStore) List(ctx context.Context) ([]string, error) {
	entries, err := os.ReadDir(d.Root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil // a lost or never-created target simply has nothing in it
	}
	if err != nil {
		return nil, err
	}
	var keys []string
	for _, e := range entries {
		if !e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
			keys = append(keys, e.Name())
		}
	}
	return keys, nil
}

// DirStores returns directory targets root/t0, root/t1, ... (255 of them; only the
// first k+m are used). Directories that do not exist behave as empty targets.
func DirStores(root string) []Store {
	s := make([]Store, 255)
	for i := range s {
		s[i] = &DirStore{Root: filepath.Join(root, "t"+strconv.Itoa(i))}
	}
	return s
}
