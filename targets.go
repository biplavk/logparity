package logparity

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// TargetSpec is one entry of a targets.json file. String values may use ${ENV_VAR}.
type TargetSpec struct {
	Type        string `json:"type"` // "dir" or "s3"
	Path        string `json:"path,omitempty"`
	Endpoint    string `json:"endpoint,omitempty"`
	Region      string `json:"region,omitempty"`
	Bucket      string `json:"bucket,omitempty"`
	Prefix      string `json:"prefix,omitempty"`
	AccessKey   string `json:"access_key,omitempty"`
	SecretKey   string `json:"secret_key,omitempty"`
	PathStyle   bool   `json:"path_style,omitempty"`
	MaxAttempts int    `json:"max_attempts,omitempty"`
}

type TargetsFile struct {
	Targets []TargetSpec `json:"targets"`
}

// LoadTargets reads a targets.json file and builds one Store per entry, in shard order:
// the first entry holds shard 0, the second shard 1, and so on.
func LoadTargets(ctx context.Context, path string) ([]Store, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var tf TargetsFile
	if err := json.Unmarshal(b, &tf); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	base := filepath.Dir(path)
	stores := make([]Store, 0, len(tf.Targets))
	for i, t := range tf.Targets {
		switch t.Type {
		case "dir":
			p := os.ExpandEnv(t.Path)
			if !filepath.IsAbs(p) {
				p = filepath.Join(base, p)
			}
			stores = append(stores, &DirStore{Root: p})
		case "s3":
			s, err := NewS3Store(ctx, S3Config{
				Endpoint: os.ExpandEnv(t.Endpoint), Region: os.ExpandEnv(t.Region),
				Bucket: os.ExpandEnv(t.Bucket), Prefix: t.Prefix,
				AccessKey: os.ExpandEnv(t.AccessKey), SecretKey: os.ExpandEnv(t.SecretKey),
				PathStyle: t.PathStyle, MaxAttempts: t.MaxAttempts,
			})
			if err != nil {
				return nil, fmt.Errorf("target %d: %w", i, err)
			}
			stores = append(stores, s)
		default:
			return nil, fmt.Errorf("target %d: unknown type %q (use \"dir\" or \"s3\")", i, t.Type)
		}
	}
	return stores, nil
}
