package logparity

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadTargetsS3FileWithEnvExpansion(t *testing.T) {
	_, srv := newFakeS3()
	defer srv.Close()
	t.Setenv("LP_TEST_KEY", "test")
	var entries []string
	for i := 0; i < 6; i++ {
		entries = append(entries, fmt.Sprintf(`{"type":"s3","endpoint":%q,"bucket":"cfg%d","prefix":"lp/v1/","access_key":"${LP_TEST_KEY}","secret_key":"${LP_TEST_KEY}","path_style":true,"max_attempts":1}`, srv.URL, i))
	}
	path := filepath.Join(t.TempDir(), "targets.json")
	os.WriteFile(path, []byte(`{"targets":[`+strings.Join(entries, ",")+`]}`), 0o644)

	stores, err := LoadTargets(context.Background(), path)
	if err != nil || len(stores) != 6 {
		t.Fatalf("%v (%d stores)", err, len(stores))
	}
	for _, s := range stores {
		if err := s.(*S3Store).EnsureBucket(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	data := SynthLogs(700_000, 5)
	encodeTo(t, fastCfg(), data, stores)
	var out bytes.Buffer
	if _, err := Decode(context.Background(), stores, &out); err != nil || !bytes.Equal(out.Bytes(), data) {
		t.Fatal(err)
	}
}

func TestLoadTargetsDirRelativeToFileAndBadType(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "targets.json")
	os.WriteFile(path, []byte(`{"targets":[{"type":"dir","path":"a"}]}`), 0o644)
	st, err := LoadTargets(context.Background(), path)
	if err != nil || st[0].(*DirStore).Root != filepath.Join(dir, "a") {
		t.Fatalf("%v %v", err, st)
	}
	os.WriteFile(path, []byte(`{"targets":[{"type":"ftp"}]}`), 0o644)
	if _, err := LoadTargets(context.Background(), path); err == nil {
		t.Fatal("unknown type should be rejected")
	}
}
