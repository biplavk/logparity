package logparity

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func smallCfg() Config { c := DefaultConfig(); c.ChunkSize = 200_000; return c }

func setup(t *testing.T, n int) ([]byte, string) {
	t.Helper()
	data := SynthLogs(n, 7)
	dir := t.TempDir()
	st, err := EncodeDir(smallCfg(), bytes.NewReader(data), dir)
	if err != nil {
		t.Fatal(err)
	}
	if st.Chunks < 4 {
		t.Fatalf("expected several chunks, got %d", st.Chunks)
	}
	return data, dir
}

func decode(dir string) ([]byte, DecodeStats, error) {
	var out bytes.Buffer
	st, err := DecodeDir(dir, &out)
	return out.Bytes(), st, err
}

func flipTarget(t *testing.T, dir string, i int) {
	t.Helper()
	files, _ := os.ReadDir(filepath.Join(dir, fmt.Sprintf("t%d", i)))
	for _, f := range files {
		if filepath.Ext(f.Name()) == ".json" {
			continue
		}
		p := filepath.Join(dir, fmt.Sprintf("t%d", i), f.Name())
		b, _ := os.ReadFile(p)
		b[len(b)/2] ^= 0xFF
		os.WriteFile(p, b, 0o644)
	}
}

func copyStoreWithout(t *testing.T, src string, skip ...int) string {
	t.Helper()
	dst := t.TempDir()
	for i := 0; i < 6; i++ {
		drop := false
		for _, s := range skip {
			drop = drop || s == i
		}
		if drop {
			continue
		}
		d := filepath.Join(dst, fmt.Sprintf("t%d", i))
		os.MkdirAll(d, 0o755)
		files, _ := os.ReadDir(filepath.Join(src, fmt.Sprintf("t%d", i)))
		for _, f := range files {
			b, _ := os.ReadFile(filepath.Join(src, fmt.Sprintf("t%d", i), f.Name()))
			os.WriteFile(filepath.Join(d, f.Name()), b, 0o644)
		}
	}
	return dst
}

func TestRoundtripAllShardsPresent(t *testing.T) {
	data, dir := setup(t, 1_000_000)
	out, st, err := decode(dir)
	if err != nil || !bytes.Equal(out, data) || st.ReconstructedChunks != 0 {
		t.Fatalf("roundtrip failed: %v %+v", err, st)
	}
}

func TestSurvivesLossOfAnyTwoTargets(t *testing.T) {
	data, dir := setup(t, 1_000_000)
	for a := 0; a < 6; a++ {
		for b := a + 1; b < 6; b++ {
			out, _, err := decode(copyStoreWithout(t, dir, a, b))
			if err != nil || !bytes.Equal(out, data) {
				t.Fatalf("lost t%d and t%d: %v", a, b, err)
			}
		}
	}
}

func TestFailsCleanlyWhenThreeTargetsLost(t *testing.T) {
	_, dir := setup(t, 1_000_000)
	_, _, err := decode(copyStoreWithout(t, dir, 0, 2, 5))
	if err == nil || !strings.Contains(err.Error(), "only 3 valid shards") {
		t.Fatalf("unexpected: %v", err)
	}
}

func TestCorruptShardDetectedAndRepaired(t *testing.T) {
	data, dir := setup(t, 1_000_000)
	flipTarget(t, dir, 1)
	out, st, err := decode(dir)
	if err != nil || !bytes.Equal(out, data) || st.BadShards == 0 || st.ReconstructedChunks == 0 {
		t.Fatalf("%v %+v", err, st)
	}
}

func TestTwoCorruptOkThreeNot(t *testing.T) {
	data, dir := setup(t, 1_000_000)
	flipTarget(t, dir, 0)
	flipTarget(t, dir, 3)
	if out, _, err := decode(dir); err != nil || !bytes.Equal(out, data) {
		t.Fatalf("two corrupt should recover: %v", err)
	}
	flipTarget(t, dir, 5)
	if _, _, err := decode(dir); err == nil {
		t.Fatal("three corrupt should fail")
	}
}

func TestManifestSurvivesIfOneCopyRemains(t *testing.T) {
	data, dir := setup(t, 1_000_000)
	for i := 0; i < 5; i++ {
		files, _ := os.ReadDir(filepath.Join(dir, fmt.Sprintf("t%d", i)))
		for _, f := range files {
			if filepath.Ext(f.Name()) == ".json" {
				os.Remove(filepath.Join(dir, fmt.Sprintf("t%d", i), f.Name()))
			}
		}
	}
	if out, _, err := decode(dir); err != nil || !bytes.Equal(out, data) {
		t.Fatalf("%v", err)
	}
}

func TestLostManifestEverywhereIsReported(t *testing.T) {
	_, dir := setup(t, 1_000_000)
	files, _ := os.ReadDir(filepath.Join(dir, "t0"))
	var id string
	for _, f := range files {
		if filepath.Ext(f.Name()) == ".json" {
			b, _ := os.ReadFile(filepath.Join(dir, "t0", f.Name()))
			var m Manifest
			json.Unmarshal(b, &m)
			if m.Seq == 1 {
				id = m.ChunkID
			}
		}
	}
	for i := 0; i < 6; i++ {
		os.Remove(filepath.Join(dir, fmt.Sprintf("t%d", i), id+".json"))
	}
	if _, _, err := decode(dir); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("unexpected: %v", err)
	}
}

func TestEmptyAndTinyInputs(t *testing.T) {
	for _, data := range [][]byte{{}, []byte("x"), []byte("one line\n"), []byte("no trailing newline")} {
		dir := t.TempDir()
		if _, err := EncodeDir(DefaultConfig(), bytes.NewReader(data), dir); err != nil {
			t.Fatal(err)
		}
		if out, _, err := decode(dir); err != nil || !bytes.Equal(out, data) {
			t.Fatalf("%q: %v", data, err)
		}
	}
}

func TestOtherKMSettings(t *testing.T) {
	data := SynthLogs(600_000, 3)
	for _, km := range [][2]int{{2, 1}, {6, 3}, {10, 4}} {
		dir := t.TempDir()
		cfg := Config{K: km[0], M: km[1], ChunkSize: 150_000, ZstdLevel: 3}
		if _, err := EncodeDir(cfg, bytes.NewReader(data), dir); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < km[1]; i++ {
			os.RemoveAll(filepath.Join(dir, fmt.Sprintf("t%d", i)))
		}
		if out, _, err := decode(dir); err != nil || !bytes.Equal(out, data) {
			t.Fatalf("k=%d m=%d: %v", km[0], km[1], err)
		}
	}
}
