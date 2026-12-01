package logparity

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// FaultStore wraps a Store and lets tests inject outages and transient errors.
type FaultStore struct {
	Store
	mu       sync.Mutex
	Down     bool
	FailPuts int
	GetCount map[string]int
}

var errInjected = errors.New("injected failure")

func (f *FaultStore) Put(ctx context.Context, key string, data []byte) error {
	f.mu.Lock()
	if f.Down {
		f.mu.Unlock()
		return errInjected
	}
	if f.FailPuts > 0 {
		f.FailPuts--
		f.mu.Unlock()
		return errInjected
	}
	f.mu.Unlock()
	return f.Store.Put(ctx, key, data)
}
func (f *FaultStore) Get(ctx context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	down := f.Down
	if f.GetCount == nil {
		f.GetCount = map[string]int{}
	}
	f.GetCount[key]++
	f.mu.Unlock()
	if down {
		return nil, errInjected
	}
	return f.Store.Get(ctx, key)
}
func (f *FaultStore) Stat(ctx context.Context, key string) (int64, error) {
	f.mu.Lock()
	down := f.Down
	f.mu.Unlock()
	if down {
		return 0, errInjected
	}
	return f.Store.Stat(ctx, key)
}
func (f *FaultStore) List(ctx context.Context) ([]string, error) {
	f.mu.Lock()
	down := f.Down
	f.mu.Unlock()
	if down {
		return nil, errInjected
	}
	return f.Store.List(ctx)
}

func faultStores(dir string) ([]*FaultStore, []Store) {
	fs := make([]*FaultStore, 6)
	st := make([]Store, 6)
	for i := range fs {
		fs[i] = &FaultStore{Store: &DirStore{Root: filepath.Join(dir, fmt.Sprintf("t%d", i))}}
		st[i] = fs[i]
	}
	return fs, st
}

func fastCfg() Config {
	c := smallCfg()
	c.Retries, c.RetryBase = 3, time.Millisecond
	return c
}

func encodeTo(t *testing.T, cfg Config, data []byte, stores []Store) EncodeStats {
	t.Helper()
	st, err := EncodeStream(context.Background(), cfg, bytes.NewReader(data), stores)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestTransientUploadFailuresAreRetried(t *testing.T) {
	data := SynthLogs(1_000_000, 11)
	fs, stores := faultStores(t.TempDir())
	fs[3].FailPuts = 2 // first two uploads to t3 fail, third succeeds
	st := encodeTo(t, fastCfg(), data, stores)
	if st.Retries < 2 || st.Degraded != 0 {
		t.Fatalf("want retries>=2 and no degraded chunks: %+v", st)
	}
	var out bytes.Buffer
	ds, err := Decode(context.Background(), stores, &out)
	if err != nil || !bytes.Equal(out.Bytes(), data) || ds.ReconstructedChunks != 0 {
		t.Fatalf("%v %+v", err, ds)
	}
}

func TestOneTargetDownCommitsDegradedThenRepairs(t *testing.T) {
	data := SynthLogs(1_000_000, 12)
	fs, stores := faultStores(t.TempDir())
	fs[2].Down = true
	st := encodeTo(t, fastCfg(), data, stores)
	if st.Degraded != st.Chunks || st.Chunks < 4 {
		t.Fatalf("every chunk should be degraded: %+v", st)
	}
	// readable while degraded (data shard 2 rebuilt from parity)
	var out bytes.Buffer
	ds, err := Decode(context.Background(), stores, &out)
	if err != nil || !bytes.Equal(out.Bytes(), data) || ds.ReconstructedChunks != st.Chunks {
		t.Fatalf("degraded read: %v %+v", err, ds)
	}
	// target comes back: repair restores full redundancy
	fs[2].Down = false
	rs, err := Repair(context.Background(), fastCfg(), stores, false)
	if err != nil || rs.ShardsRepaired != st.Chunks || rs.ManifestsRepaired != st.Chunks || rs.Unrecoverable != 0 {
		t.Fatalf("repair: %v %+v", err, rs)
	}
	out.Reset()
	ds, err = Decode(context.Background(), stores, &out)
	if err != nil || !bytes.Equal(out.Bytes(), data) || ds.ReconstructedChunks != 0 || ds.MissingShards != 0 {
		t.Fatalf("after repair: %v %+v", err, ds)
	}
}

func TestTwoTargetsDownRefusesToCommit(t *testing.T) {
	fs, stores := faultStores(t.TempDir())
	fs[0].Down, fs[5].Down = true, true
	_, err := EncodeStream(context.Background(), fastCfg(), bytes.NewReader(SynthLogs(500_000, 1)), stores)
	if err == nil || !strings.Contains(err.Error(), "need 5") {
		t.Fatalf("expected refusal to commit with only 4 shards, got: %v", err)
	}
}

func TestMinCommitCanBeLowered(t *testing.T) {
	data := SynthLogs(500_000, 2)
	fs, stores := faultStores(t.TempDir())
	fs[0].Down, fs[5].Down = true, true
	cfg := fastCfg()
	cfg.MinCommit = 4
	st := encodeTo(t, cfg, data, stores)
	if st.Degraded != st.Chunks {
		t.Fatalf("%+v", st)
	}
	var out bytes.Buffer
	if _, err := Decode(context.Background(), stores, &out); err != nil || !bytes.Equal(out.Bytes(), data) {
		t.Fatal(err)
	}
}

func TestHealthyReadFetchesOnlyDataShards(t *testing.T) {
	data := SynthLogs(1_000_000, 13)
	fs, stores := faultStores(t.TempDir())
	encodeTo(t, fastCfg(), data, stores)
	for _, f := range fs {
		f.GetCount = nil
	}
	var out bytes.Buffer
	if _, err := Decode(context.Background(), stores, &out); err != nil || !bytes.Equal(out.Bytes(), data) {
		t.Fatal(err)
	}
	for _, i := range []int{4, 5} {
		for k, c := range fs[i].GetCount {
			if strings.Contains(k, ".s") {
				t.Fatalf("parity shard %s was downloaded %d times on a healthy read", k, c)
			}
		}
	}
}

func TestRepairRebuildsLostTargets(t *testing.T) {
	data, dir := setup(t, 1_000_000)
	os.RemoveAll(filepath.Join(dir, "t1"))
	os.RemoveAll(filepath.Join(dir, "t4"))
	var chunks uint64
	if _, st, err := decode(dir); err != nil {
		t.Fatal(err)
	} else {
		chunks = st.Chunks
	}
	rs, err := Repair(context.Background(), fastCfg(), DirStores(dir), false)
	if err != nil || rs.ShardsRepaired != 2*chunks || rs.ManifestsRepaired != 2*chunks {
		t.Fatalf("%v %+v (chunks=%d)", err, rs, chunks)
	}
	out, st, err := decode(dir)
	if err != nil || !bytes.Equal(out, data) || st.ReconstructedChunks != 0 || st.MissingShards != 0 {
		t.Fatalf("%v %+v", err, st)
	}
	rs, _ = Repair(context.Background(), fastCfg(), DirStores(dir), false)
	if rs.ShardsRepaired != 0 || rs.ManifestsRepaired != 0 {
		t.Fatalf("second repair should be a no-op: %+v", rs)
	}
}

func TestQuickRepairMissesSilentCorruptionDeepFindsIt(t *testing.T) {
	data, dir := setup(t, 1_000_000)
	flipTarget(t, dir, 2) // same size, wrong bytes
	rs, _ := Repair(context.Background(), fastCfg(), DirStores(dir), false)
	if rs.ShardsRepaired != 0 {
		t.Fatalf("quick repair only compares sizes, should not notice: %+v", rs)
	}
	rs, err := Repair(context.Background(), fastCfg(), DirStores(dir), true)
	if err != nil || rs.ShardsRepaired == 0 {
		t.Fatalf("deep repair must find and fix corruption: %v %+v", err, rs)
	}
	out, st, err := decode(dir)
	if err != nil || !bytes.Equal(out, data) || st.BadShards != 0 {
		t.Fatalf("%v %+v", err, st)
	}
}

func TestRepairReportsUnrecoverableChunks(t *testing.T) {
	_, dir := setup(t, 1_000_000)
	for _, i := range []int{0, 1, 2} {
		os.RemoveAll(filepath.Join(dir, fmt.Sprintf("t%d", i)))
	}
	rs, err := Repair(context.Background(), fastCfg(), DirStores(dir), false)
	if err != nil || rs.Unrecoverable == 0 {
		t.Fatalf("%v %+v", err, rs)
	}
}

func TestPipelinedEncodeIsDeterministic(t *testing.T) {
	data := SynthLogs(2_000_000, 21)
	a, b := t.TempDir(), t.TempDir()
	c1, c2 := fastCfg(), fastCfg()
	c1.MaxInflight, c2.MaxInflight = 1, 8
	encodeTo(t, c1, data, DirStores(a))
	encodeTo(t, c2, data, DirStores(b))
	for i := 0; i < 6; i++ {
		da, _ := os.ReadDir(filepath.Join(a, fmt.Sprintf("t%d", i)))
		db, _ := os.ReadDir(filepath.Join(b, fmt.Sprintf("t%d", i)))
		if len(da) != len(db) || len(da) == 0 {
			t.Fatalf("t%d: %d vs %d files", i, len(da), len(db))
		}
		for _, f := range da {
			x, _ := os.ReadFile(filepath.Join(a, fmt.Sprintf("t%d", i), f.Name()))
			y, err := os.ReadFile(filepath.Join(b, fmt.Sprintf("t%d", i), f.Name()))
			if err != nil || !bytes.Equal(x, y) {
				t.Fatalf("t%d/%s differs between runs", i, f.Name())
			}
		}
	}
}

func TestCancelledContextStopsEncode(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := EncodeStream(ctx, fastCfg(), bytes.NewReader(SynthLogs(500_000, 1)), DirStores(t.TempDir()))
	if err == nil {
		t.Fatal("expected an error from a cancelled context")
	}
}

func TestTwoRunsIntoOneStoreAreRejected(t *testing.T) {
	dir := t.TempDir()
	encodeTo(t, fastCfg(), SynthLogs(500_000, 1), DirStores(dir))
	encodeTo(t, fastCfg(), SynthLogs(500_000, 2), DirStores(dir)) // different data, same seq numbers
	if _, _, err := decode(dir); err == nil || !strings.Contains(err.Error(), "both claim seq") {
		t.Fatalf("expected duplicate-seq error, got %v", err)
	}
}
