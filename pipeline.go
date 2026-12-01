package logparity

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/klauspost/reedsolomon"
)

// ------------------------------------------------------------------ helpers

func retry(ctx context.Context, cfg Config, counter *int64, fn func() error) error {
	var err error
	delay := cfg.RetryBase
	for a := 0; a < cfg.Retries; a++ {
		if err = fn(); err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if a < cfg.Retries-1 {
			atomic.AddInt64(counter, 1)
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return ctx.Err()
			}
			delay *= 2
		}
	}
	return err
}

type rsCache struct {
	mu sync.Mutex
	m  map[[2]int]reedsolomon.Encoder
}

func (c *rsCache) get(k, m int) (reedsolomon.Encoder, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil {
		c.m = map[[2]int]reedsolomon.Encoder{}
	}
	if e, ok := c.m[[2]int{k, m}]; ok {
		return e, nil
	}
	e, err := reedsolomon.New(k, m)
	if err != nil {
		return nil, err
	}
	c.m[[2]int{k, m}] = e
	return e, nil
}

// ------------------------------------------------------------------ encode

type prepared struct {
	seq      uint64
	id       string
	files    [][]byte // complete shard objects, index = shard number
	manifest []byte
}

// prepareChunk does all the CPU work for one chunk: compress, erasure-code, frame.
func prepareChunk(cfg Config, rs reedsolomon.Encoder, seq uint64, raw []byte, st *EncodeStats) (*prepared, error) {
	t0 := time.Now()
	blob, hash, err := buildBlob(raw, cfg.ZstdLevel)
	if err != nil {
		return nil, err
	}
	st.TCompress += time.Since(t0)

	t1 := time.Now()
	var id [16]byte
	copy(id[:], hash[:16]) // prototype: content-derived, deterministic
	idhex := hex.EncodeToString(id[:])
	n := cfg.K + cfg.M
	s := (len(blob) + cfg.K - 1) / cfg.K
	padded := make([]byte, s*cfg.K)
	copy(padded, blob)
	shards := make([][]byte, n)
	for i := 0; i < cfg.K; i++ {
		shards[i] = padded[i*s : (i+1)*s : (i+1)*s]
	}
	for i := cfg.K; i < n; i++ {
		shards[i] = make([]byte, s)
	}
	if err := rs.Encode(shards); err != nil {
		return nil, err
	}
	p := &prepared{seq: seq, id: idhex, files: make([][]byte, n)}
	meta := make([]ShardMeta, n)
	for i, payload := range shards {
		p.files[i] = ShardBytes(cfg, i, id, len(blob), payload)
		meta[i] = ShardMeta{Index: i, Target: fmt.Sprintf("t%d", i), Key: shardKey(idhex, i), CRC32C: crc(payload), Len: len(p.files[i])}
	}
	m := Manifest{
		FormatVersion: fmt.Sprintf("%d.%d", FormatMajor, FormatMinor),
		Seq:           seq, ChunkID: idhex, K: cfg.K, M: cfg.M,
		BlobLen: len(blob), RawLen: len(raw),
		RawHash: hex.EncodeToString(hash[:]), RecordCount: bytes.Count(raw, []byte{'\n'}),
		Shards: meta,
	}
	p.manifest, _ = json.MarshalIndent(m, "", "  ")
	st.TEC += time.Since(t1)
	st.RawBytes += uint64(len(raw))
	st.BlobBytes += uint64(len(blob))
	return p, nil
}

// commitChunk implements spec section 7: upload all shards in parallel with retries;
// once at least MinCommit are stored, write the manifest to every target; the chunk is
// committed when the manifest is on at least ManifestQuorum targets.
func commitChunk(ctx context.Context, cfg Config, stores []Store, p *prepared, st *EncodeStats, mu *sync.Mutex) error {
	n := cfg.K + cfg.M
	t := time.Now()
	var retries int64

	run := func(put func(i int) error) []error {
		errs := make([]error, n)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				errs[i] = retry(ctx, cfg, &retries, func() error { return put(i) })
			}(i)
		}
		wg.Wait()
		return errs
	}
	summarize := func(errs []error) (ok int, first error) {
		for i, e := range errs {
			if e == nil {
				ok++
			} else if first == nil {
				first = fmt.Errorf("%s: %w", stores[i].Name(), e)
			}
		}
		return
	}

	shardErrs := run(func(i int) error { return stores[i].Put(ctx, shardKey(p.id, i), p.files[i]) })
	stored, firstErr := summarize(shardErrs)
	if stored < cfg.MinCommit {
		return fmt.Errorf("chunk %d (%s) NOT committed: %d of %d shards stored, need %d (first error: %v)",
			p.seq, p.id, stored, n, cfg.MinCommit, firstErr)
	}
	manErrs := run(func(i int) error { return stores[i].Put(ctx, manifestKey(p.id), p.manifest) })
	manOK, firstErr := summarize(manErrs)
	if manOK < cfg.ManifestQuorum {
		return fmt.Errorf("chunk %d (%s) NOT committed: manifest on %d of %d targets, need %d (first error: %v)",
			p.seq, p.id, manOK, n, cfg.ManifestQuorum, firstErr)
	}

	mu.Lock()
	for i, e := range shardErrs {
		if e == nil {
			st.StoredBytes += uint64(len(p.files[i]))
		}
	}
	st.Chunks++
	if stored < n || manOK < n {
		st.Degraded++
	}
	st.Retries += uint64(atomic.LoadInt64(&retries))
	st.TUpload += time.Since(t)
	mu.Unlock()
	return nil
}

// EncodeStream reads a log stream, cuts it into newline-aligned chunks and stores each
// as k+m shards across stores[0..k+m). While one chunk uploads, the next compresses.
func EncodeStream(parent context.Context, cfg Config, in io.Reader, stores []Store) (EncodeStats, error) {
	var st EncodeStats
	cfg = cfg.normalize()
	if cfg.K < 1 || cfg.M < 1 || cfg.K+cfg.M > 255 {
		return st, errors.New("need k>=1, m>=1, k+m<=255")
	}
	n := cfg.K + cfg.M
	if len(stores) < n {
		return st, fmt.Errorf("need %d targets, have %d", n, len(stores))
	}
	rs, err := reedsolomon.New(cfg.K, cfg.M)
	if err != nil {
		return st, err
	}
	for _, s := range stores[:n] {
		if ini, ok := s.(Initializer); ok {
			if err := ini.Init(parent); err != nil {
				return st, err
			}
		}
	}

	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	var mu sync.Mutex
	var firstErr error
	setErr := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
			cancel()
		}
		mu.Unlock()
	}
	getErr := func() error { mu.Lock(); defer mu.Unlock(); return firstErr }

	sem := make(chan struct{}, cfg.MaxInflight)
	var wg sync.WaitGroup
	var carry []byte
	var seq uint64
	var readErr error

loop:
	for {
		if getErr() != nil || ctx.Err() != nil {
			break
		}
		chunk := carry
		carry = nil
		filled := len(chunk)
		if cap(chunk) < cfg.ChunkSize {
			nc := make([]byte, filled, cfg.ChunkSize)
			copy(nc, chunk)
			chunk = nc
		}
		chunk = chunk[:max(cfg.ChunkSize, filled)]
		eof := false
		for filled < len(chunk) {
			k, err := in.Read(chunk[filled:])
			filled += k
			if err == io.EOF {
				eof = true
				break
			}
			if err != nil {
				readErr = err
				break loop
			}
		}
		chunk = chunk[:filled]
		if !eof {
			if p := bytes.LastIndexByte(chunk, '\n'); p >= 0 {
				carry = append([]byte(nil), chunk[p+1:]...)
				chunk = chunk[:p+1]
			}
		}
		if len(chunk) > 0 {
			p, err := prepareChunk(cfg, rs, seq, chunk, &st)
			if err != nil {
				setErr(err)
				break loop
			}
			seq++
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				break loop
			}
			wg.Add(1)
			go func(p *prepared) {
				defer wg.Done()
				defer func() { <-sem }()
				if err := commitChunk(ctx, cfg, stores, p, &st, &mu); err != nil {
					setErr(err)
				}
			}(p)
		}
		if eof {
			break
		}
	}
	wg.Wait()
	if err := getErr(); err != nil {
		return st, err
	}
	if readErr != nil {
		return st, readErr
	}
	return st, parent.Err()
}

// EncodeDir is EncodeStream onto local directories root/t0 .. root/t(k+m-1).
func EncodeDir(cfg Config, in io.Reader, root string) (EncodeStats, error) {
	return EncodeStream(context.Background(), cfg, in, DirStores(root))
}

// ------------------------------------------------------------------ manifests

type loadedManifest struct {
	M   Manifest
	Raw []byte
}

// loadManifests lists every target, takes the union of chunk ids, and reads each
// chunk's manifest from the first target that returns a valid copy.
func loadManifests(ctx context.Context, stores []Store) (map[uint64]*loadedManifest, error) {
	if len(stores) == 0 {
		return nil, errors.New("no targets")
	}
	lists := make([][]string, len(stores))
	listErrs := make([]error, len(stores))
	var wg sync.WaitGroup
	for i, s := range stores {
		wg.Add(1)
		go func(i int, s Store) {
			defer wg.Done()
			lists[i], listErrs[i] = s.List(ctx)
		}(i, s)
	}
	wg.Wait()
	reachable := false
	var firstErr error
	ids := map[string]bool{}
	for i := range stores {
		if listErrs[i] != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("%s: %w", stores[i].Name(), listErrs[i])
			}
			continue
		}
		reachable = true
		for _, k := range lists[i] {
			if strings.HasSuffix(k, ".json") {
				ids[strings.TrimSuffix(k, ".json")] = true
			}
		}
	}
	if !reachable {
		return nil, fmt.Errorf("no target could be listed: %v", firstErr)
	}
	idList := make([]string, 0, len(ids))
	for id := range ids {
		idList = append(idList, id)
	}
	sort.Strings(idList)

	results := make([]*loadedManifest, len(idList))
	sem := make(chan struct{}, 16)
	for j, id := range idList {
		wg.Add(1)
		sem <- struct{}{}
		go func(j int, id string) {
			defer wg.Done()
			defer func() { <-sem }()
			for _, s := range stores {
				b, err := s.Get(ctx, manifestKey(id))
				if err != nil {
					continue
				}
				var m Manifest
				if json.Unmarshal(b, &m) == nil && m.ChunkID == id && m.K > 0 && m.M > 0 && m.K+m.M <= 255 {
					results[j] = &loadedManifest{M: m, Raw: b}
					return
				}
			}
		}(j, id)
	}
	wg.Wait()
	out := map[uint64]*loadedManifest{}
	for _, lm := range results {
		if lm == nil {
			continue
		}
		if prev, dup := out[lm.M.Seq]; dup {
			return nil, fmt.Errorf("chunks %s and %s both claim seq %d (was a store written by two different runs?)", prev.M.ChunkID, lm.M.ChunkID, lm.M.Seq)
		}
		out[lm.M.Seq] = lm
	}
	return out, nil
}

func orderedSeqs(ms map[uint64]*loadedManifest) []uint64 {
	seqs := make([]uint64, 0, len(ms))
	for s := range ms {
		seqs = append(seqs, s)
	}
	sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
	return seqs
}

// ------------------------------------------------------------------ decode

type shardState int

const (
	shardOK shardState = iota
	shardMissing
	shardBad
)

func fetchShard(ctx context.Context, s Store, m *Manifest, i int) ([]byte, int, shardState) {
	b, err := s.Get(ctx, shardKey(m.ChunkID, i))
	if err != nil {
		return nil, 0, shardMissing // absent or unreachable: either way, rebuild from parity
	}
	info, payload, err := ParseShard(b)
	if err != nil || info.Idx != i || info.K != m.K || info.M != m.M || hexStr(info.ChunkID[:]) != m.ChunkID {
		return nil, 0, shardBad
	}
	return payload, info.BlobLen, shardOK
}

// Decode rebuilds the original log stream. Healthy reads fetch only the k data shards;
// parity shards are fetched only when a data shard is missing or corrupt.
func Decode(ctx context.Context, stores []Store, w io.Writer) (DecodeStats, error) {
	var st DecodeStats
	manifests, err := loadManifests(ctx, stores)
	if err != nil {
		return st, err
	}
	var cache rsCache
	for expect, seq := range orderedSeqs(manifests) {
		if seq != uint64(expect) {
			return st, fmt.Errorf("manifest for chunk seq %d is missing from every target", expect)
		}
		m := &manifests[seq].M
		n := m.K + m.M
		if len(stores) < n {
			return st, fmt.Errorf("chunk %d needs %d targets, have %d", seq, n, len(stores))
		}
		rs, err := cache.get(m.K, m.M)
		if err != nil {
			return st, err
		}
		shards := make([][]byte, n)
		blobLen, valid := 0, 0
		fetch := func(from, to int) {
			type res struct {
				p  []byte
				bl int
				s  shardState
			}
			rr := make([]res, to-from)
			var wg sync.WaitGroup
			for i := from; i < to; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					p, bl, s := fetchShard(ctx, stores[i], m, i)
					rr[i-from] = res{p, bl, s}
				}(i)
			}
			wg.Wait()
			for i := from; i < to; i++ {
				switch r := rr[i-from]; r.s {
				case shardOK:
					shards[i], blobLen = r.p, r.bl
					valid++
				case shardMissing:
					st.MissingShards++
				case shardBad:
					st.BadShards++
				}
			}
		}
		fetch(0, m.K)
		for p := m.K; p < n && valid < m.K; {
			end := min(p+(m.K-valid), n) // fetch only as many parity shards as are needed
			fetch(p, end)
			p = end
		}
		if valid < m.K {
			return st, fmt.Errorf("chunk %d (%s): only %d valid shards, need %d", seq, m.ChunkID, valid, m.K)
		}
		for _, s := range shards[:m.K] {
			if s == nil {
				if err := rs.ReconstructData(shards); err != nil {
					return st, err
				}
				st.ReconstructedChunks++
				break
			}
		}
		blob := make([]byte, 0, blobLen+m.K)
		for _, s := range shards[:m.K] {
			blob = append(blob, s...)
		}
		raw, hash, err := parseBlob(blob[:blobLen])
		if err != nil {
			return st, fmt.Errorf("chunk %d: %w", seq, err)
		}
		if hex.EncodeToString(hash[:]) != m.RawHash {
			return st, fmt.Errorf("chunk %d does not match manifest hash", seq)
		}
		if _, err := w.Write(raw); err != nil {
			return st, err
		}
		st.RawBytes += uint64(len(raw))
		st.Chunks++
	}
	return st, nil
}

// DecodeDir is Decode from local directories root/t0 .. root/tN.
func DecodeDir(root string, w io.Writer) (DecodeStats, error) {
	return Decode(context.Background(), DirStores(root), w)
}

// ------------------------------------------------------------------ repair

// Repair restores full redundancy: for every committed chunk it finds missing shards
// (and, with deep=true, corrupt ones) and manifests, rebuilds them from any k good
// shards, and writes them back. A quick pass costs one HEAD per shard; a deep pass
// downloads and verifies every shard.
func Repair(ctx context.Context, cfg Config, stores []Store, deep bool) (RepairStats, error) {
	var st RepairStats
	cfg = cfg.normalize()
	manifests, err := loadManifests(ctx, stores)
	if err != nil {
		return st, err
	}
	var cache rsCache
	var retries int64
	for _, seq := range orderedSeqs(manifests) {
		lm := manifests[seq]
		m := &lm.M
		n := m.K + m.M
		if len(stores) < n {
			return st, fmt.Errorf("chunk %d needs %d targets, have %d", seq, n, len(stores))
		}
		st.Chunks++
		expectLen := int64(shardHdr + (m.BlobLen+m.K-1)/m.K + shardTrailer)

		ok := make([]bool, n)
		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if deep {
					_, _, s := fetchShard(ctx, stores[i], m, i)
					ok[i] = s == shardOK
				} else {
					size, err := stores[i].Stat(ctx, shardKey(m.ChunkID, i))
					ok[i] = err == nil && size == expectLen
				}
			}(i)
		}
		wg.Wait()
		st.ShardsChecked += uint64(n)

		// manifests: every target should hold a copy
		for i := 0; i < n; i++ {
			if _, err := stores[i].Stat(ctx, manifestKey(m.ChunkID)); errors.Is(err, ErrNotFound) {
				if retry(ctx, cfg, &retries, func() error { return stores[i].Put(ctx, manifestKey(m.ChunkID), lm.Raw) }) == nil {
					st.ManifestsRepaired++
				}
			}
		}

		var missing []int
		for i, g := range ok {
			if !g {
				missing = append(missing, i)
			}
		}
		if len(missing) == 0 {
			continue
		}

		// read every shard that looks present, verify it, and rebuild the rest
		shards := make([][]byte, n)
		blobLen := m.BlobLen
		valid := 0
		var mu sync.Mutex
		for i := 0; i < n; i++ {
			if !ok[i] {
				continue
			}
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				p, _, s := fetchShard(ctx, stores[i], m, i)
				mu.Lock()
				if s == shardOK {
					shards[i] = p
					valid++
				}
				mu.Unlock()
			}(i)
		}
		wg.Wait()
		missing = missing[:0]
		for i := 0; i < n; i++ {
			if shards[i] == nil {
				missing = append(missing, i)
			}
		}
		if valid < m.K {
			st.Unrecoverable++
			continue
		}
		rs, err := cache.get(m.K, m.M)
		if err != nil {
			return st, err
		}
		if len(missing) > 0 {
			if err := rs.Reconstruct(shards); err != nil {
				st.Unrecoverable++
				continue
			}
		}
		idb, err := hex.DecodeString(m.ChunkID)
		if err != nil || len(idb) != 16 {
			st.Unrecoverable++
			continue
		}
		var id [16]byte
		copy(id[:], idb)
		for _, i := range missing {
			file := ShardBytes(Config{K: m.K, M: m.M}, i, id, blobLen, shards[i])
			if retry(ctx, cfg, &retries, func() error { return stores[i].Put(ctx, shardKey(m.ChunkID, i), file) }) == nil {
				st.ShardsRepaired++
			} else {
				st.ShardsFailed++
			}
		}
	}
	return st, nil
}
