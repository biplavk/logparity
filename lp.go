// Package logparity is a Go implementation of Log-Parity (Format Spec v0.1).
//
// Pipeline: raw log chunk -> seekable zstd blob -> (k+m) Reed-Solomon shards
// -> one shard object per target (bucket/provider/directory) plus a JSON manifest
// copied to every target.
//
// The on-disk format is byte-compatible with the Rust prototype.
package logparity

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"runtime"
	"sync"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/zeebo/blake3"
)

const (
	FormatMajor  = 1
	FormatMinor  = 0
	FrameRaw     = 256 << 10 // raw bytes per seekable zstd frame
	shardHdr     = 64
	shardTrailer = 8
	blobFooter   = 64
	frameEntry   = 24
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func crc(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }

type Config struct {
	K, M      int
	ChunkSize int
	ZstdLevel int // zstd-style level; mapped to the nearest Go encoder level

	MinCommit      int           // shards that must be stored before the manifest is written (default K+1)
	ManifestQuorum int           // manifest copies needed to call a chunk committed (default K)
	Retries        int           // attempts per upload (default 3)
	RetryBase      time.Duration // first backoff, doubled each retry (default 200ms)
	MaxInflight    int           // chunks uploading at once while the next one compresses (default 4)
}

func DefaultConfig() Config {
	return Config{K: 4, M: 2, ChunkSize: 16 << 20, ZstdLevel: 3}.normalize()
}

func (c Config) normalize() Config {
	n := c.K + c.M
	if c.MinCommit == 0 {
		c.MinCommit = c.K + 1
	}
	if c.MinCommit < c.K {
		c.MinCommit = c.K
	}
	if c.MinCommit > n {
		c.MinCommit = n
	}
	if c.ManifestQuorum == 0 {
		c.ManifestQuorum = c.K
	}
	if c.ManifestQuorum > n {
		c.ManifestQuorum = n
	}
	if c.Retries <= 0 {
		c.Retries = 3
	}
	if c.RetryBase <= 0 {
		c.RetryBase = 200 * time.Millisecond
	}
	if c.MaxInflight <= 0 {
		c.MaxInflight = 4
	}
	return c
}

type EncodeStats struct {
	RawBytes, BlobBytes, StoredBytes, Chunks uint64
	Degraded                                 uint64 // chunks committed with fewer than k+m shards (repair needed)
	Retries                                  uint64
	TCompress, TEC                           time.Duration
	TUpload                                  time.Duration // summed per-chunk upload time (uploads overlap)
}

type DecodeStats struct {
	Chunks, ReconstructedChunks, BadShards, MissingShards, RawBytes uint64
}

type RepairStats struct {
	Chunks, ShardsChecked, ShardsRepaired, ShardsFailed, ManifestsRepaired, Unrecoverable uint64
}

func hexStr(b []byte) string { return fmt.Sprintf("%x", b) }

// ---------------------------------------------------------------- blob (spec 3)

func footerCRC(f []byte) uint32 {
	tmp := append([]byte(nil), f...)
	copy(tmp[12:16], []byte{0, 0, 0, 0})
	return crc(tmp)
}

// buildBlob compresses raw into independent zstd frames + frame table + 64-byte
// footer, compressing frames in parallel. It also returns the BLAKE3 of raw.
func buildBlob(raw []byte, level int) ([]byte, [32]byte, error) {
	hash := blake3.Sum256(raw)
	enc, err := zstd.NewWriter(nil,
		zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(level)),
		zstd.WithEncoderConcurrency(runtime.GOMAXPROCS(0)))
	if err != nil {
		return nil, hash, err
	}
	defer enc.Close()

	nFrames := (len(raw) + FrameRaw - 1) / FrameRaw
	frames := make([][]byte, nFrames)
	var wg sync.WaitGroup
	sem := make(chan struct{}, runtime.GOMAXPROCS(0))
	for i := 0; i < nFrames; i++ {
		lo, hi := i*FrameRaw, min((i+1)*FrameRaw, len(raw))
		wg.Add(1)
		sem <- struct{}{}
		go func(i int, piece []byte) {
			defer wg.Done()
			frames[i] = enc.EncodeAll(piece, nil)
			<-sem
		}(i, raw[lo:hi])
	}
	wg.Wait()

	total := 0
	for _, fr := range frames {
		total += len(fr)
	}
	blob := make([]byte, 0, total+nFrames*frameEntry+blobFooter)
	table := make([]byte, 0, nFrames*frameEntry)
	for i, fr := range frames {
		rawLen := min(FrameRaw, len(raw)-i*FrameRaw)
		table = binary.LittleEndian.AppendUint64(table, uint64(i*FrameRaw))
		table = binary.LittleEndian.AppendUint64(table, uint64(len(blob)))
		table = binary.LittleEndian.AppendUint32(table, uint32(rawLen))
		table = binary.LittleEndian.AppendUint32(table, uint32(len(fr)))
		blob = append(blob, fr...)
	}
	tableOff := len(blob)
	blob = append(blob, table...)

	f := make([]byte, blobFooter)
	copy(f[0:4], "LPBL")
	f[4], f[5] = FormatMajor, FormatMinor
	binary.LittleEndian.PutUint32(f[8:], uint32(nFrames))
	binary.LittleEndian.PutUint64(f[16:], uint64(tableOff))
	binary.LittleEndian.PutUint64(f[24:], uint64(len(raw)))
	copy(f[32:64], hash[:])
	binary.LittleEndian.PutUint32(f[12:], footerCRC(f))
	return append(blob, f...), hash, nil
}

// BuildBlob is the exported form of buildBlob.
func BuildBlob(raw []byte, level int) ([]byte, error) {
	b, _, err := buildBlob(raw, level)
	return b, err
}

// parseBlob decompresses a whole blob (frames in parallel) and returns the raw bytes
// with their BLAKE3 hash, after checking it against the hash stored in the footer.
func parseBlob(blob []byte) ([]byte, [32]byte, error) {
	var zero [32]byte
	if len(blob) < blobFooter {
		return nil, zero, errors.New("blob too short")
	}
	f := blob[len(blob)-blobFooter:]
	if string(f[0:4]) != "LPBL" {
		return nil, zero, errors.New("bad blob magic")
	}
	if f[4] != FormatMajor {
		return nil, zero, fmt.Errorf("unsupported blob major version %d", f[4])
	}
	if footerCRC(f) != binary.LittleEndian.Uint32(f[12:]) {
		return nil, zero, errors.New("blob footer checksum mismatch")
	}
	count := int(binary.LittleEndian.Uint32(f[8:]))
	tableOff := int(binary.LittleEndian.Uint64(f[16:]))
	rawLen := int(binary.LittleEndian.Uint64(f[24:]))
	if tableOff < 0 || tableOff+count*frameEntry+blobFooter != len(blob) {
		return nil, zero, errors.New("frame table does not match blob length")
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(runtime.GOMAXPROCS(0)))
	if err != nil {
		return nil, zero, err
	}
	defer dec.Close()

	raw := make([]byte, rawLen)
	errs := make([]error, count)
	var wg sync.WaitGroup
	sem := make(chan struct{}, runtime.GOMAXPROCS(0))
	for i := 0; i < count; i++ {
		e := blob[tableOff+i*frameEntry:]
		ro := int(binary.LittleEndian.Uint64(e[0:]))
		co := int(binary.LittleEndian.Uint64(e[8:]))
		rl := int(binary.LittleEndian.Uint32(e[16:]))
		cl := int(binary.LittleEndian.Uint32(e[20:]))
		if ro < 0 || co < 0 || ro+rl > rawLen || co+cl > tableOff {
			return nil, zero, errors.New("frame out of range")
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(i, ro, co, rl, cl int) {
			defer wg.Done()
			defer func() { <-sem }()
			out, err := dec.DecodeAll(blob[co:co+cl], raw[ro:ro:ro+rl])
			if err != nil {
				errs[i] = err
				return
			}
			if len(out) != rl {
				errs[i] = errors.New("frame length mismatch")
				return
			}
			if rl > 0 && &out[0] != &raw[ro] {
				copy(raw[ro:], out)
			}
		}(i, ro, co, rl, cl)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, zero, err
		}
	}
	h := blake3.Sum256(raw)
	if !bytes.Equal(h[:], f[32:64]) {
		return nil, zero, errors.New("raw chunk hash mismatch")
	}
	return raw, h, nil
}

// ParseBlob is the exported form of parseBlob.
func ParseBlob(blob []byte) ([]byte, error) {
	raw, _, err := parseBlob(blob)
	return raw, err
}

// --------------------------------------------------------------- shards (spec 5)

type ShardInfo struct {
	K, M, Idx int
	ChunkID   [16]byte
	BlobLen   int
}

func ShardBytes(cfg Config, idx int, id [16]byte, blobLen int, payload []byte) []byte {
	v := make([]byte, shardHdr+len(payload)+shardTrailer)
	copy(v[0:4], "LPSH")
	v[4], v[5] = FormatMajor, FormatMinor
	v[6], v[7], v[8] = byte(cfg.K), byte(cfg.M), byte(idx)
	if idx >= cfg.K {
		v[9] = 1 // flag bit 0: parity
	}
	copy(v[12:28], id[:])
	binary.LittleEndian.PutUint64(v[28:], uint64(blobLen))
	binary.LittleEndian.PutUint64(v[36:], uint64(len(payload)))
	binary.LittleEndian.PutUint32(v[44:], 1) // compression id 1 = zstd
	binary.LittleEndian.PutUint32(v[60:], crc(v[0:60]))
	copy(v[shardHdr:], payload)
	binary.LittleEndian.PutUint32(v[shardHdr+len(payload):], crc(payload))
	return v
}

// ParseShard validates magic, version, header CRC, lengths and payload CRC.
func ParseShard(v []byte) (ShardInfo, []byte, error) {
	var info ShardInfo
	if len(v) < shardHdr+shardTrailer || string(v[0:4]) != "LPSH" {
		return info, nil, errors.New("bad shard magic or length")
	}
	if v[4] != FormatMajor {
		return info, nil, fmt.Errorf("unsupported shard major version %d", v[4])
	}
	if crc(v[0:60]) != binary.LittleEndian.Uint32(v[60:]) {
		return info, nil, errors.New("shard header checksum mismatch")
	}
	plen := int(binary.LittleEndian.Uint64(v[36:]))
	if plen < 0 || len(v) != shardHdr+plen+shardTrailer {
		return info, nil, errors.New("shard length mismatch")
	}
	payload := v[shardHdr : shardHdr+plen : shardHdr+plen]
	if crc(payload) != binary.LittleEndian.Uint32(v[shardHdr+plen:]) {
		return info, nil, errors.New("shard payload checksum mismatch")
	}
	info.K, info.M, info.Idx = int(v[6]), int(v[7]), int(v[8])
	copy(info.ChunkID[:], v[12:28])
	info.BlobLen = int(binary.LittleEndian.Uint64(v[28:]))
	return info, payload, nil
}

// ------------------------------------------------------------------ manifest

type ShardMeta struct {
	Index  int    `json:"index"`
	Target string `json:"target"`
	Key    string `json:"key"`
	CRC32C uint32 `json:"crc32c"`
	Len    int    `json:"len"`
}

type Manifest struct {
	FormatVersion string      `json:"format_version"`
	Seq           uint64      `json:"seq"`
	ChunkID       string      `json:"chunk_id"`
	K             int         `json:"k"`
	M             int         `json:"m"`
	BlobLen       int         `json:"blob_len"`
	RawLen        int         `json:"raw_len"`
	RawHash       string      `json:"raw_hash_blake3"`
	RecordCount   int         `json:"record_count"`
	Shards        []ShardMeta `json:"shards"`
}

func shardKey(id string, i int) string { return fmt.Sprintf("%s.s%d", id, i) }
func manifestKey(id string) string     { return id + ".json" }

// SynthLogs makes deterministic, moderately realistic access-log lines.
func SynthLogs(n int, seed uint64) []byte {
	x := seed*6364136223846793005 + 1442695040888963407
	next := func() uint64 { x ^= x << 13; x ^= x >> 7; x ^= x << 17; return x }
	levels := []string{"INFO", "INFO", "INFO", "INFO", "WARN", "ERROR", "DEBUG"}
	paths := []string{"/api/v1/users", "/api/v1/orders", "/api/v1/items", "/healthz", "/login", "/api/v2/search"}
	status := []int{200, 200, 200, 200, 201, 304, 404, 500}
	var b bytes.Buffer
	b.Grow(n + 256)
	var ms uint64
	for b.Len() < n {
		ms += next() % 40
		r := next()
		fmt.Fprintf(&b, "2026-11-26T%02d:%02d:%02d.%03dZ %s svc-%02d req=%016x path=%s status=%d latency=%dms user=%d\n",
			(ms/3600000)%24, (ms/60000)%60, (ms/1000)%60, ms%1000,
			levels[r%7], r%37, next(), paths[(r>>8)%6], status[(r>>16)%8], next()%900+1, next()%5000)
	}
	return b.Bytes()
}
