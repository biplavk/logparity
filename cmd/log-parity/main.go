package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	lp "logparity"
)

const usage = `log-parity (Go, spec v0.1)

Targets are either local directories (<dir>/t0..t5) or the entries of a targets.json file
(see README). Entry i holds shard i.

  log-parity encode <input|-> (<dir> | --targets FILE) [--k N] [--m N] [--chunk-mib N]
                    [--level N] [--min-commit N] [--retries N]
  log-parity decode (<dir> <output|-> | --targets FILE <output|->)
  log-parity repair (<dir> | --targets FILE) [--deep]
  log-parity init   --targets FILE          create missing buckets/directories
  log-parity bench [MiB]                    synthetic end-to-end benchmark
  log-parity bench-cpu [MiB]                compression speed vs number of CPU cores`

func die(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}

func mbps(b uint64, d time.Duration) float64 { return float64(b) / 1e6 / max(d.Seconds(), 1e-9) }

func parseArgs(a []string) (pos []string, flags map[string]string) {
	flags = map[string]string{}
	for i := 0; i < len(a); i++ {
		if strings.HasPrefix(a[i], "--") {
			name := a[i][2:]
			if name == "deep" {
				flags[name] = "1"
				continue
			}
			if i+1 >= len(a) {
				die(fmt.Errorf("flag --%s needs a value", name))
			}
			flags[name] = a[i+1]
			i++
		} else {
			pos = append(pos, a[i])
		}
	}
	return
}

func intFlag(flags map[string]string, name string, dst *int, scale int) {
	if v, ok := flags[name]; ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			die(fmt.Errorf("--%s: %q is not a number", name, v))
		}
		*dst = n * scale
	}
}

func main() {
	ctx := context.Background()
	if len(os.Args) < 2 {
		fmt.Println(usage)
		return
	}
	cmd := os.Args[1]
	pos, flags := parseArgs(os.Args[2:])

	// resolve targets: --targets FILE, or the first remaining positional is a directory
	stores := func(dirPos int) ([]lp.Store, []string) {
		if f := flags["targets"]; f != "" {
			s, err := lp.LoadTargets(ctx, f)
			if err != nil {
				die(err)
			}
			return s, pos
		}
		if len(pos) <= dirPos {
			die(fmt.Errorf("give a directory or --targets FILE"))
		}
		return lp.DirStores(pos[dirPos]), append(append([]string{}, pos[:dirPos]...), pos[dirPos+1:]...)
	}

	switch cmd {
	case "encode":
		if len(pos) < 1 {
			die(fmt.Errorf("encode needs an input file (or -)"))
		}
		cfg := lp.DefaultConfig()
		intFlag(flags, "k", &cfg.K, 1)
		intFlag(flags, "m", &cfg.M, 1)
		intFlag(flags, "chunk-mib", &cfg.ChunkSize, 1<<20)
		intFlag(flags, "level", &cfg.ZstdLevel, 1)
		intFlag(flags, "min-commit", &cfg.MinCommit, 1)
		intFlag(flags, "retries", &cfg.Retries, 1)
		st, rest := stores(1)
		_ = rest
		var in io.Reader = os.Stdin
		if pos[0] != "-" {
			f, err := os.Open(pos[0])
			if err != nil {
				die(err)
			}
			defer f.Close()
			in = f
		}
		t := time.Now()
		es, err := lp.EncodeStream(ctx, cfg, in, st)
		report(cfg, es, time.Since(t))
		if err != nil {
			die(err)
		}
		if es.Degraded > 0 {
			fmt.Fprintf(os.Stderr, "WARNING: %d chunk(s) are committed but degraded - run `log-parity repair` to restore full redundancy\n", es.Degraded)
		}

	case "decode":
		st, rest := stores(0)
		if len(rest) < 1 {
			die(fmt.Errorf("decode needs an output file (or -)"))
		}
		out := rest[len(rest)-1]
		var w io.Writer = os.Stdout
		if out != "-" {
			f, err := os.Create(out)
			if err != nil {
				die(err)
			}
			defer f.Close()
			w = f
		}
		bw := bufio.NewWriterSize(w, 1<<20)
		t := time.Now()
		ds, err := lp.Decode(ctx, st, bw)
		bw.Flush()
		if err != nil {
			die(err)
		}
		fmt.Fprintf(os.Stderr, "decoded %d chunks, %d MB in %.2fs | reconstructed chunks: %d | missing shards: %d | corrupt shards: %d\n",
			ds.Chunks, ds.RawBytes/1_000_000, time.Since(t).Seconds(), ds.ReconstructedChunks, ds.MissingShards, ds.BadShards)

	case "repair":
		st, _ := stores(0)
		cfg := lp.DefaultConfig()
		t := time.Now()
		rs, err := lp.Repair(ctx, cfg, st, flags["deep"] != "")
		if err != nil {
			die(err)
		}
		fmt.Fprintf(os.Stderr, "checked %d chunks (%d shards) in %.1fs | shards repaired: %d | manifests repaired: %d | failed writes: %d | UNRECOVERABLE chunks: %d\n",
			rs.Chunks, rs.ShardsChecked, time.Since(t).Seconds(), rs.ShardsRepaired, rs.ManifestsRepaired, rs.ShardsFailed, rs.Unrecoverable)
		if rs.Unrecoverable > 0 || rs.ShardsFailed > 0 {
			os.Exit(2)
		}

	case "init":
		st, _ := stores(0)
		for i, s := range st {
			switch v := s.(type) {
			case interface{ EnsureBucket(context.Context) error }:
				if err := v.EnsureBucket(ctx); err != nil {
					die(fmt.Errorf("target %d (%s): %w", i, s.Name(), err))
				}
			case lp.Initializer:
				if err := v.Init(ctx); err != nil {
					die(err)
				}
			}
			fmt.Fprintf(os.Stderr, "target %d ready: %s\n", i, s.Name())
		}

	case "bench":
		mib := 256
		if len(pos) > 0 {
			mib, _ = strconv.Atoi(pos[0])
		}
		cfg := lp.DefaultConfig()
		fmt.Fprintf(os.Stderr, "generating %d MiB of synthetic logs (%d CPU cores)...\n", mib, runtime.NumCPU())
		data := lp.SynthLogs(mib<<20, 42)
		dir := filepath.Join(os.TempDir(), fmt.Sprintf("lp-bench-go-%d", os.Getpid()))
		defer os.RemoveAll(dir)
		t := time.Now()
		es, err := lp.EncodeDir(cfg, bytes.NewReader(data), dir)
		if err != nil {
			die(err)
		}
		report(cfg, es, time.Since(t))
		t = time.Now()
		ds, err := lp.DecodeDir(dir, io.Discard)
		if err != nil {
			die(err)
		}
		fmt.Fprintf(os.Stderr, "decode (all shards present): %.0f MB/s\n", mbps(ds.RawBytes, time.Since(t)))
		os.RemoveAll(filepath.Join(dir, "t0"))
		os.RemoveAll(filepath.Join(dir, "t3"))
		t = time.Now()
		ds, err = lp.DecodeDir(dir, io.Discard)
		if err != nil {
			die(err)
		}
		fmt.Fprintf(os.Stderr, "decode (2 targets lost, %d chunks reconstructed): %.0f MB/s\n", ds.ReconstructedChunks, mbps(ds.RawBytes, time.Since(t)))

	case "bench-cpu":
		mib := 128
		if len(pos) > 0 {
			mib, _ = strconv.Atoi(pos[0])
		}
		data := lp.SynthLogs(mib<<20, 42)
		fmt.Fprintf(os.Stderr, "compressing %d MiB with 1..%d cores (zstd level 3, 256 KiB frames)\n", mib, runtime.NumCPU())
		var base float64
		for _, w := range workerSteps(runtime.NumCPU()) {
			runtime.GOMAXPROCS(w)
			best := time.Hour
			for r := 0; r < 2; r++ {
				t := time.Now()
				if _, err := lp.BuildBlob(data, 3); err != nil {
					die(err)
				}
				best = min(best, time.Since(t))
			}
			sp := mbps(uint64(len(data)), best)
			if base == 0 {
				base = sp
			}
			fmt.Fprintf(os.Stderr, "  %2d core(s): %6.0f MB/s  (%.1fx vs 1 core)\n", w, sp, sp/base)
		}

	default:
		fmt.Println(usage)
	}
}

func workerSteps(n int) []int {
	steps := []int{1}
	for w := 2; w < n; w *= 2 {
		steps = append(steps, w)
	}
	if n > 1 {
		steps = append(steps, n)
	}
	return steps
}

func report(cfg lp.Config, st lp.EncodeStats, total time.Duration) {
	fmt.Fprintf(os.Stderr, "encoded %d chunks, %.1f MB raw -> %.1f MB compressed (%.1fx)\n",
		st.Chunks, float64(st.RawBytes)/1e6, float64(st.BlobBytes)/1e6, float64(st.RawBytes)/float64(max(st.BlobBytes, 1)))
	fmt.Fprintf(os.Stderr, "stored %.1f MB across %d shards/chunk = %.2fx the compressed size (3x replication would be 3.00x)\n",
		float64(st.StoredBytes)/1e6, cfg.K+cfg.M, float64(st.StoredBytes)/float64(max(st.BlobBytes, 1)))
	fmt.Fprintf(os.Stderr, "stage speed (MB/s of raw log): compress %.0f | reed-solomon %.0f | end-to-end %.0f   (retries: %d, degraded chunks: %d)\n",
		mbps(st.RawBytes, st.TCompress), mbps(st.RawBytes, st.TEC), mbps(st.RawBytes, total), st.Retries, st.Degraded)
}
