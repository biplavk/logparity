# Log-Parity

Erasure-coded, compressed log storage for S3-compatible buckets.

Log-Parity takes a stream of text logs, compresses it, splits it into **6 shards (4 data + 2 parity)**, and stores each shard in a different bucket. Any 4 of the 6 shards are enough to read everything back, so you pay about **1.5x** the compressed size instead of 3x for replication, and still survive losing any 2 targets.

> **Status: working prototype.** The core (compress, encode, store, read, repair) is tested. It is **not** ready for production data. See [Known gaps](#known-gaps).

---

## Contents
1. [Folder layout](#folder-layout)
2. [Requirements](#requirements)
3. [Build and test](#build-and-test)
4. [Quick start (local folders)](#quick-start-local-folders)
5. [Using S3-compatible storage](#using-s3-compatible-storage)
6. [Command reference](#command-reference)
7. [How it works](#how-it-works)
8. [Measured results](#measured-results)
9. [Known gaps](#known-gaps)
10. [Troubleshooting](#troubleshooting)

---

## Folder layout

```
log-parity-go-v2/
├── go.mod, go.sum          Go module files (must sit next to the .go files below)
├── lp.go                   blob and shard formats, config, checksums
├── pipeline.go             encode, decode, repair
├── store.go                Store interface and the local-directory target
├── s3store.go              S3-compatible target (AWS SDK v2)
├── targets.go              targets.json loader
├── *_test.go               tests: failure injection, fake S3 server, repair
├── cmd/log-parity/
│   └── main.go             the command-line program
├── artifacts/              targets*.json configuration files
├── release/                built log-parity.exe
├── testlogs/               sample and restored logs (do not commit)
└── README.md
```

## Requirements

- Go 1.22 or newer
- For the S3 features: any S3-compatible server or buckets (MinIO, AWS S3, Backblaze B2, ...)
- Windows, Linux, or macOS. Examples below use Windows `cmd`.

## Build and test

From the project folder (the one that contains `go.mod` and `lp.go`):

```
go mod tidy
go build -o release\log-parity.exe .\cmd\log-parity
go test -count=1 ./...
```

In the examples below, `log-parity` means `release\log-parity.exe`.

## Quick start (local folders)

No server needed. Each `store\t0` .. `store\t5` folder stands in for one bucket.

```
log-parity encode testlogs\app.log store
rmdir /s /q store\t1
rmdir /s /q store\t4
log-parity decode store restored.log
fc /b testlogs\app.log restored.log
log-parity repair store
```

`fc` should report no differences even with two targets deleted. `repair` rebuilds the lost shards and manifests.

## Using S3-compatible storage

### 1. Describe the six targets

Copy `artifacts\targets.example.json` to `artifacts\targets.json`. Entry *i* holds shard *i*. Each entry looks like:

```json
{
  "type": "s3",
  "endpoint": "http://localhost:9000",
  "region": "us-east-1",
  "bucket": "lp0",
  "prefix": "lp/v1/",
  "access_key": "${MINIO_USER}",
  "secret_key": "${MINIO_PASSWORD}",
  "path_style": true
}
```

- `${NAME}` values are read from environment variables, so no secrets live in the file.
- Omit `endpoint` for real AWS S3 and let the AWS credential chain supply keys.
- Local folders also work as targets: `{"type":"dir","path":"tg/a"}`.
- Use a different `prefix` for each log stream (for example `hdfs/v1/`). Two different streams in the same prefix collide, and `decode` will refuse with a "both claim seq" error.

### 2. Run

```
set MINIO_USER=your-access-key
set MINIO_PASSWORD=your-secret-key

log-parity init   --targets artifacts\targets.json
log-parity encode big.log --targets artifacts\targets.json
log-parity decode --targets artifacts\targets.json restored.log
log-parity repair --targets artifacts\targets.json
```

For real use, put the six buckets on different providers or accounts. That is where the extra protection comes from.

## Command reference

```
encode <input|-> (<dir> | --targets FILE)
       [--k N] [--m N] [--chunk-mib N] [--level N] [--min-commit N] [--retries N]
decode (<dir> <output|-> | --targets FILE <output|->)
repair (<dir> | --targets FILE) [--deep]
init   --targets FILE
gen    <file> <MiB>        write a large synthetic log file for testing
bench  [MiB]               end-to-end benchmark on local folders
bench-cpu [MiB]            compression speed for 1, 2, 4 .. N cores
```

| Option | Default | Meaning |
|---|---|---|
| `--k`, `--m` | 4, 2 | data and parity shards (storage overhead is (k+m)/k) |
| `--chunk-mib` | 16 | size of each chunk, cut on a line boundary |
| `--level` | 3 | zstd compression level |
| `--min-commit` | k+1 | shards that must be stored before a chunk counts as committed |
| `--retries` | 3 | upload attempts per shard, with exponential backoff |
| `--deep` (repair) | off | download and checksum every shard, not just compare sizes |

## How it works

**Write path**
1. Read the stream and cut it into chunks (default 16 MiB) at line boundaries.
2. Compress each chunk into independent zstd frames (256 KiB each), compressed in parallel across CPU cores, with a frame table so parts can be read later.
3. Split the compressed blob into 4 data shards and compute 2 parity shards (Reed-Solomon).
4. Upload the 6 shards in parallel, one per target, with retries. The next chunk compresses while this one uploads.
5. Once at least 5 shards are stored, write a small JSON manifest to every target. A chunk counts as **committed** when the manifest is on at least 4 targets. Fewer shards means the run fails and the chunk is not committed.
6. A chunk committed with fewer than 6 shards is **degraded**: readable, but `repair` should be run.

**Read path.** A healthy read downloads only the 4 data shards, so you pay no egress for parity. Parity shards are fetched only for missing or corrupt data shards, and only as many as needed. Every shard and chunk is checksummed (CRC32C per shard, BLAKE3 per chunk).

**Repair.** Finds missing shards and manifests, rebuilds them from any 4 good shards, and writes them back. Quick mode costs one HEAD request per shard. `--deep` downloads and verifies everything, which catches silent corruption.

**On-disk format** (summary; see the Format Spec v0.1 document for details)
- Shard object: 64-byte header (magic `LPSH`, version, k, m, shard index, chunk id, lengths, CRC32C), payload, 8-byte trailer (payload CRC32C).
- Blob: zstd frames, then a frame table, then a 64-byte footer (magic `LPBL`, frame count, BLAKE3 of the raw chunk).
- Chunk ids come from the content hash, so re-uploading the same data is safe.

## Measured results

One Windows laptop (8 logical cores), local MinIO server, HDFS_v1 log dataset from Loghub (1,578 MB). Your numbers will differ.

| Test | Result |
|---|---|
| Compression, zstd level 3 | 1,578 MB to 160 MB (9.9x) |
| Compression, level 1 / level 9 | 10.0x / 10.9x |
| Stored with 4+2 | 240 MB (1.50x of the compressed size) |
| Encode, end to end (level 3) | about 213 MB/s |
| Decode, all shards present | 1,577 MB in 5.6 s (about 283 MB/s) |
| Compression speed by cores (`bench-cpu`) | 1: 79, 2: 132, 4: 217, 8: 251 MB/s |
| Byte-for-byte check after decode | identical |
| Lose one bucket, read, `repair`, read again | all correct; second read needs no reconstruction |

Most of the saving here comes from compression, not erasure coding. Results on one dataset do not predict other logs.

## Known gaps

- **No write-ahead log.** If the process dies mid-run, unflushed data is lost. Re-run the whole input; chunk ids are content-derived, so re-uploads are safe.
- **No encryption.** Shards are stored as compressed plaintext.
- **No immutability or retention rules** (such as S3 Object Lock, legal hold, or automatic expiry).
- **No time index or ranged reads yet.** Reading means decoding whole chunks. The frame table is already in each blob to support this later.
- **One stream per prefix.** There is no built-in stream namespace yet.
- **No orphan cleanup** for shards of chunks that never committed.
- **Tested only** against an in-memory fake S3 server and one local MinIO server, never against real cloud providers.
- No Fluent Bit or Vector integration, no daemon mode.

## Troubleshooting

| Problem | Fix |
|---|---|
| `go: go.mod file not found` | Run Go commands from the folder that holds `go.mod`, and keep `go.mod` next to `lp.go`. |
| `go test` is blocked ("Application Control policy") | Build the test program into the project folder: `go test -c -o logparity.test.exe .` then run `logparity.test.exe`. |
| `decode` says "both claim seq" | Two different streams share one prefix. Use a separate `prefix` per stream. |
| `encode` fails with "NOT committed" | Fewer than 5 of 6 targets were reachable. Check credentials, endpoints, and bucket names, or lower `--min-commit` (not below 4). |
| `encode` prints "degraded" | A target was unreachable but enough shards landed. Fix it, then run `repair`. |

## Data and credits

Benchmarks used the Loghub collection of system logs (https://github.com/logpai/loghub). Check its license terms before publishing benchmark results or redistributing the data.

## License

Not chosen yet.