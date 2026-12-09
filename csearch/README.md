# CSearch (`csearch`)

Purpose-built C search & log analytics engine designed for SearchBench (`otel_logs`), using only `libzstd` (+ `libcurl` for native S3 SigV4 Range-GETs).

## On-Disk Binary Format (`SBX1`)

1. **`meta.bin`** (ZSTD-compressed header/manifest — ~65 KB at 10M rows):
   - Compact dictionaries (`ServiceName`, `SeverityText`, `ScopeName`)
   - Sorted `core_vocab[]` (pure-alpha core tokens + promoted constant slots)
   - `token_tpls[]` & exact lossless `text_tpls[]` (2-pass pure-alpha + `nvals == 1` constant-slot promotion)
   - `cube[]` (`token_tpl_id, svc_id, sev_id, sev_num, scope_id, minute_off -> count`)
   - `block_index[]` (`Timestamp DESC` block min/max, `svc_mask`, `max_sev_num`, 256-bit `tpl_bloom`)
2. **`blocks.bin`** (64K-row ZSTD blocks sorted globally `Timestamp DESC`):
   - Delta-varint timestamps, columnar dims, `text_tpl_id`, `trace_idx`, and per-row `vars_blob` for byte-for-byte `Body` reconstruction.
3. **`rare.bin`** (exact side index for `<V>` variable tokens):
   - 3 alphabet-partitioned sorted buckets (`DIGIT` / `HEX` / `GENERAL`) with postings laid out in strict lexicographic order (so prefix queries coalesce to 1 contiguous S3 Range-GET) storing `(doc_id, cube_row_id)`.
4. **`traces.bin`**:
   - ZSTD-compressed `TraceId` bitsets per `ServiceName` and per `(ServiceName, token_tpl_id)` for bitwise `OR`/`AND`/`popcnt` joins.
5. **`cold.bin`**:
   - Lossless ZSTD Parquet of all remaining unqueried OTel columns (`SpanId`, `*Attributes`, etc.).

## Usage

```bash
make -C csearch all

# Local smoke run via SearchBench driver
CSEARCH_MODE=cli SEARCHBENCH_DATA_DIR=/path/to/data SEARCHBENCH_DATASET=otel_logs_1m ./csearch/benchmark.sh --index

# Direct S3 query (reads AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN / AWS_REGION)
./csearch/csearch_query --batch s3://<bucket>/<prefix>/csearch_idx csearch/queries.dsl

# AF_UNIX daemon + client (3-line wire protocol)
./csearch/csearch_query --daemon s3://<bucket>/<prefix>/csearch_idx /tmp/csearch.sock
echo 'count where (t error)' | ./csearch/csearch_query --client /tmp/csearch.sock
```
