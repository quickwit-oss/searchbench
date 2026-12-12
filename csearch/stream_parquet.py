#!/usr/bin/env python3
"""Stream OTel-logs parquet files into csearch_load as packed binary batches,
while writing unqueried cold columns losslessly to cold.bin on a background thread."""
import array
import glob
import os
import queue
import struct
import sys
import threading
import pyarrow as pa
import pyarrow.parquet as pq

HOT_COLS = ["Timestamp", "TraceId", "ServiceName", "SeverityText", "SeverityNumber", "ScopeName", "Body"]

def pack_str_col(arr):
    if pa.types.is_large_string(arr.type):
        arr = arr.cast(pa.string())
    bufs = arr.buffers()
    n = len(arr)
    off_start = arr.offset
    off_mv = memoryview(bufs[1]).cast("i")[off_start : off_start + n + 1]
    base = off_mv[0]
    end = off_mv[n]
    if base == 0:
        off_bytes = off_mv.tobytes()
    else:
        adj = array.array("I", (x - base for x in off_mv))
        off_bytes = adj.tobytes()
    data_bytes = memoryview(bufs[2])[base:end].tobytes() if end > base else b""
    return off_bytes, data_bytes

def main():
    if len(sys.argv) < 3:
        sys.exit("usage: stream_parquet.py <data_dir> <cold_out_path>")
    data_dir = sys.argv[1]
    cold_path = sys.argv[2]
    files = sorted(glob.glob(os.path.join(data_dir, "part_*.parquet")))
    if not files:
        sys.exit(f"no part_*.parquet found in {data_dir}")

    cold_q = queue.Queue(maxsize=4)
    cold_err = []

    def cold_worker():
        writer = None
        try:
            while True:
                item = cold_q.get()
                if item is None:
                    break
                if writer is None:
                    writer = pq.ParquetWriter(
                        cold_path, item.schema,
                        compression="zstd", compression_level=1, use_dictionary=True,
                    )
                writer.write_table(item)
        except Exception as exc:
            cold_err.append(exc)
        finally:
            if writer is not None:
                writer.close()

    t_cold = threading.Thread(target=cold_worker, daemon=True)
    t_cold.start()

    out = sys.stdout.buffer
    try:
        for path in files:
            pf = pq.ParquetFile(path)
            all_cols = pf.schema_arrow.names
            cold_cols = [c for c in all_cols if c not in HOT_COLS]
            for batch in pf.iter_batches(batch_size=65536):
                n = batch.num_rows
                if n == 0:
                    continue
                if cold_cols:
                    cold_tbl = pa.Table.from_arrays(
                        [batch.column(batch.schema.get_field_index(c)) for c in cold_cols],
                        names=cold_cols,
                    )
                    cold_q.put(cold_tbl)

                ts_arr = batch.column(batch.schema.get_field_index("Timestamp")).cast(pa.int64())
                sevn_arr = batch.column(batch.schema.get_field_index("SeverityNumber")).cast(pa.uint8())
                ts_bytes = memoryview(ts_arr.buffers()[1])[ts_arr.offset * 8 : (ts_arr.offset + n) * 8].tobytes()
                sevn_bytes = memoryview(sevn_arr.buffers()[1])[sevn_arr.offset : sevn_arr.offset + n].tobytes()

                str_cols = ["TraceId", "ServiceName", "SeverityText", "ScopeName", "Body"]
                packed = [pack_str_col(batch.column(batch.schema.get_field_index(c))) for c in str_cols]

                hdr = [n] + [len(d) for _, d in packed]
                out.write(struct.pack("<6I", *hdr))
                out.write(ts_bytes)
                out.write(sevn_bytes)
                for off_b, data_b in packed:
                    out.write(off_b)
                    out.write(data_b)
        out.write(struct.pack("<I", 0))
        out.flush()
    finally:
        cold_q.put(None)
        t_cold.join()
        if cold_err:
            raise cold_err[0]

if __name__ == "__main__":
    main()
