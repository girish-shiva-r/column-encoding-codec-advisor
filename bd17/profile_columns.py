"""Advisor part 1, column profiling: exact statistics of every column that decide which encoding fits.

Run inside bd17-spark35 on the Parquet base copy that all layouts are made from:
    python3 profile_columns.py <base manifest.json> <out.json>
    python3 profile_columns.py                # self-check on made-up data
Reads every value, one column of one row group at a time. Parquet builds its dictionaries per row group and
stores nulls separately, so runs, order, entropy, delta and dictionary figures are per row group, over the non-null values.
Output: {"sf", "source", "tables": {table: {"rows", "columns": {column: {...}}}}}, with for each column
  type, rows, nulls, ndv (distinct values in the whole table)
  avg_bytes         plain-encoded bytes per value (strings include their 4-byte length)
  top_share         share of the most common value          entropy_bits  fewest bits per value a skew-aware code needs
  avg_run           values per run of equal neighbours     sorted_share  neighbours that do not decrease (1 = sorted)
  rg_ndv_max        most distinct values in a row group    dict_bytes_max  largest dictionary of a row group
  dict_fit_share    values in row groups whose dictionary is within Parquet's 1 MiB limit (beyond it writers go plain)
  dict_ratio        estimated dictionary-encoded size / plain size, ignoring that limit
  range_bits, delta_bits  whole numbers, dates, decimals: bits per value as offsets from the minimum / as differences
                    (decimals: do not choose delta from this, the Hive-readable files store them as fixed-length bytes,
                    and DELTA_BINARY_PACKED takes only INT32 and INT64)
  base_bytes, base_encoded_bytes  actual size in the base copy, with and without its codec
The profile holds no data values. Keep BigBench profiles out of the public repo all the same (kit licence).
shortcut: row groups are the base copy's; profile again if the measured layouts use other row-group sizes."""
import glob, json, math, os, sys, tempfile, time
import numpy as np, pyarrow as pa, pyarrow.compute as pc, pyarrow.parquet as pq

DICT_LIMIT = 1 << 20
WIDTH = {"INT32": 4, "INT64": 8, "INT96": 12, "FLOAT": 4, "DOUBLE": 8, "BOOLEAN": 0.125}

def as_ints(a):
    """Whole-number view of a null-free array (unscaled for decimals), or None if it has none."""
    t = a.type
    if pa.types.is_decimal(t):
        if t.precision > 18:
            return None
        return np.frombuffer(a.buffers()[1], np.int64)[::2][a.offset:a.offset + len(a)]  # low half of 128 bits
    if pa.types.is_date32(t):
        a = a.cast(pa.int32())
    elif pa.types.is_timestamp(t):
        a = a.cast(pa.int64())
    elif not pa.types.is_integer(t):
        return None
    return a.to_numpy().astype(np.int64)

def delta_bits(v):
    """Bits per value as Parquet's DELTA_BINARY_PACKED stores them: blocks of 128 differences in 4 miniblocks, 5-byte header."""
    d = np.diff(v)
    if not len(d):
        return 0.0
    d = np.pad(d, (0, -len(d) % 128), mode="edge").reshape(-1, 4, 32)
    return float(np.ceil(np.log2(d.max(2) - d.min((1, 2))[:, None] + 1.0)).mean()) + 5 * 8 / 128

def profile_chunk(a, width):
    """Statistics of one row group's non-null values, and its distinct values."""
    n, vc = len(a), pc.value_counts(a)
    values, counts = vc.field(0), vc.field(1).to_numpy()
    size = lambda x: pc.sum(pc.binary_length(x)).as_py() + 4 * len(x) if width is None else width * len(x)
    plain, dict_bytes, bits = size(a), size(values), (len(values) - 1).bit_length()
    left, right = a.slice(0, n - 1), a.slice(1)
    starts = np.flatnonzero(pc.not_equal(left, right).to_numpy(zero_copy_only=False)) + 1
    run = np.diff(np.concatenate(([0], starts, [n]))); long = run >= 8  # Parquet run-length encodes 8 or more, else bit-packs
    p = counts / n
    index_bytes = float(run[~long].sum() * bits / 8 + long.sum() * (math.ceil(bits / 8) + 2))
    out = {"n": n, "plain": plain, "ndv": len(values), "dict_bytes": dict_bytes, "index_bytes": index_bytes, "runs": len(run),
           "ordered": pc.sum(pc.less_equal(left, right)).as_py() or 0, "pairs": n - 1, "entropy": float(-(p * np.log2(p)).sum())}
    ints = as_ints(a)
    if ints is not None:
        lo, hi = int(ints.min()), int(ints.max())
        assert hi - lo < 1 << 62, "values too far apart, their differences would overflow 64 bits"
        out.update(lo=lo, hi=hi, delta=delta_bits(ints))
    return out, vc

def profile_column(files, i, name):
    chunks, counts, rows, nulls, stored, encoded = [], [], 0, 0, 0, 0
    for f in files:
        col = f.schema.column(i)
        width = None if col.physical_type == "BYTE_ARRAY" else WIDTH.get(col.physical_type, col.length)
        for g in range(f.num_row_groups):
            m = f.metadata.row_group(g).column(i)
            stored += m.total_compressed_size; encoded += m.total_uncompressed_size
            a = f.read_row_group(g, columns=[name], use_threads=False).column(0).combine_chunks()
            rows += len(a); nulls += a.null_count; a = a.drop_null()
            if len(a):
                c, vc = profile_chunk(a, width)
                chunks.append(c); counts.append(vc)
    out = {"type": str(files[0].schema_arrow.field(i).type), "rows": rows, "nulls": nulls, "ndv": 0,
           "base_bytes": stored, "base_encoded_bytes": encoded}
    if not chunks:
        return out
    merged = pa.table({"v": pa.concat_arrays([c.field(0) for c in counts]), "n": pa.concat_arrays([c.field(1) for c in counts])}
                      ).group_by("v").aggregate([("n", "sum")])
    total = lambda k: sum(c[k] for c in chunks)
    n = total("n"); mean = lambda k: sum(c[k] * c["n"] for c in chunks) / n
    out.update(ndv=len(merged), avg_bytes=total("plain") / n, top_share=pc.max(merged["n_sum"]).as_py() / n, entropy_bits=mean("entropy"),
               avg_run=n / total("runs"), sorted_share=total("ordered") / total("pairs") if total("pairs") else 1.0,
               rg_ndv_max=max(c["ndv"] for c in chunks), dict_bytes_max=max(c["dict_bytes"] for c in chunks),
               dict_fit_share=sum(c["n"] for c in chunks if c["dict_bytes"] <= DICT_LIMIT) / n,
               dict_ratio=(total("dict_bytes") + total("index_bytes")) / total("plain"))
    if "lo" in chunks[0]:
        out.update(range_bits=(max(c["hi"] for c in chunks) - min(c["lo"] for c in chunks)).bit_length(), delta_bits=mean("delta"))
    return {k: round(v, 4) if isinstance(v, float) else v for k, v in out.items()}

def profile_table(path):
    files = [pq.ParquetFile(p) for p in sorted(glob.glob(f"{path}/*.parquet"))]
    assert files, f"no Parquet files in {path}"
    assert all(f.schema.equals(files[0].schema) for f in files), f"{path}: the files have different columns or types"
    cols = {n: profile_column(files, i, n) for i, n in enumerate(files[0].schema_arrow.names)}
    return {"rows": sum(f.metadata.num_rows for f in files), "columns": cols}

def self_check():
    from decimal import Decimal
    n = 1000
    t = pa.table({"seq": pa.array(range(n), pa.int32()), "runs": pa.array([i // 100 for i in range(n)], pa.int64()),
                  "text": ["ab" if i % 4 else "cde" for i in range(n)], "gaps": pa.array([None if i % 2 else 7 for i in range(n)], pa.int32()),
                  "empty": pa.array([None] * n, pa.string()), "down": pa.array([Decimal(-i) / 100 for i in range(n)], pa.decimal128(7, 2))})
    with tempfile.TemporaryDirectory() as d:
        pq.write_table(t.slice(0, 600), f"{d}/a.parquet", row_group_size=300); pq.write_table(t.slice(600), f"{d}/b.parquet")
        c = profile_table(d)["columns"]
    has = lambda name, **want: [(k, c[name][k], v) for k, v in want.items() if abs(c[name][k] - v) > 1e-3]
    bad = (has("seq", ndv=1000, nulls=0, avg_run=1, sorted_share=1, delta_bits=0.3125, range_bits=10, rg_ndv_max=400, top_share=0.001, avg_bytes=4)
           + has("runs", ndv=10, avg_run=100, rg_ndv_max=4, top_share=0.1, range_bits=4) + has("gaps", ndv=1, nulls=500, avg_run=500 / 3, entropy_bits=0)
           + has("text", ndv=2, avg_bytes=6.25, top_share=0.75, entropy_bits=0.8113, dict_bytes_max=13, dict_fit_share=1)
           + has("empty", ndv=0, nulls=1000) + has("down", ndv=1000, sorted_share=0, delta_bits=0.3125, range_bits=10))
    assert not bad, bad
    print("self-check ok")

if __name__ == "__main__":
    if len(sys.argv) == 1:
        sys.exit(self_check())
    SRC, OUT = sys.argv[1:3]
    M = json.load(open(SRC)); assert M.get("format", "parquet") == "parquet", "profile the Parquet base copy"
    prof = {"sf": M.get("sf"), "source": SRC, "tables": {}}
    for t, d in M["tables"].items():
        t0 = time.monotonic(); p = prof["tables"][t] = profile_table(d["path"])
        assert p["rows"] == d.get("rows", p["rows"]), f"{t}: {p['rows']} rows, manifest says {d['rows']}"
        print(f"{t:24} {p['rows']:>10} rows {len(p['columns']):>3} columns {time.monotonic() - t0:6.1f}s", flush=True)
    with open(OUT + ".tmp", "w") as f:
        json.dump(prof, f, indent=1)
    os.replace(OUT + ".tmp", OUT)
    print(f"{len(prof['tables'])} tables, {sum(len(t['columns']) for t in prof['tables'].values())} columns -> {OUT}")
