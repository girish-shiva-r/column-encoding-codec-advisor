"""Advisor step 3: the real size and decode time of every column under every option both engines can read.

Run inside bd17-spark35 (PyArrow), on the PC with nothing else running:
    python3 measure_costs.py <base manifest.json> <profile.json> <compat.json> <out.json> [max rows per table]
    python3 measure_costs.py                     # self-check on made-up data
Each column is written alone with each option, in row groups of the size the advisor layout will use, but no larger than
a file of the base copy, since every layout splits its tables into files. With a row limit, a larger table is measured on
whole files spread evenly over it, and bytes and seconds are scaled up to the full row count;
size = its column chunks in that file, decode = the fastest of 3 reads of the file into memory on one core (with several,
the time would depend on the number of row groups, and a sample could not be scaled up).
The profile prunes options that cannot apply: delta only on whole-number columns (int, bigint, date; never decimals,
which Hive-readable files store as fixed-length bytes), and no dictionary where no row group's dictionary fits.
ORC: a string column is measured with and without a dictionary; other ORC columns have one encoding.
Output: {"tables": {table: {"rows_per_group", "columns": {column: {"parquet": {"codec/encoding": [bytes, seconds]},
                                                                    "orc": {"codec/encoding": [bytes, seconds]}}}}}}
shortcut: decode times come from PyArrow's C++ readers, not Hive's or Spark's Java ones; they rank options,
          they do not predict query times."""
import glob, io, json, os, sys, time
import pyarrow as pa, pyarrow.orc as po, pyarrow.parquet as pq

GROUP_BYTES = 256 << 20  # the paper's 256 MB row groups and stripes, as parquet_none / orc_none
WHOLE = ("int32", "int64", "date32[day]")
ORC_CODEC = {"none": "uncompressed"}  # pyarrow's ORC name for no compression

def fastest(read, n=3):
    best = float("inf")
    for _ in range(n):
        t0 = time.perf_counter(); read(); best = min(best, time.perf_counter() - t0)
    return best

def parquet_option(col, codec, enc, rows):
    buf = io.BytesIO()
    kw = {"use_dictionary": True} if enc == "dictionary" else \
         {"use_dictionary": False, "column_encoding": "DELTA_BINARY_PACKED" if enc == "delta" else "PLAIN"}
    pq.write_table(pa.table({"c": col}), buf, compression=codec, row_group_size=rows, version="1.0",
                   data_page_size=1 << 20, write_statistics=False, **kw)
    m = pq.ParquetFile(io.BytesIO(buf.getvalue())).metadata
    size = sum(m.row_group(g).column(0).total_compressed_size for g in range(m.num_row_groups))
    return size, fastest(lambda: pq.ParquetFile(io.BytesIO(buf.getvalue())).read(use_threads=False))

def orc_option(col, codec, enc):
    buf = io.BytesIO()
    po.write_table(pa.table({"c": col}), buf, compression=ORC_CODEC.get(codec, codec), stripe_size=GROUP_BYTES,
                   compression_block_size=1 << 20, dictionary_key_size_threshold=1.0 if enc == "dictionary" else 0.0)
    return len(buf.getvalue()), fastest(lambda: po.ORCFile(io.BytesIO(buf.getvalue())).read())

def measure_column(col, prof, compat, rows):
    out = {"parquet": {}, "orc": {}}
    encs = [e for e in compat["parquet"]["encodings"]
            if (e != "delta" or prof["type"] in WHOLE) and (e != "dictionary" or prof.get("dict_fit_share", 1) > 0)]
    for codec in compat["parquet"]["codecs"]:
        for enc in encs:
            out["parquet"][f"{codec}/{enc}"] = parquet_option(col, codec, enc, rows)
    for codec in compat["orc"]["codecs"]:
        for enc in (("dictionary", "direct") if prof["type"] == "string" and compat["orc"]["direct_encoding"] else ("default",)):
            out["orc"][f"{codec}/{enc}"] = orc_option(col, codec, enc)
    return out

def sample_files(path, max_rows):
    """(files to read, rows in the whole table, rows in its largest file)"""
    files = sorted(glob.glob(f"{path}/*.parquet")); rows = [pq.ParquetFile(f).metadata.num_rows for f in files]
    assert files, f"no Parquet files in {path}"
    k = len(files) if not max_rows or sum(rows) <= max_rows else max(1, int(max_rows * len(files) / sum(rows)))
    return [files[(2 * i + 1) * len(files) // (2 * k)] for i in range(k)], sum(rows), max(rows)

def measure(manifest, profile, compat, max_rows=0):
    res = {}
    for t, d in manifest["tables"].items():
        p = profile["tables"][t]
        row_bytes = sum(c.get("avg_bytes", 0) for c in p["columns"].values()) or 1
        files, total, largest = sample_files(d["path"], max_rows)
        assert total == p["rows"], f"{t}: {total} rows, the profile has {p['rows']}"
        rows = max(1, min(int(GROUP_BYTES / row_bytes), largest))  # PyArrow sizes row groups in rows, not bytes
        tbl = pq.read_table(files); up = total / max(1, tbl.num_rows)
        t0 = time.monotonic()
        cols = {c: measure_column(tbl.column(c).combine_chunks(), p["columns"][c], compat, rows) for c in tbl.column_names}
        res[t] = {"rows_per_group": rows, "measured_rows": tbl.num_rows, "columns": {
            c: {f: {k: [round(b * up), sec * up] for k, (b, sec) in o.items()} for f, o in fmts.items()} for c, fmts in cols.items()}}
        print(f"{t:24} {len(tbl.column_names):3} columns {tbl.num_rows / max(1, total):4.0%} of rows {time.monotonic() - t0:6.1f}s", flush=True)
    return {"tables": res}

def self_check():
    import tempfile
    n = 20000
    t = pa.table({"k": pa.array(range(n), pa.int32()), "s": pa.array(["v%d" % (i % 7) for i in range(n)])})
    compat = {"parquet": {"codecs": ["none", "snappy"], "encodings": ["plain", "dictionary", "delta"]},
              "orc": {"codecs": ["none", "zlib"], "direct_encoding": True}}
    with tempfile.TemporaryDirectory() as d:
        pq.write_table(t, f"{d}/part-0.parquet")
        prof = {"tables": {"t": {"rows": n, "columns": {"k": {"type": "int32", "avg_bytes": 4, "dict_fit_share": 1},
                                                        "s": {"type": "string", "avg_bytes": 6, "dict_fit_share": 1}}}}}
        r = measure({"tables": {"t": {"path": d}}}, prof, compat)["tables"]["t"]["columns"]
        for i in range(1, 4):  # 4 equal files: half the rows must be 2 files and give nearly the same sizes
            pq.write_table(t, f"{d}/part-{i}.parquet")
        prof["tables"]["t"]["rows"] = 4 * n
        full, half = (measure({"tables": {"t": {"path": d}}}, prof, compat, m)["tables"]["t"] for m in (0, 2 * n))
        assert (full["measured_rows"], half["measured_rows"]) == (4 * n, 2 * n)
        x, y = (z["columns"]["s"]["parquet"]["none/plain"][0] for z in (full, half)); assert abs(x - y) < 0.01 * x, (x, y)
    k, s = r["k"]["parquet"], r["s"]["parquet"]
    assert set(k) == {f"{c}/{e}" for c in ("none", "snappy") for e in ("plain", "dictionary", "delta")}
    assert "none/delta" not in s and set(r["s"]["orc"]) == {"none/dictionary", "none/direct", "zlib/dictionary", "zlib/direct"}
    assert k["none/delta"][0] < k["none/plain"][0] / 10, "a sorted column must shrink with delta"
    assert s["none/dictionary"][0] < s["none/plain"][0] / 5, "7 distinct values must shrink with a dictionary"
    assert all(b > 0 and sec > 0 for o in r.values() for f in o.values() for b, sec in f.values())
    print("self-check ok")

if __name__ == "__main__":
    if len(sys.argv) == 1:
        sys.exit(self_check())
    M, P, C = (json.load(open(a)) for a in sys.argv[1:4])
    res = measure(M, P, C, int(sys.argv[5]) if len(sys.argv) > 5 else 0)
    with open(sys.argv[4] + ".tmp", "w") as f:
        json.dump(res, f)
    os.replace(sys.argv[4] + ".tmp", sys.argv[4])
    print(f"{len(res['tables'])} tables -> {sys.argv[4]}")
