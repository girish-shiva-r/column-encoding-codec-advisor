"""Advisor steps 4 and 5: choose each column's option from its measured costs and the workload, then write the
Parquet advisor layout. The ORC advisor layout is written by make_layout.py from the same plan.

    python3 advise.py plan <costs.json> <reads.json> <plan.json> [disk MB/s]   # step 4, plain Python
    python3 advise.py write <parquet_none manifest.json> <plan.json> <output dir>  # step 5, inside bd17-spark35
    python3 advise.py                                                           # self-check
The writer makes one file per file of the parquet_none layout, with the same rows, so both layouts give an engine the
same parallel work and differ only in codec and encoding.
Decision, per column, over the options measure_costs.py found readable by both engines:
    time = reads x (bytes / disk speed + decode seconds)   reads = queries that use the column (query_columns.py)
The fastest option wins; ties, and columns no query reads, go to the smallest. Parquet chooses codec and encoding per
column. ORC has one codec per file, so it picks the codec with the least total time for each table, then
dictionary or direct per string column under that codec.
shortcut: disk speed is one number (default 500 MB/s, a cold-cache SSD read); measure it on the PC before the final runs."""
import json, os, sys

def option_key(cost, reads, mbps):
    size, seconds = cost
    return reads * (size / (mbps * 1e6) + seconds), size

def plan(costs, reads, mbps=500.0):
    out = {"disk_mbps": mbps, "parquet": {}, "orc": {}}
    for t, d in costs["tables"].items():
        r = {c: reads.get(f"{t}.{c}", 0) for c in d["columns"]}
        out["parquet"][t] = {"rows_per_group": d["rows_per_group"], "columns": {
            c: min(o["parquet"], key=lambda k: option_key(o["parquet"][k], r[c], mbps)) for c, o in d["columns"].items()}}
        best = {}  # codec -> (total time, total bytes, columns sent to direct)
        for codec in {k.split("/")[0] for o in d["columns"].values() for k in o["orc"]}:
            time = size = 0; direct = []
            for c, o in d["columns"].items():
                k = min((k for k in o["orc"] if k.startswith(codec + "/")), key=lambda k: option_key(o["orc"][k], r[c], mbps))
                (time, size) = (time + option_key(o["orc"][k], r[c], mbps)[0], size + o["orc"][k][0])
                if k.endswith("/direct"):
                    direct.append(c)
            best[codec] = (time, size, direct)
        codec = min(best, key=lambda c: best[c][:2])
        out["orc"][t] = {"codec": codec, "direct": best[codec][2]}
    return out

def write_parquet(manifest, p, out):
    import glob, pyarrow.parquet as pq
    assert os.path.abspath(out) != os.path.dirname(os.path.abspath(manifest)), "the output would overwrite the base copy"
    M = json.load(open(manifest)); size = files = 0
    os.makedirs(out, exist_ok=True); os.chmod(out, 0o777)
    for t, d in M["tables"].items():
        cols, src = p[t]["columns"], sorted(glob.glob(f"{d['path']}/part-*.parquet"))
        assert src, f"{t}: no part files in {d['path']}"
        assert not glob.glob(f"{out}/{t}/*"), f"{t}: {out}/{t} already has files; choose a new output dir"
        enc = {c: o.split("/")[1] for c, o in cols.items()}
        os.makedirs(f"{out}/{t}", exist_ok=True)
        for i, part in enumerate(src):
            tbl, f = pq.read_table(part), f"{out}/{t}/part-{i:05d}.parquet"
            assert set(cols) == set(tbl.column_names), f"{t}: the plan's columns differ from the table's"
            pq.write_table(tbl, f, row_group_size=p[t]["rows_per_group"], version="1.0", data_page_size=1 << 20,
                           compression={c: o.split("/")[0] for c, o in cols.items()},
                           use_dictionary=[c for c, e in enc.items() if e == "dictionary"],
                           column_encoding={c: "DELTA_BINARY_PACKED" if e == "delta" else "PLAIN" for c, e in enc.items() if e != "dictionary"},
                           use_deprecated_int96_timestamps=True)  # Hive 3.1 reads timestamps only as INT96
            assert pq.read_table(f).equals(tbl), f"{t}: the values changed"
            size += os.path.getsize(f); files += 1
        d["path"] = f"{out}/{t}"
    with open(f"{out}/manifest.json.tmp", "w") as fh:
        json.dump({**M, "layout": "parquet_advisor", "format": "parquet", "codec": "per column"}, fh, indent=1)
    os.replace(f"{out}/manifest.json.tmp", f"{out}/manifest.json")
    print(f"parquet_advisor: {len(M['tables'])} tables, {files} files, {size / 1e6:.1f} MB")

def self_check():
    import tempfile, pyarrow as pa, pyarrow.parquet as pq
    MB = 1e6  # bytes; decode seconds chosen so the decision flips with reads
    costs = {"tables": {"t": {"rows_per_group": 1000, "columns": {
        "hot": {"parquet": {"none/plain": [10 * MB, 0.001], "zstd/plain": [4 * MB, 0.030]},
                "orc": {"none/default": [10 * MB, 0.001], "zlib/default": [4 * MB, 0.030]}},
        "cold": {"parquet": {"none/plain": [10 * MB, 0.001], "zstd/plain": [4 * MB, 0.030]},
                 "orc": {"none/default": [10 * MB, 0.001], "zlib/default": [4 * MB, 0.030]}},
        "s": {"parquet": {"none/dictionary": [1 * MB, 0.002], "none/plain": [3 * MB, 0.001]},
              "orc": {"none/dictionary": [1 * MB, 0.002], "none/direct": [3 * MB, 0.001],
                      "zlib/dictionary": [0.5 * MB, 0.004], "zlib/direct": [0.6 * MB, 0.003]}}}}}}
    p = plan(costs, {"t.hot": 50, "t.s": 1})
    assert p["parquet"]["t"]["columns"] == {"hot": "none/plain", "cold": "zstd/plain", "s": "none/dictionary"}, p
    # ORC none: 50 x 0.021 + 0 + 0.004 = 1.054 s; zlib: 50 x 0.038 + 0 + 0.0042 = 1.904 s
    assert p["orc"]["t"] == {"codec": "none", "direct": []}, p
    assert plan(costs, {})["orc"]["t"] == {"codec": "zlib", "direct": []}  # nothing read: smallest wins
    n = 5000
    t = pa.table({"k": pa.array(range(n), pa.int64()), "s": pa.array(["v%d" % (i % 9) for i in range(n)]),
                  "x": pa.array([i * 7919 % 1000 for i in range(n)], pa.int32())})
    with tempfile.TemporaryDirectory() as d:
        os.makedirs(f"{d}/base")
        pq.write_table(t, f"{d}/base/part-0.parquet"); pq.write_table(t.slice(0, 1500), f"{d}/base/part-1.parquet")
        json.dump({"tables": {"t": {"path": f"{d}/base"}}}, open(f"{d}/manifest.json", "w"))
        write_parquet(f"{d}/manifest.json", {"t": {"rows_per_group": 2000, "columns": {
            "k": "snappy/delta", "s": "zstd/dictionary", "x": "none/plain"}}}, f"{d}/out")
        m = pq.ParquetFile(f"{d}/out/t/part-00000.parquet").metadata
        got = {m.row_group(0).column(i).path_in_schema: (m.row_group(0).column(i).compression, m.row_group(0).column(i).encodings)
               for i in range(3)}
        assert m.num_row_groups == 3
        assert pq.ParquetFile(f"{d}/out/t/part-00001.parquet").metadata.num_rows == 1500  # one output file per input file
    assert got["k"][0] == "SNAPPY" and "DELTA_BINARY_PACKED" in got["k"][1], got
    assert got["s"][0] == "ZSTD" and any("DICT" in e for e in got["s"][1]), got
    assert got["x"][0] == "UNCOMPRESSED" and not any("DICT" in e for e in got["x"][1]), got
    print("self-check ok")

if __name__ == "__main__":
    if len(sys.argv) == 1:
        sys.exit(self_check())
    if sys.argv[1] == "plan":
        p = plan(json.load(open(sys.argv[2])), json.load(open(sys.argv[3]))["reads"], *map(float, sys.argv[5:6]))
        with open(sys.argv[4], "w") as f:
            json.dump(p, f, indent=1)
        print("ORC codecs:", {t: o["codec"] for t, o in p["orc"].items()})
    elif sys.argv[1] == "write":
        write_parquet(sys.argv[2], json.load(open(sys.argv[3]))["parquet"], sys.argv[4])
    else:
        sys.exit(__doc__)
