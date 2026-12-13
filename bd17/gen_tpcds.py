"""Generate TPC-DS with DuckDB's dsdgen and save every table as Parquet.
Usage: python gen_tpcds.py <scale_factor>   (0.01 = dev copy, 1 = main run on the PC)
Output: $BD17_DIR/tpcds_sf<sf>/<table>.parquet plus row_counts.json for cross-machine checks."""
import duckdb, json, os, sys

sf = float(sys.argv[1])
out = os.path.join(os.environ.get("BD17_DIR", "/tmp/bd17exp"), f"tpcds_sf{sys.argv[1]}")
os.makedirs(out, exist_ok=True)

# on-disk database so large scale factors spill to disk instead of running out of RAM
db = f"{out}/_gen.duckdb"
con = duckdb.connect(db)
con.execute("INSTALL tpcds; LOAD tpcds;")
con.execute(f"CALL dsdgen(sf={sf})")

counts = {}
for (t,) in con.execute("SHOW TABLES").fetchall():
    # uncompressed source copy: Phase 1 rewrites it into each tested setting
    con.execute(f"COPY {t} TO '{out}/{t}.parquet' (FORMAT parquet, COMPRESSION uncompressed)")
    counts[t] = con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]

con.close(); os.remove(db)
json.dump(counts, open(f"{out}/row_counts.json", "w"), indent=1, sort_keys=True)
assert counts.get("store_sales", 0) > 0, "store_sales is empty"
print(f"{len(counts)} tables -> {out}; store_sales rows = {counts['store_sales']}")
