"""Turn the generated TPC-DS tables into the Parquet base copy that every layout is made from, for sizes above SF1.

Run inside bd17-spark35:  python3 tpcds_base.py <generated dir> <output dir> <SF1 base manifest.json> <sf>
SF1's base copy was written by tpcds_smoke_spark.py, which also runs every query; this only converts. Same writer
settings. Stops if a table's column names or types differ from SF1's, or if a row count changes."""
import glob, json, os, sys
from pyspark.sql import SparkSession

SRC, OUT, REF, SF = sys.argv[1:5]
ref = json.load(open(REF))["tables"]
files = {os.path.basename(p)[:-8]: p for p in glob.glob(f"{SRC}/*.parquet")}
assert set(files) == set(ref), f"tables differ: {set(files) ^ set(ref)}"
assert not os.path.exists(f"{OUT}/manifest.json"), f"{OUT} is already complete"
spark = (SparkSession.builder.master("local[8]").config("spark.driver.memory", "6g").config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.parquet.writeLegacyFormat", "true").getOrCreate())  # Hive-readable decimals
spark.sparkContext.setLogLevel("ERROR")
os.makedirs(OUT, exist_ok=True); os.chmod(OUT, 0o777)
tables = {}
for t in sorted(files):
    src = spark.read.parquet(files[t])
    schema = [[f.name, f.dataType.simpleString()] for f in src.schema]
    assert schema == [list(c) for c in ref[t]["schema"]], f"{t}: columns differ from SF1"
    src.write.mode("overwrite").parquet(f"{OUT}/{t}")
    n = spark.read.parquet(f"{OUT}/{t}").count()
    assert n == src.count(), f"{t}: row count changed"
    tables[t] = {"path": f"{OUT}/{t}", "schema": schema, "rows": n}
    print(f"{t:24s} {n:>12,} rows", flush=True)
json.dump({"sf": SF, "tables": tables}, open(f"{OUT}/manifest.json", "w"), indent=1)
print(f"tpcds sf{SF}: {len(tables)} tables, {sum(t['rows'] for t in tables.values()):,} rows")
