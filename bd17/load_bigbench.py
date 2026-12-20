"""Preprocess BigBench: turn the generator's text files into typed Parquet that Spark and Hive 3.1 both read.

Run inside bd17-spark35 with BD17_DIR=/data, after the TPCx-BB kit has generated the text:
    python3 load_bigbench.py <sf> <path to the kit's hiveCreateLoad.sql>
Reads  $BD17_DIR/bigbench_sf<sf>/<table>/*.dat   (| separated, no header)
Writes $BD17_DIR/bigbench_sf<sf>_hive/<table>/ and manifest.json (path, schema, rows, text_bytes, empty cells
per column). Table definitions come from the kit, which is licensed per user and must not enter this repo.
Stops on: a missing table, a line with the wrong number of fields, a value that does not fit its
column type, or a null in a column the kit marks "not null"."""
import glob, json, os, re, sys
from pyspark.sql import SparkSession, functions as F

SF, DDL = sys.argv[1:3]
D = os.environ.get("BD17_DIR", "/tmp/bd17exp")
SRC, OUT = f"{D}/bigbench_sf{SF}", f"{D}/bigbench_sf{SF}_hive"

def table_defs(sql):
    names = dict(re.findall(r"^set (\w+TableName)=(\w+);", sql, re.M))
    defs = {}
    for var, body in re.findall(r"CREATE EXTERNAL TABLE \$\{hiveconf:(\w+)\}\$\{hiveconf:temporaryTableSuffix\}"
                                r"\s*\(\s*(.*?)\n\s*\)\s*\n\s*ROW FORMAT", sql, re.S):
        cols = []
        for line in filter(lambda l: l and not l.startswith("--"), map(str.strip, body.splitlines())):
            m = re.match(r",?\s*(\w+)\s+(\w+(?:\(\d+,\s*\d+\))?)\s*(--.*)?$", line)
            assert m, f"{names[var]}: cannot read column definition {line!r}"
            cols.append((m[1], m[2], "not null" in (m[3] or "")))
        defs[names[var]] = cols
    assert len(defs) == 23, f"expected 23 BigBench tables, found {len(defs)}"
    return defs

defs = table_defs(open(DDL).read())
missing = [t for t in defs if not glob.glob(f"{SRC}/{t}/*.dat")]
assert not missing, f"no .dat files for {missing} in {SRC}"

spark = (SparkSession.builder.master("local[8]").config("spark.driver.memory", "6g")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.parquet.writeLegacyFormat", "true").getOrCreate())  # Hive-readable decimals
spark.sparkContext.setLogLevel("ERROR")
os.makedirs(OUT, exist_ok=True); os.chmod(OUT, 0o777)  # host-side Hive script writes results here

tables = {}
for t, cols in defs.items():
    files, dst = glob.glob(f"{SRC}/{t}/*.dat"), f"{OUT}/{t}"
    text = (spark.read.text(files, lineSep="\n")
            .select(F.split(F.regexp_replace("value", "\r$", ""), r"\|", -1).alias("v")))
    # as Hive reads text: empty numbers are null, empty strings stay empty, \N is null
    raw = [F.when(F.col("v")[i] != r"\N", F.col("v")[i]) for i in range(len(cols))]
    typed = [r.cast(ty).alias(n) for r, (n, ty, _) in zip(raw, cols)]
    chk = text.select("v", *typed).agg(
        F.count("*").alias("rows"), F.sum((F.size("v") != len(cols)).cast("int")).alias("bad_width"),
        *[F.sum(((r != "") & F.col(n).isNull()).cast("int")).alias(f"bad_{n}") for r, (n, _, _) in zip(raw, cols)],
        *[F.sum(F.col(n).isNull().cast("int")).alias(f"null_{n}") for n, _, _ in cols],
        *[F.sum((F.col(n).isNull() | (F.col(n).cast("string") == "")).cast("int")).alias(f"empty_{n}") for n, _, _ in cols]
    ).first().asDict()
    assert chk["rows"], f"{t}: no rows"
    assert not chk["bad_width"], f"{t}: {chk['bad_width']} lines do not have {len(cols)} fields"
    bad = {n: chk[f"bad_{n}"] for n, _, _ in cols if chk[f"bad_{n}"]}
    assert not bad, f"{t}: values that do not fit their column type: {bad}"
    empty = {n: chk[f"empty_{n}"] for n, _, _ in cols}
    # an empty string is not null: 5 of the 89,991 reviews at SF1 have no text
    bad = {n: chk[f"null_{n}"] for n, _, required in cols if required and chk[f"null_{n}"]}
    assert not bad, f"{t}: nulls in not-null columns: {bad}"
    text.select(*typed).write.mode("overwrite").parquet(dst)
    df = spark.read.parquet(dst)
    assert df.count() == chk["rows"], f"{t}: row count changed while writing"
    tables[t] = {"path": dst, "schema": [(f.name, f.dataType.simpleString()) for f in df.schema], "rows": chk["rows"],
                 "text_bytes": sum(map(os.path.getsize, files)), "empty": {n: c for n, c in empty.items() if c}}
    print(f"{t:24s} {chk['rows']:>10,} rows", flush=True)
json.dump({"sf": SF, "tables": tables}, open(f"{OUT}/manifest.json", "w"), indent=1)
print(f"bigbench sf{SF}: {len(tables)} tables loaded")
