"""Write one of the six uniform layouts of the base paper (Ivanov & Pergolesi 2020, Table 7): same rows, other files.

Run inside bd17-spark35 after the Parquet base copy exists:
    python3 make_layout.py <base manifest.json> <output dir> <layout name>
    python3 make_layout.py <base manifest.json> <output dir> orc_advisor|orc_stats <plan.json>   # codec per table from advise.py
On Dataproc: BD17_CLUSTER=1 BD17_MANIFEST_DIR=<local dir> spark-submit make_layout.py <manifest> hdfs:///... <layout>
(cloud/build_layouts.sh does this): the tables go to HDFS, manifest.json to the local dir.
Copies every table of the manifest, checks row counts and column types, and writes manifest.json in the output dir
with the layout's name, format, codec and size settings; the smoke tests accept it.
"default" means Hive's defaults, as in the paper: ORC zlib, Parquet uncompressed (Spark's own are Snappy for both).
A file smaller than a block holds one row group or stripe, so on small data parquet_default equals parquet_none."""
import json, os, sys
from pyspark.sql import SparkSession

KB, MB = 1 << 10, 1 << 20
# without enforce, ORC quietly shrinks the buffer to fit the number of columns
orc = lambda codec, stripe, buffer: ("orc", codec, {"orc.stripe.size": stripe, "orc.compress.size": buffer, "orc.buffer.size.enforce": True})
parquet = lambda codec, block: ("parquet", codec, {"parquet.block.size": block, "parquet.page.size": MB})
LAYOUTS = {"orc_default": orc("zlib", 64 * MB, 256 * KB), "parquet_default": parquet("none", 128 * MB),
           "orc_none": orc("none", 256 * MB, MB), "parquet_none": parquet("none", 256 * MB),
           "orc_snappy": orc("snappy", 256 * MB, MB), "parquet_snappy": parquet("snappy", 256 * MB),
           "orc_advisor": orc("per table", 256 * MB, MB), "orc_stats": orc("per table", 256 * MB, MB)}  # orc_stats: ablation, plan without the workload

BASE, OUT, NAME = sys.argv[1:4]
assert NAME in LAYOUTS, f"unknown layout {NAME}, choose from {', '.join(LAYOUTS)}"
M = json.load(open(BASE)); MAN = os.environ.get("BD17_MANIFEST_DIR", OUT)
assert "://" not in MAN, "an output outside the local disk needs BD17_MANIFEST_DIR"
assert OUT.rstrip("/") not in {os.path.dirname(d["path"]) for d in M["tables"].values()} \
    and os.path.abspath(MAN) != os.path.dirname(os.path.abspath(BASE)), "the output would overwrite the base copy"
FMT, CODEC, SIZES = LAYOUTS[NAME]
PLAN = json.load(open(sys.argv[4]))["orc"] if NAME in ("orc_advisor", "orc_stats") else None
b = SparkSession.builder if os.environ.get("BD17_CLUSTER") == "1" else SparkSession.builder.master("local[8]").config("spark.driver.memory", "6g")
spark = (b.config("spark.sql.leafNodeDefaultParallelism", "8")  # fixed, so every layout is split into the same files
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.parquet.writeLegacyFormat", "true").getOrCreate())  # Hive-readable decimals
spark.sparkContext.setLogLevel("ERROR")
os.makedirs(MAN, exist_ok=True); os.chmod(MAN, 0o777)  # host-side scripts write results here
size = files = 0; Path = spark._jvm.org.apache.hadoop.fs.Path
for t, d in M["tables"].items():
    src, dst = spark.read.parquet(d["path"]), f"{OUT}/{t}"
    # the advisor measured "dictionary" as always-dictionary (threshold 1.0) and lists the columns it wants direct
    codec, extra = (PLAN[t]["codec"], {"orc.dictionary.key.threshold": 1.0, "orc.column.encoding.direct": ",".join(PLAN[t]["direct"])}) \
        if PLAN else (CODEC, {})
    src.write.mode("overwrite").option("compression", codec).options(**SIZES, **extra).format(FMT).save(dst)
    new = spark.read.format(FMT).load(dst)
    assert new.count() == src.count(), f"{t}: row count changed"
    assert new.dtypes == src.dtypes, f"{t}: column types changed"
    parts = [e.getLen() for e in Path(dst).getFileSystem(spark._jsc.hadoopConfiguration()).listStatus(Path(dst)) if e.getPath().getName().startswith("part-")]
    size += sum(parts); files += len(parts)
    d["path"] = dst
with open(f"{MAN}/manifest.json.tmp", "w") as f:
    json.dump({**M, "layout": NAME, "format": FMT, "codec": CODEC, "sizes": SIZES}, f, indent=1)
os.replace(f"{MAN}/manifest.json.tmp", f"{MAN}/manifest.json")
print(f"{NAME}: {len(M['tables'])} tables, {files} files, {size / 1e6:.1f} MB")
