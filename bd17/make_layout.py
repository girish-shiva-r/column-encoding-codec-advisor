"""Write one of the six uniform layouts of the base paper (Ivanov & Pergolesi 2020, Table 7): same rows, other files.

Run inside bd17-spark35 after the Parquet base copy exists:
    python3 make_layout.py <base manifest.json> <output dir> <layout name>
    python3 make_layout.py <base manifest.json> <output dir> orc_advisor <plan.json>   # codec per table from advise.py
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
           "orc_advisor": orc("per table", 256 * MB, MB)}

BASE, OUT, NAME = sys.argv[1:4]
assert NAME in LAYOUTS, f"unknown layout {NAME}, choose from {', '.join(LAYOUTS)}"
assert os.path.abspath(OUT) != os.path.dirname(os.path.abspath(BASE)), "the output would overwrite the base copy"
FMT, CODEC, SIZES = LAYOUTS[NAME]
PLAN = json.load(open(sys.argv[4]))["orc"] if NAME == "orc_advisor" else None
spark = (SparkSession.builder.master("local[8]").config("spark.driver.memory", "6g")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.sql.parquet.writeLegacyFormat", "true").getOrCreate())  # Hive-readable decimals
spark.sparkContext.setLogLevel("ERROR")
os.makedirs(OUT, exist_ok=True); os.chmod(OUT, 0o777)  # host-side scripts write results here
M = json.load(open(BASE)); size = 0
for t, d in M["tables"].items():
    src, dst = spark.read.parquet(d["path"]), f"{OUT}/{t}"
    # the advisor measured "dictionary" as always-dictionary (threshold 1.0) and lists the columns it wants direct
    codec, extra = (PLAN[t]["codec"], {"orc.dictionary.key.threshold": 1.0, "orc.column.encoding.direct": ",".join(PLAN[t]["direct"])}) \
        if PLAN else (CODEC, {})
    src.write.mode("overwrite").option("compression", codec).options(**SIZES, **extra).format(FMT).save(dst)
    new = spark.read.format(FMT).load(dst)
    assert new.count() == src.count(), f"{t}: row count changed"
    assert new.dtypes == src.dtypes, f"{t}: column types changed"
    size += sum(e.stat().st_size for e in os.scandir(dst) if e.name.startswith("part-"))
    d["path"] = dst
with open(f"{OUT}/manifest.json.tmp", "w") as f:
    json.dump({**M, "layout": NAME, "format": FMT, "codec": CODEC, "sizes": SIZES}, f, indent=1)
os.replace(f"{OUT}/manifest.json.tmp", f"{OUT}/manifest.json")
print(f"{NAME}: {len(M['tables'])} tables, {size / 1e6:.1f} MB")
